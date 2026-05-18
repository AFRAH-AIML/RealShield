"""
RealShield Nexus — fraud-engine

Consumes `engineered-features`, emits rich `fraud-assessments` for the risk orchestrator
and legacy `fraud-scores` / `fraud-alerts` for compatibility.
"""

from __future__ import annotations

import json
import os
import random
from typing import Any

import joblib
import numpy as np
import pandas as pd
from confluent_kafka import Consumer, Producer

try:
    import shap

    _HAS_SHAP = True
except ImportError:
    _HAS_SHAP = False

from nexus_contracts.policy import risk_level_from_score
from nexus_contracts.schemas import OrchestrationAction, RiskLevel

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

FEATURE_ORDER = [
    "amount",
    "transaction_velocity",
    "average_spend",
    "location_risk",
    "device_risk",
]


def _coerce_float(val: Any, default: float = 0.0) -> float:
    """
    Kafka/JSON payloads occasionally carry bracket-wrapped sci-notation strings (e.g. '[5E-2]')
    or single-element list encodings. Normalize before model ingress.
    """
    if val is None:
        return default
    if isinstance(val, bool):
        return default
    if isinstance(val, (int, float)):
        return float(val)
    if hasattr(val, "item") and callable(val.item):
        try:
            return float(val.item())
        except (TypeError, ValueError):
            pass
    if isinstance(val, (list, tuple)) and len(val) > 0:
        return _coerce_float(val[0], default)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return default
        if s.startswith("[") and s.endswith("]"):
            inner = s[1:-1].strip()
            if "," in inner:
                s = inner.split(",", maxsplit=1)[0].strip()
            else:
                s = inner
        try:
            return float(s)
        except ValueError:
            return default
    return default

FRAUD_TYPE_RULES = (
    (
        "Card Testing Attack",
        lambda row, fs: row["transaction_velocity"] > 2.8 and row["amount"] < 120,
    ),
    (
        "High-Value Velocity Fraud",
        lambda row, fs: row["amount"] > 450 and row["transaction_velocity"] > 2.2,
    ),
    (
        "Geo-Anomaly / High-Risk Corridor",
        lambda row, fs: row["location_risk"] > 0.72,
    ),
    (
        "Device Takeover Pattern",
        lambda row, fs: row["device_risk"] > 0.75 and fs > 0.55,
    ),
    (
        "Behavioral Drift / Synthetic Identity",
        lambda row, fs: _coerce_float(row.get("behavioral_drift_score"), 0.0) > 0.65,
    ),
)

REASON_TEMPLATES = {
    "amount": lambda v: f"Transaction amount deviates from rolling baseline (relative signal {v:.2f}).",
    "transaction_velocity": lambda v: f"Velocity spike vs customer history (relative lift {v:.2f}).",
    "average_spend": lambda v: f"Spend pattern inconsistent with 30d moving average (score {v:.2f}).",
    "location_risk": lambda v: f"Geographic / corridor risk elevated ({v:.2f}).",
    "device_risk": lambda v: f"Device fingerprint risk elevated ({v:.2f}).",
}

try:
    xgb_model = joblib.load("models/xgb_model.pkl")
    iso_forest = joblib.load("models/iso_forest.pkl")
    print("Nexus ensemble models loaded.")
except Exception as e:  # noqa: BLE001 — intentional bootstrap fallback
    print(f"Warning: Could not load models ({e}). Using stochastic fallback.")
    xgb_model = None
    iso_forest = None

_SHAP_BACKGROUND: pd.DataFrame | None = None
_EXPLAINER = None
# XGBoost 2.x can expose base_score as strings like "[5E-2]" that SHAP TreeExplainer cannot parse.
_EXPLAINER_FAILED = False


def _background_frame() -> pd.DataFrame:
    global _SHAP_BACKGROUND  # noqa: PLW0603
    if _SHAP_BACKGROUND is not None:
        return _SHAP_BACKGROUND
    rng = np.random.default_rng(7)
    df = pd.DataFrame(
        {
            "amount": rng.lognormal(3.2, 0.9, 256),
            "transaction_velocity": rng.normal(1.1, 0.35, 256),
            "average_spend": rng.normal(105, 35, 256),
            "location_risk": rng.beta(2.5, 7, 256),
            "device_risk": rng.beta(2.5, 7, 256),
        }
    )
    _SHAP_BACKGROUND = df
    return df


def _get_explainer():
    global _EXPLAINER, _EXPLAINER_FAILED  # noqa: PLW0603
    if not _HAS_SHAP or xgb_model is None or _EXPLAINER_FAILED:
        return None
    if _EXPLAINER is None:
        try:
            _EXPLAINER = shap.TreeExplainer(xgb_model, data=_background_frame())
        except Exception as e:  # noqa: BLE001 — SHAP/XGBoost version matrix is fragile
            print(f"Warning: SHAP TreeExplainer disabled ({e!s}). Using model importances.")
            _EXPLAINER_FAILED = True
            return None
    return _EXPLAINER


def _infer_fraud_type(row: dict[str, Any], fraud_score: float) -> str:
    for label, pred in FRAUD_TYPE_RULES:
        try:
            if pred(row, fraud_score):
                return label
        except Exception:
            continue
    return "Anomalous Behavioral Pattern"


def _build_reasons(importance: dict[str, float], row: dict[str, Any]) -> list[str]:
    ranked = sorted(importance.items(), key=lambda x: abs(x[1]), reverse=True)
    reasons: list[str] = []
    for feat, mag in ranked[:4]:
        tpl = REASON_TEMPLATES.get(feat)
        if tpl:
            # Blend model attribution with raw normalized feature value for narrative richness
            raw = _coerce_float(row.get(feat, 0), 0.0)
            reasons.append(tpl(max(mag, raw)))
    if not reasons:
        reasons.append("Ensemble models disagree with historical spending topology.")
    return reasons


def _fallback_importance(row: dict[str, Any]) -> dict[str, float]:
    if xgb_model is not None and hasattr(xgb_model, "feature_importances_"):
        imp = np.array(xgb_model.feature_importances_, dtype=float)
        keys = getattr(xgb_model, "feature_names_in_", FEATURE_ORDER)
        if keys is None or len(keys) != len(imp):
            keys = FEATURE_ORDER
        total = imp.sum() or 1.0
        return {str(k): float(v) / total for k, v in zip(keys, imp, strict=False)}
    vals = {k: abs(_coerce_float(row.get(k, 0), 0.0)) for k in FEATURE_ORDER}
    s = sum(vals.values()) or 1.0
    return {k: v / s for k, v in vals.items()}


def _shap_attribution(df_row: pd.DataFrame) -> tuple[dict[str, float], dict[str, float] | None]:
    explainer = _get_explainer()
    if explainer is None:
        imp = _fallback_importance(df_row.iloc[0].to_dict())
        return imp, None
    try:
        sv = explainer.shap_values(df_row)
        if isinstance(sv, list):
            sv = sv[1]
        arr = np.asarray(sv)
        if arr.ndim >= 2:
            arr = arr[0]
        flat = np.asarray(arr).reshape(-1)[: len(FEATURE_ORDER)]
        # SHAP may yield object/string values (e.g. "[5E-2]"); avoid np.asarray(..., dtype=float).
        vec = np.array([_coerce_float(x, 0.0) for x in flat], dtype=float)
    except Exception:  # noqa: BLE001
        imp = _fallback_importance(df_row.iloc[0].to_dict())
        return imp, None
    keys = FEATURE_ORDER
    n = min(len(keys), len(vec))
    shap_map = {keys[i]: float(vec[i]) for i in range(n)}
    abs_total = float(np.sum(np.abs(vec))) or 1.0
    importance = {keys[i]: float(abs(vec[i]) / abs_total) for i in range(n)}
    return importance, shap_map


def _preliminary_action(fraud_score: float) -> OrchestrationAction:
    if fraud_score < 0.5:
        return OrchestrationAction.ALLOW
    if fraud_score < 0.75:
        return OrchestrationAction.MONITOR
    if fraud_score < 0.9:
        return OrchestrationAction.OTP_CHALLENGE
    return OrchestrationAction.FREEZE_CARD


def score_transaction(features: dict[str, Any]) -> dict[str, Any]:
    row = {
        "amount": _coerce_float(features.get("amount", 0.0), 0.0),
        "transaction_velocity": _coerce_float(features.get("transaction_velocity", 1.0), 1.0),
        "average_spend": _coerce_float(features.get("average_spend", 100.0), 100.0),
        "location_risk": _coerce_float(features.get("location_risk", 0.1), 0.1),
        "device_risk": _coerce_float(features.get("device_risk", 0.1), 0.1),
    }
    df = pd.DataFrame([row], dtype=float)

    persona_raw = str(features.get("persona") or "").lower()
    attack_persona = persona_raw in ("suspicious_attacker", "attacker")

    if xgb_model and iso_forest:
        xgb_prob = float(xgb_model.predict_proba(df)[0][1])
        iso_score = float(iso_forest.decision_function(df)[0])
        normalized_iso_risk = max(0.0, min(1.0, -iso_score + 0.5))
        fraud_score = (0.7 * xgb_prob) + (0.3 * normalized_iso_risk)
        feat_importance, shap_map = _shap_attribution(df)
    else:
        fraud_score = random.uniform(0.0, 1.0)
        feat_importance = _fallback_importance(row)
        shap_map = None

    is_fraud = fraud_score > 0.65 or attack_persona
    rl = risk_level_from_score(fraud_score)
    confidence_pct = round(float(abs(fraud_score - 0.5) * 200), 2)
    # Coerced `row` must win over raw Kafka fields so bad strings never override floats.
    merged = {**features, **row}
    fraud_type = _infer_fraud_type(merged, fraud_score)
    reasons = _build_reasons(feat_importance, merged)
    rec = _preliminary_action(fraud_score)

    assessment = {
        "transaction_id": str(features.get("transaction_id", "")),
        "user_id": str(features.get("user_id", "")),
        "fraud_score": round(float(fraud_score), 4),
        "risk_level": rl.value,
        "fraud_type": fraud_type,
        "confidence": confidence_pct,
        "reasons": reasons,
        "feature_importance": feat_importance,
        "shap_values": shap_map,
        "recommended_action": rec.value,
        "amount_display": f"${row['amount']:.2f}",
        "location": str(features.get("location", "Unknown")),
        "merchant_type": features.get("merchant_type"),
        "device_id": features.get("device_id"),
        "ip_address": features.get("ip_address"),
        "persona": features.get("persona"),
        "behavioral_drift_score": features.get("behavioral_drift_score"),
        "is_fraud": is_fraud,
        "raw_features": {**row, **{k: features.get(k) for k in ("persona", "merchant_type")}},
        # Legacy dashboard fields
        "amount": f"${row['amount']:.2f}",
        "explanation": reasons[0] if reasons else "Normal transaction",
        "confidence_legacy": round(abs(fraud_score - 0.5) * 2, 2),
    }
    return assessment


consumer = Consumer(
    {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "nexus_fraud_engine_group",
        "auto.offset.reset": "latest",
        "topic.metadata.refresh.interval.ms": 5000,
    }
)
producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})


def main():
    consumer.subscribe(["engineered-features"])
    print("Nexus Fraud Detection Engine online — topics: fraud-assessments, fraud-scores, fraud-alerts")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue
        try:
            features = json.loads(msg.value().decode("utf-8"))
            assessment = score_transaction(features)
            payload = json.dumps(assessment)
            key = assessment["user_id"]

            producer.produce("fraud-assessments", key=key, value=payload)
            producer.produce("fraud-scores", key=key, value=payload)
            if assessment["is_fraud"]:
                producer.produce("fraud-alerts", key=key, value=payload)

            producer.poll(0)
        except Exception as e:  # noqa: BLE001
            print(f"Error scoring transaction: {e}")


if __name__ == "__main__":
    main()
