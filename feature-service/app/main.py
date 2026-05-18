"""
RealShield Nexus — feature intelligence service.

Enriches raw `transactions` into `engineered-features` and caches telemetry in Redis.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import time
from typing import Any

import redis
from confluent_kafka import Consumer, Producer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")


def _coerce_float(val: Any, default: float = 0.0) -> float:
    """Align with fraud-engine: tolerate odd JSON scalars on the wire."""
    if val is None:
        return default
    if isinstance(val, bool):
        return default
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, (list, tuple)) and len(val) > 0:
        return _coerce_float(val[0], default)
    if isinstance(val, str):
        s = val.strip()
        if s.startswith("[") and s.endswith("]"):
            inner = s[1:-1].strip().split(",", maxsplit=1)[0].strip()
            s = inner
        try:
            return float(s)
        except ValueError:
            return default
    return default

consumer = None
while not consumer:
    try:
        consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": "nexus_feature_service_group",
                "auto.offset.reset": "latest",
            }
        )
        consumer.subscribe(["transactions"])
    except Exception:
        time.sleep(2)

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
r = redis.Redis.from_url(REDIS_URL)


def _device_risk_from_id(device_id: str | None) -> float:
    if not device_id:
        return 0.25
    h = int(hashlib.sha256(device_id.encode()).hexdigest()[:8], 16)
    return (h % 10000) / 10000.0


def _velocity_baseline(user_id: str) -> float:
    raw = r.get(f"nexus:dna:avg_velocity:{user_id}")
    if raw:
        return float(raw)
    return 1.0


def _update_velocity_baseline(user_id: str, observed: float) -> None:
    prev = _velocity_baseline(user_id)
    blended = 0.85 * prev + 0.15 * observed
    r.set(f"nexus:dna:avg_velocity:{user_id}", f"{blended:.4f}", ex=86400 * 30)


def behavioral_drift(user_id: str, velocity: float, amount: float) -> float:
    """
    Lightweight drift proxy: compare live velocity to trailing baseline and amount z-ish score.
    Stored DNA service performs deeper work — this feeds the fraud model narrative.
    """
    baseline = _velocity_baseline(user_id) or 0.5
    ratio = velocity / max(baseline, 0.2)
    amt_key = f"nexus:dna:avg_amount:{user_id}"
    prev_amt_raw = r.get(amt_key)
    prev_amt = float(prev_amt_raw) if prev_amt_raw else 120.0
    blended_amt = 0.9 * prev_amt + 0.1 * amount
    r.set(amt_key, f"{blended_amt:.2f}", ex=86400 * 30)

    amt_dev = abs(amount - prev_amt) / max(prev_amt, 50.0)
    drift = min(1.0, 0.55 * min(ratio / 3.0, 1.0) + 0.45 * min(amt_dev, 1.0))
    return round(float(drift), 4)


def process_transaction(tx: dict[str, Any]) -> dict[str, Any]:
    amount = _coerce_float(tx.get("amount", 0.0), 0.0)
    persona = str(tx.get("persona", "standard"))
    user_id = str(tx.get("user_id", ""))
    is_high_value = amount > 300
    device_risk = (
        _coerce_float(tx.get("device_risk"), 0.25)
        if tx.get("device_risk") is not None
        else _device_risk_from_id(tx.get("device_id"))
    )

    # Persona-driven attack simulations — critical for demo diversity
    if persona == "suspicious_attacker" or persona == "attacker":
        velocity = random.uniform(3.2, 5.5)
        loc_risk = random.uniform(0.65, 0.98)
        device_risk = max(device_risk, random.uniform(0.6, 0.95))
    elif persona == "high_spender":
        velocity = random.uniform(1.2, 2.8) if is_high_value else random.uniform(0.8, 1.6)
        loc_risk = random.uniform(0.15, 0.45)
    elif persona == "traveler":
        velocity = random.uniform(0.8, 2.2)
        loc_risk = random.uniform(0.35, 0.7)
    elif persona == "student":
        velocity = random.uniform(0.4, 1.4)
        loc_risk = random.uniform(0.05, 0.35)
    elif persona == "business_user":
        velocity = random.uniform(1.0, 3.0) if is_high_value else random.uniform(0.7, 1.5)
        loc_risk = random.uniform(0.1, 0.4)
    else:
        velocity = random.uniform(2.0, 4.0) if is_high_value else random.uniform(0.5, 1.5)
        loc_risk = random.uniform(0.6, 1.0) if is_high_value else random.uniform(0.0, 0.4)

    drift = behavioral_drift(user_id, velocity, amount)
    _update_velocity_baseline(user_id, velocity)

    features = {
        "transaction_id": tx.get("transaction_id"),
        "user_id": user_id,
        "amount": float(amount),
        "location": tx.get("location"),
        "merchant_type": tx.get("merchant_type"),
        "device_id": tx.get("device_id"),
        "ip_address": tx.get("ip_address"),
        "persona": persona,
        "transaction_velocity": float(velocity),
        "average_spend": 100.0,
        "location_risk": float(loc_risk),
        "device_risk": float(device_risk),
        "behavioral_drift_score": float(drift),
    }
    r.set(f"user_features:{user_id}", json.dumps(features), ex=3600)
    return features


def main():
    print("Nexus Feature Intelligence Service online")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue
        try:
            tx = json.loads(msg.value().decode("utf-8"))
            features = process_transaction(tx)
            producer.produce(
                "engineered-features",
                key=features["user_id"],
                value=json.dumps(features),
            )
            producer.poll(0)
        except Exception as e:  # noqa: BLE001
            print(f"Error Feature Engineering message: {e}")


if __name__ == "__main__":
    main()
