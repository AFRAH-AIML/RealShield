"""
RealShield Nexus — Autonomous Risk Orchestrator

Consumes `fraud-assessments`, applies the enterprise decision matrix, and fans out:
- `nexus-incidents` for persistence + UI
- `nexus-orchestration-trace` for SOC replay / audit
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from typing import Any

from confluent_kafka import Consumer, Producer
from fastapi import FastAPI
from pydantic import ValidationError

from nexus_contracts.policy import evaluate_risk_policy
from nexus_contracts.schemas import FraudAssessmentPayload, NexusIncidentPayload, OrchestrationAction

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nexus.risk_orchestrator")

app = FastAPI(
    title="RealShield Nexus — Risk Orchestrator",
    version="1.0.0",
    description="Autonomous policy brain: thresholds, actions, incident materialization.",
)

producer: Producer | None = None


def _kafka_bootstrap() -> str:
    import os

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


def _producer() -> Producer:
    global producer  # noqa: PLW0603
    if producer is None:
        producer = Producer({"bootstrap.servers": _kafka_bootstrap()})
    return producer


def _materialize_incident(assessment: FraudAssessmentPayload) -> NexusIncidentPayload:
    policy_score = float(assessment.fraud_score)
    persona = (assessment.persona or "").lower()
    attack_persona = persona in ("suspicious_attacker", "attacker")
    rationale_suffix = ""
    if attack_persona and policy_score < 0.56:
        rationale_suffix = " Attack persona (simulation) — minimum policy tier applied so automations always engage."
        policy_score = max(policy_score, 0.56)
    elif assessment.is_fraud and policy_score < 0.56:
        rationale_suffix = " Fraud assessment flag — minimum policy tier applied."
        policy_score = max(policy_score, 0.56)

    action, severity, rationale = evaluate_risk_policy(policy_score)
    if rationale_suffix:
        rationale = f"{rationale}{rationale_suffix}"
    entities = {
        "device_id": assessment.device_id,
        "ip_address": assessment.ip_address,
        "merchant_type": assessment.merchant_type,
        "persona": assessment.persona,
    }
    auto_actions: list[OrchestrationAction] = [action]
    if severity.value in {"high", "critical"}:
        auto_actions.append(OrchestrationAction.NOTIFY_CUSTOMER)
    if severity.value == "critical":
        auto_actions.append(OrchestrationAction.ANALYST_ESCALATION)

    trace = {
        "executed_actions": [a.value for a in auto_actions],
        "primary_matrix_bucket": action.value,
        "confidence": assessment.confidence,
    }
    snapshot = assessment.model_dump()
    snapshot["orchestration_trace"] = trace

    return NexusIncidentPayload(
        transaction_id=assessment.transaction_id,
        user_id=assessment.user_id,
        severity=severity,
        fraud_score=assessment.fraud_score,
        fraud_type=assessment.fraud_type,
        orchestrated_action=action,
        policy_rationale=rationale,
        assessment_snapshot=snapshot,
        entities=entities,
        status="open",
    )


def kafka_loop(loop: asyncio.AbstractEventLoop) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": _kafka_bootstrap(),
            "group.id": "nexus_risk_orchestrator_group",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe(["fraud-assessments"])
    logger.info("Risk orchestrator subscribed to fraud-assessments")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.warning("Kafka error: %s", msg.error())
            continue
        try:
            raw = json.loads(msg.value().decode("utf-8"))
            if isinstance(raw.get("risk_level"), str):
                raw["risk_level"] = raw["risk_level"]  # Pydantic coerces enum
            if isinstance(raw.get("recommended_action"), str):
                raw["recommended_action"] = raw["recommended_action"]
            assessment = FraudAssessmentPayload.model_validate(raw)
            incident = _materialize_incident(assessment)
            payload = incident.model_dump_json()
            key = incident.user_id.encode("utf-8")
            prod = _producer()
            prod.produce("nexus-incidents", key=key, value=payload)
            prod.produce(
                "nexus-orchestration-trace",
                key=key,
                value=json.dumps(
                    {
                        "incident_id": incident.incident_id,
                        "transaction_id": incident.transaction_id,
                        "fraud_score": incident.fraud_score,
                        "action": incident.orchestrated_action.value,
                        "severity": incident.severity.value,
                    }
                ),
            )
            prod.poll(0)
        except ValidationError as e:
            logger.exception("Invalid fraud assessment payload: %s", e)
        except Exception:  # noqa: BLE001
            logger.exception("Orchestration failure")


@app.on_event("startup")
async def startup() -> None:
    loop = asyncio.get_running_loop()
    threading.Thread(target=kafka_loop, args=(loop,), daemon=True).start()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "risk-orchestrator"}


@app.get("/policy/preview")
def preview(score: float) -> dict[str, Any]:
    action, severity, rationale = evaluate_risk_policy(score)
    return {"fraud_score": score, "action": action.value, "severity": severity.value, "rationale": rationale}
