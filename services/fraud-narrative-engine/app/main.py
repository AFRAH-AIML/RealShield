"""
RealShield Nexus — Fraud Narrative Engine

Transforms structured incidents into analyst-grade stories using LLM abstraction + templates.
"""

from __future__ import annotations

import json
import logging
import threading
import time

import httpx
from confluent_kafka import Consumer
from fastapi import FastAPI

from nexus_contracts.schemas import NexusIncidentPayload

from .llm import get_provider

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nexus.narrative")

app = FastAPI(title="RealShield Nexus — Fraud Narrative Engine", version="1.0.0")


def _bootstrap() -> str:
    import os

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


def _incident_url() -> str:
    import os

    return os.getenv("INCIDENT_SERVICE_URL", "http://localhost:8010")


def build_seed_prompt(incident: NexusIncidentPayload) -> str:
    snap = incident.assessment_snapshot or {}
    reasons = snap.get("reasons", [])
    feats = snap.get("feature_importance", {})
    top_feats = sorted(feats.items(), key=lambda kv: kv[1], reverse=True)[:3]
    feat_line = ", ".join(f"{k} ({v:.2f})" for k, v in top_feats)
    reason_line = "; ".join(reasons[:4])
    return (
        f"Incident {incident.incident_id} | Type {incident.fraud_type} | "
        f"Severity {incident.severity.value} | Orchestrated action {incident.orchestrated_action.value}.\n"
        f"Fraud score {incident.fraud_score:.3f}. Policy rationale: {incident.policy_rationale}\n"
        f"Key model drivers: {feat_line or 'n/a'}\n"
        f"Reason bullets: {reason_line or 'n/a'}\n"
        "Write a concise SOC-style paragraph referencing coordinated attack language if velocity implied."
    )


def kafka_loop() -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": _bootstrap(),
            "group.id": "nexus_narrative_engine_group",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe(["nexus-incidents"])
    provider = get_provider()
    client = httpx.Client(timeout=30.0)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.warning("Kafka: %s", msg.error())
            continue
        try:
            payload = json.loads(msg.value().decode("utf-8"))
            incident = NexusIncidentPayload.model_validate(payload)
            seed = build_seed_prompt(incident)
            system = (
                "You are an elite fraud investigations lead. Respond with 3 short sections: "
                "EXECUTIVE SUMMARY, TECHNICAL SIGNALS, RECOMMENDED NEXT ACTIONS. "
                "No markdown headings, plain text only."
            )
            narrative = provider.generate(seed, system=system)
            url = f"{_incident_url().rstrip('/')}/incidents/{incident.incident_id}/narrative"
            for attempt in range(5):
                try:
                    resp = client.patch(url, json={"narrative": narrative})
                    if resp.status_code == 404:
                        time.sleep(0.4 * (attempt + 1))
                        continue
                    resp.raise_for_status()
                    break
                except httpx.HTTPError:
                    if attempt == 4:
                        raise
                    time.sleep(0.5)
            logger.info("Narrative hydrated for %s", incident.incident_id)
        except Exception:  # noqa: BLE001
            logger.exception("Narrative pipeline failed")


@app.on_event("startup")
async def startup() -> None:
    threading.Thread(target=kafka_loop, daemon=True).start()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "fraud-narrative-engine"}
