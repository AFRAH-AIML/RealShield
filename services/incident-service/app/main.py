"""
RealShield Nexus — Incident Management Service

Persists `nexus-incidents`, exposes analyst CRUD, hydrates narratives asynchronously.
"""

from __future__ import annotations

import json
import logging
import threading
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from confluent_kafka import Consumer
from fastapi import Depends, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, field_validator
from sqlalchemy import select
from sqlalchemy.orm import Session

from nexus_contracts.schemas import NexusIncidentPayload

from .db import SessionLocal, engine, get_db
from .models import Base, Incident

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nexus.incident_service")

app = FastAPI(
    title="RealShield Nexus — Incident Service",
    version="1.0.0",
    description="Structured fraud case files for analyst workflows.",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
async def on_startup() -> None:
    Base.metadata.create_all(bind=engine)
    threading.Thread(target=_kafka_consumer, daemon=True).start()


def _kafka_consumer() -> None:
    import os

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "nexus_incident_service_group",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe(["nexus-incidents"])
    logger.info("Incident service listening on nexus-incidents")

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
            _persist_incident(incident)
        except Exception:  # noqa: BLE001
            logger.exception("Failed to persist incident")


def _persist_incident(incident: NexusIncidentPayload) -> None:
    db = SessionLocal()
    try:
        exists = db.get(Incident, incident.incident_id)
        if exists:
            return
        row = Incident(
            incident_id=incident.incident_id,
            transaction_id=incident.transaction_id,
            user_id=incident.user_id,
            severity=incident.severity.value,
            fraud_score=incident.fraud_score,
            fraud_type=incident.fraud_type,
            orchestrated_action=incident.orchestrated_action.value,
            policy_rationale=incident.policy_rationale,
            assessment_snapshot=incident.assessment_snapshot,
            narrative=incident.narrative,
            status=incident.status,
            created_at=incident.created_at,
        )
        db.add(row)
        db.commit()
    finally:
        db.close()


class NarrativeUpdate(BaseModel):
    narrative: str


class StatusUpdate(BaseModel):
    status: str

    @field_validator("status")
    @classmethod
    def _status(cls, v: str) -> str:
        allowed = {"open", "investigating", "escalated", "resolved", "false_positive"}
        if v.lower() not in allowed:
            raise ValueError("invalid status")
        return v.lower()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "incident-service"}


@app.get("/incidents")
def list_incidents(limit: int = 50, db: Session = Depends(get_db)) -> list[dict[str, Any]]:
    rows = db.execute(select(Incident).order_by(Incident.created_at.desc()).limit(limit)).scalars()
    return [_serialize(r) for r in rows]


@app.get("/incidents/{incident_id}")
def get_incident(incident_id: str, db: Session = Depends(get_db)) -> dict[str, Any]:
    row = db.get(Incident, incident_id)
    if not row:
        raise HTTPException(status_code=404, detail="incident not found")
    return _serialize(row)


@app.patch("/incidents/{incident_id}/narrative")
def patch_narrative(
    incident_id: str, body: NarrativeUpdate, db: Session = Depends(get_db)
) -> dict[str, str]:
    row = db.get(Incident, incident_id)
    if not row:
        raise HTTPException(status_code=404, detail="incident not found")
    row.narrative = body.narrative
    db.commit()
    return {"status": "ok"}


@app.patch("/incidents/{incident_id}/status")
def patch_status(
    incident_id: str, body: StatusUpdate, db: Session = Depends(get_db)
) -> dict[str, str]:
    row = db.get(Incident, incident_id)
    if not row:
        raise HTTPException(status_code=404, detail="incident not found")
    row.status = body.status
    db.commit()
    return {"status": "ok"}


def _serialize(row: Incident) -> dict[str, Any]:
    created = row.created_at
    if created.tzinfo is None:
        created = created.replace(tzinfo=ZoneInfo("UTC"))
    return {
        "incident_id": row.incident_id,
        "transaction_id": row.transaction_id,
        "user_id": row.user_id,
        "severity": row.severity,
        "fraud_score": row.fraud_score,
        "fraud_type": row.fraud_type,
        "orchestrated_action": row.orchestrated_action,
        "policy_rationale": row.policy_rationale,
        "assessment_snapshot": row.assessment_snapshot,
        "narrative": row.narrative,
        "status": row.status,
        "created_at": created.isoformat(),
    }
