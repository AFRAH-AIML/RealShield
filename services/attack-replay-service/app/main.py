"""
RealShield Nexus — Attack Replay / Fraud Time Machine

Streams cinematic replay timelines into Kafka for SOC visualization layers.
"""

from __future__ import annotations

import json
import time
from threading import Thread
from typing import Any
from uuid import uuid4

import httpx
from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="RealShield Nexus — Attack Replay", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def _bootstrap() -> str:
    import os

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


def _incident_base() -> str:
    import os

    return os.getenv("INCIDENT_SERVICE_URL", "http://localhost:8010")


class ReplayRequest(BaseModel):
    speed_ms: int = 350


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "attack-replay-service"}


def _emit_sequence(snapshot: dict[str, Any], speed_ms: int) -> None:
    producer = Producer({"bootstrap.servers": _bootstrap()})
    session_id = str(uuid4())
    steps = [
        ("telemetry", {"phase": "kafka_ingest", "label": "Ingress to feature mesh"}),
        ("rules", {"phase": "policy_crosscheck", "label": "Risk orchestrator decisioning"}),
        ("response", {"phase": "automation", "label": "Triggered playbooks"}),
    ]
    for phase, meta in steps:
        frame = {
            "session_id": session_id,
            "phase": phase,
            "meta": meta,
            "snapshot": snapshot,
        }
        producer.produce("replay-events", key=session_id, value=json.dumps(frame))
        producer.poll(0)
        time.sleep(max(speed_ms, 50) / 1000.0)
    producer.flush()


@app.post("/replay/{incident_id}")
def start_replay(incident_id: str, body: ReplayRequest) -> dict[str, str]:
    url = f"{_incident_base().rstrip('/')}/incidents/{incident_id}"
    resp = httpx.get(url, timeout=15.0)
    if resp.status_code == 404:
        raise HTTPException(status_code=404, detail="incident not found")
    resp.raise_for_status()
    data = resp.json()

    Thread(
        target=_emit_sequence,
        args=(data, body.speed_ms),
        daemon=True,
    ).start()
    return {"status": "replaying", "incident_id": incident_id}
