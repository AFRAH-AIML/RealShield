"""
RealShield Nexus — Simulation Engine

Programmatically injects adversarial traffic for analyst training scenarios.
"""

from __future__ import annotations

import json
import time
import uuid
from threading import Thread

from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="RealShield Nexus — Simulation Engine", version="1.0.0")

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


class CardTestingRun(BaseModel):
    bursts: int = 12
    delay_ms: int = 120
    origin_user_seed: str = "attacker-lab"


def _kafka_burst(bursts: int, delay_ms: int, seed: str) -> None:
    producer = Producer({"bootstrap.servers": _bootstrap()})
    user_id = str(uuid.uuid5(uuid.NAMESPACE_URL, seed))
    for _ in range(bursts):
        tx = {
            "transaction_id": str(uuid.uuid4()),
            "user_id": user_id,
            "amount": round(12 + (hash(str(uuid.uuid4())) % 50), 2),
            "location": "High Risk Region",
            "merchant_type": "gift_card_clearinghouse",
            "timestamp": time.time(),
            "device_id": str(uuid.uuid4()),
            "ip_address": "198.51.100.55",
            "persona": "suspicious_attacker",
            "origin": "simulation-engine",
        }
        producer.produce("transactions", key=user_id, value=json.dumps(tx))
        producer.poll(0)
        time.sleep(max(delay_ms, 10) / 1000.0)
    producer.flush()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "simulation-engine"}


@app.post("/simulate/card-testing")
def card_testing(body: CardTestingRun) -> dict[str, str]:
    if body.bursts > 500:
        raise HTTPException(status_code=400, detail="burst too large for demo safety")

    Thread(target=_kafka_burst, args=(body.bursts, body.delay_ms, body.origin_user_seed), daemon=True).start()
    return {"status": "scheduled", "pattern": "card_testing"}


@app.post("/simulate/coordinated-burst")
def coordinated_burst() -> dict[str, str]:
    body = CardTestingRun(bursts=40, delay_ms=80, origin_user_seed="coord-burst")
    return card_testing(body)
