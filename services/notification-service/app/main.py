"""
RealShield Nexus — Notification Service

Fan-out autonomous response signals (customer comms / ops hooks) via Redis Pub/Sub + logs.
"""

from __future__ import annotations

import json
import logging
import threading

import redis
from confluent_kafka import Consumer
from fastapi import FastAPI

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nexus.notifications")

app = FastAPI(title="RealShield Nexus — Notification Service", version="1.0.0")


def _bootstrap() -> str:
    import os

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


def kafka_loop() -> None:
    import os

    channel = os.getenv("NOTIFY_REDIS_CHANNEL", "nexus:notify")
    r = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379/0"))
    consumer = Consumer(
        {
            "bootstrap.servers": _bootstrap(),
            "group.id": "nexus_notification_group",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe(["nexus-incidents"])

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.warning("Kafka: %s", msg.error())
            continue
        try:
            payload = json.loads(msg.value().decode("utf-8"))
            event = {
                "kind": "fraud_incident",
                "severity": payload.get("severity"),
                "action": payload.get("orchestrated_action"),
                "user_id": payload.get("user_id"),
                "incident_id": payload.get("incident_id"),
            }
            r.publish(channel, json.dumps(event))
            logger.info("Published notify: %s", event["incident_id"])
        except Exception:  # noqa: BLE001
            logger.exception("Notification failure")


@app.on_event("startup")
async def startup() -> None:
    threading.Thread(target=kafka_loop, daemon=True).start()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "notification-service"}
