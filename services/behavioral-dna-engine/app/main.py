"""
RealShield Nexus — Behavioral DNA Engine

Maintains rolling behavioral fingerprints in Redis and publishes lightweight drift beacons.
"""

from __future__ import annotations

import json
import logging
import statistics
import threading
from collections import defaultdict
from typing import Any

import redis
from confluent_kafka import Consumer, Producer
from fastapi import FastAPI

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nexus.behavioral_dna")

app = FastAPI(title="RealShield Nexus — Behavioral DNA", version="1.0.0")


def _coerce_float(val: Any, default: float = 0.0) -> float:
    """Match feature/fraud services — Kafka JSON can carry odd scalars."""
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


def _bootstrap() -> str:
    import os

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


def _redis() -> redis.Redis:
    import os

    return redis.Redis.from_url(os.getenv("REDIS_URL", "redis://redis:6379/1"))


def kafka_loop() -> None:
    r = _redis()
    consumer = Consumer(
        {
            "bootstrap.servers": _bootstrap(),
            "group.id": "nexus_behavioral_dna_group",
            "auto.offset.reset": "latest",
        }
    )
    producer = Producer({"bootstrap.servers": _bootstrap()})
    consumer.subscribe(["engineered-features"])
    logger.info("Behavioral DNA subscribed to engineered-features")

    amount_windows: dict[str, list[float]] = defaultdict(list)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.warning("Kafka error: %s", msg.error())
            continue
        try:
            feats = json.loads(msg.value().decode("utf-8"))
            uid = str(feats.get("user_id") or "")
            if not uid:
                continue
            amt = _coerce_float(feats.get("amount", 0.0), 0.0)
            vel = _coerce_float(feats.get("transaction_velocity", 0.0), 0.0)

            key_hist = f"nexus:dna:amount_hist:{uid}"
            window = amount_windows[uid]
            window.append(amt)
            if len(window) > 48:
                window.pop(0)
            r.lpush(key_hist, amt)
            r.ltrim(key_hist, 0, 127)
            r.expire(key_hist, 86400 * 45)

            profile = {
                "user_id": uid,
                "rolling_amount_mean": round(statistics.fmean(window), 2) if window else amt,
                "velocity_sma": vel,
                "persona": feats.get("persona"),
                "behavioral_drift_score": feats.get("behavioral_drift_score"),
                "merchant_type": feats.get("merchant_type"),
            }
            r.set(f"nexus:dna:profile:{uid}", json.dumps(profile), ex=86400 * 60)

            producer.produce(
                "behavioral-dna-updates",
                key=uid,
                value=json.dumps(profile),
            )
            producer.poll(0)
        except Exception:  # noqa: BLE001
            logger.exception("DNA processing failure")


@app.on_event("startup")
async def startup() -> None:
    threading.Thread(target=kafka_loop, daemon=True).start()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "behavioral-dna-engine"}
