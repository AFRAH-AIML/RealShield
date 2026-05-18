"""
RealShield Nexus — Relationship Graph Service

Persists entity-relationship intelligence into Neo4j for fraud ring analytics.
"""

from __future__ import annotations

import json
import logging
import threading
from typing import Any

from confluent_kafka import Consumer
from fastapi import FastAPI
from neo4j import GraphDatabase

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nexus.graph")

app = FastAPI(title="RealShield Nexus — Relationship Graph", version="1.0.0")


def _driver():
    import os

    uri = os.getenv("NEO4J_URI", "bolt://localhost:7687")
    user = os.getenv("NEO4J_USER", "neo4j")
    password = os.getenv("NEO4J_PASSWORD", "neo4j")
    return GraphDatabase.driver(uri, auth=(user, password))


def kafka_loop() -> None:
    import os

    driver = _driver()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "nexus_graph_service_group",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe(["fraud-assessments"])
    logger.info("Graph intelligence subscribed to fraud-assessments")

    cypher_merge = """
    MERGE (u:User {id: $user_id})
    MERGE (t:Transaction {id: $transaction_id})
    SET t.fraud_score = $fraud_score,
        t.risk_level = $risk_level,
        t.fraud_type = $fraud_type
    MERGE (u)-[:INITIATED]->(t)
    """

    cypher_device = """
    MERGE (d:Device {id: $device_id})
    MERGE (u:User {id: $user_id})
    MERGE (u)-[:USES_DEVICE]->(d)
    """

    cypher_ip = """
    MERGE (ip:IPAddress {address: $ip})
    MERGE (u:User {id: $user_id})
    MERGE (u)-[:FROM_IP]->(ip)
    """

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.warning("Kafka: %s", msg.error())
            continue
        try:
            raw: dict[str, Any] = json.loads(msg.value().decode("utf-8"))
            params = {
                "user_id": raw.get("user_id"),
                "transaction_id": raw.get("transaction_id"),
                "fraud_score": float(raw.get("fraud_score", 0.0)),
                "risk_level": raw.get("risk_level", "unknown"),
                "fraud_type": raw.get("fraud_type", "unknown"),
            }
            with driver.session() as session:
                session.run(cypher_merge, params)
                did = raw.get("device_id")
                if did:
                    session.run(cypher_device, {"device_id": did, "user_id": params["user_id"]})
                ip = raw.get("ip_address")
                if ip:
                    session.run(cypher_ip, {"ip": ip, "user_id": params["user_id"]})
        except Exception:  # noqa: BLE001
            logger.exception("Graph upsert failed")


@app.on_event("startup")
async def startup() -> None:
    threading.Thread(target=kafka_loop, daemon=True).start()


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "relationship-graph-service"}


@app.get("/graph/summary")
def summary() -> dict[str, Any]:
    """Lightweight sanity endpoint for demos — counts nodes."""

    driver = _driver()
    with driver.session() as session:
        users = session.run("MATCH (u:User) RETURN count(u) AS c").single()["c"]
        txs = session.run("MATCH (t:Transaction) RETURN count(t) AS c").single()["c"]
    return {"users": users, "transactions": txs}
