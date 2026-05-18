"""
RealShield Nexus — API Gateway

Bridges Kafka streams to Socket.IO / legacy WebSocket clients for the analyst command center.
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from typing import Any

import socketio
from confluent_kafka import Consumer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nexus.api_gateway")

fastapi_app = FastAPI(title="RealShield Nexus API Gateway", version="2.0.0")

fastapi_app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

sio = socketio.AsyncServer(
    async_mode="asgi",
    cors_allowed_origins="*",
    logger=False,
    engineio_logger=False,
)

TOPICS = [
    "fraud-assessments",
    "fraud-alerts",
    "nexus-incidents",
    "behavioral-dna-updates",
    "replay-events",
    "nexus-orchestration-trace",
]


class WSManager:
    def __init__(self) -> None:
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict[str, Any]) -> None:
        stale: list[WebSocket] = []
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                stale.append(connection)
        for c in stale:
            self.disconnect(c)


ws_manager = WSManager()


def _kafka_bootstrap() -> str:
    import os

    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


async def _emit_nexus(event_type: str, topic: str, data: dict[str, Any]) -> None:
    envelope = {"type": event_type, "topic": topic, "data": data}
    await sio.emit("nexus", envelope)
    await ws_manager.broadcast(envelope)


def kafka_consumer_thread(loop: asyncio.AbstractEventLoop) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": _kafka_bootstrap(),
            "group.id": "nexus_gateway_io_group",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe(TOPICS)
    logger.info("Gateway subscribed: %s", ",".join(TOPICS))

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.warning("Kafka error: %s", msg.error())
            continue
        try:
            topic = msg.topic() or ""
            raw = json.loads(msg.value().decode("utf-8"))
            event_type = (
                "alert"
                if topic == "fraud-alerts"
                else "replay"
                if topic == "replay-events"
                else "incident"
                if topic == "nexus-incidents"
                else "dna"
                if topic == "behavioral-dna-updates"
                else "orchestration"
                if topic == "nexus-orchestration-trace"
                else "assessment"
            )
            asyncio.run_coroutine_threadsafe(_emit_nexus(event_type, topic, raw), loop)
        except Exception:  # noqa: BLE001
            logger.exception("Gateway fan-out failure")


@fastapi_app.on_event("startup")
async def startup_event() -> None:
    loop = asyncio.get_running_loop()
    threading.Thread(target=kafka_consumer_thread, args=(loop,), daemon=True).start()


@fastapi_app.get("/health")
def health_check() -> dict[str, str]:
    return {"status": "healthy", "service": "nexus-api-gateway"}


@fastapi_app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await ws_manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)


@sio.event
async def connect(sid: str, environ: dict, auth: object | None = None) -> bool:
    return True


app = socketio.ASGIApp(sio, other_asgi_app=fastapi_app)
