import os
import json
import asyncio
import threading
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from confluent_kafka import Consumer

app = FastAPI(title="RealShield API Gateway", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

# Store active websocket connections
class ConnectionManager:
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception:
                pass

manager = ConnectionManager()

def kafka_consumer_thread(loop):
    # Retry connecting to Kafka
    consumer = None
    while not consumer:
        try:
            consumer = Consumer({
                'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
                'group.id': 'api_gateway_ws_group',
                'auto.offset.reset': 'latest'
            })
            consumer.subscribe(['fraud-scores', 'fraud-alerts'])
            print("Connected to Kafka and subscribed to topics.")
        except Exception as e:
            print(f"Waiting for Kafka: {e}")
            import time
            time.sleep(5)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue
        
        try:
            topic = msg.topic()
            data = json.loads(msg.value().decode('utf-8'))
            
            # Create the broadcast message
            payload = {
                "type": "alert" if topic == "fraud-alerts" else "score",
                "data": data
            }
            # Schedule the broadcast in the async event loop
            asyncio.run_coroutine_threadsafe(manager.broadcast(payload), loop)
        except Exception as e:
            print(f"Error processing Kafka message: {e}")

@app.on_event("startup")
async def startup_event():
    # Start Kafka consumer in a background thread to not block the async event loop
    loop = asyncio.get_running_loop()
    thread = threading.Thread(target=kafka_consumer_thread, args=(loop,), daemon=True)
    thread.start()

@app.get("/health")
def health_check():
    return {"status": "healthy"}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            # We just keep the connection alive
            data = await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)
