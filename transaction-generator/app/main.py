"""
RealShield Nexus — synthetic transaction generator with behavioral personas.

Emits to Kafka `transactions` for the streaming pipeline; supports stable UUIDs per persona
for longitudinal Behavioral DNA demos.
"""

from __future__ import annotations

import json
import os
import random
import time
import uuid

from confluent_kafka import Producer
from faker import Faker

fake = Faker()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TPS = int(os.getenv("TPS", "6"))
TOPIC = os.getenv("KAFKA_TX_TOPIC", "transactions")

# Stable pseudo-identities for believable longitudinal intelligence demos.
PERSONA_SEEDS = {
    "traveler": "11111111-1111-4111-8111-111111111111",
    "student": "22222222-2222-4222-8222-222222222222",
    "business_user": "33333333-3333-4333-8333-333333333333",
    "high_spender": "44444444-4444-4444-8444-444444444444",
    "suspicious_attacker": "55555555-5555-4555-8555-555555555555",
}

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})


def _persona_user_id(persona: str) -> str:
    seed = PERSONA_SEEDS.get(persona)
    if not seed:
        return str(uuid.uuid4())
    return str(uuid.uuid5(uuid.NAMESPACE_URL, seed))


def _pick_persona() -> str:
    return random.choices(
        population=list(PERSONA_SEEDS.keys()),
        weights=[0.22, 0.22, 0.22, 0.22, 0.12],
        k=1,
    )[0]


def generate_transaction() -> dict:
    persona = _pick_persona()
    user_id = _persona_user_id(persona)

    if persona == "suspicious_attacker":
        amount = round(random.uniform(5.0, 95.0), 2)
    elif persona == "student":
        amount = round(random.uniform(3.0, 120.0), 2)
    elif persona == "high_spender":
        amount = round(random.uniform(120.0, 6500.0), 2)
    else:
        amount = round(random.uniform(8.0, 4200.0), 2)

    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id,
        "amount": amount,
        "location": fake.city(),
        "merchant_type": fake.company_suffix(),
        "timestamp": time.time(),
        "device_id": str(uuid.uuid4()) if persona == "suspicious_attacker" else str(uuid.uuid4()),
        "ip_address": fake.ipv4(),
        "persona": persona,
    }


def main():
    print(f"Nexus Simulation Engine (generator) @ {TPS} TPS")
    delay = 1.0 / max(TPS, 1)
    while True:
        try:
            tx = generate_transaction()
            producer.produce(TOPIC, key=tx["user_id"], value=json.dumps(tx))
            producer.poll(0)
            time.sleep(delay)
        except Exception as e:  # noqa: BLE001
            print(f"Error generating transaction: {e}")
            time.sleep(1)


if __name__ == "__main__":
    main()
