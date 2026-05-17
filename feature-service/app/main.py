import os
import json
import time
from confluent_kafka import Consumer, Producer
import redis
import random

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

# Wait for Kafka
consumer = None
while not consumer:
    try:
        consumer = Consumer({
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': 'feature_service_group',
            'auto.offset.reset': 'latest'
        })
        consumer.subscribe(['transactions'])
    except:
        time.sleep(2)

producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})
r = redis.Redis.from_url(REDIS_URL)

def process_transaction(tx):
    # Simulate feature engineering based on the raw transaction
    amount = tx.get("amount", 0.0)
    
    # Introduce some logical variations
    # High amounts might trigger higher velocity or location risk simulations
    is_high_value = amount > 300
    
    velocity = random.uniform(2.0, 4.0) if is_high_value else random.uniform(0.5, 1.5)
    loc_risk = random.uniform(0.6, 1.0) if is_high_value else random.uniform(0.0, 0.4)
    
    features = {
        "transaction_id": tx.get("transaction_id"),
        "user_id": tx.get("user_id"),
        "amount": amount,
        "location": tx.get("location"),
        "transaction_velocity": velocity,
        "average_spend": 100.0,
        "location_risk": loc_risk
    }
    # Store features in redis for quick lookup (simulation)
    r.set(f"user_features:{tx['user_id']}", json.dumps(features), ex=3600)
    return features

def main():
    print("Starting Feature Engineering Service")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue
            
        try:
            tx = json.loads(msg.value().decode('utf-8'))
            features = process_transaction(tx)
            producer.produce("engineered-features", key=features["user_id"], value=json.dumps(features))
            producer.poll(0)
        except Exception as e:
            print(f"Error processing message: {e}")

if __name__ == "__main__":
    main()
