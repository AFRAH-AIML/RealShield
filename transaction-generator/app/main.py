import os
import time
import json
from faker import Faker
from confluent_kafka import Producer

fake = Faker()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TPS = int(os.getenv("TPS", "100"))

producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})

def generate_transaction():
    return {
        "transaction_id": fake.uuid4(),
        "user_id": fake.uuid4(),
        "amount": round(fake.random.uniform(1.0, 5000.0), 2),
        "location": fake.city(),
        "merchant_type": fake.company_suffix(),
        "timestamp": time.time(),
        "device_id": fake.uuid4(),
        "ip_address": fake.ipv4()
    }

def main():
    print(f"Starting Transaction Generator at {TPS} TPS")
    delay = 1.0 / TPS
    topic = "transactions"
    
    while True:
        try:
            tx = generate_transaction()
            producer.produce(topic, key=tx["user_id"], value=json.dumps(tx))
            producer.poll(0)
            time.sleep(delay)
        except Exception as e:
            print(f"Error generating transaction: {e}")
            time.sleep(1)

if __name__ == "__main__":
    main()
