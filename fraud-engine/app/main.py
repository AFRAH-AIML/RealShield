import os
import json
import joblib
import pandas as pd
from confluent_kafka import Consumer, Producer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

# Load Models
try:
    xgb_model = joblib.load('models/xgb_model.pkl')
    iso_forest = joblib.load('models/iso_forest.pkl')
    print("Synthetic Models loaded successfully.")
except Exception as e:
    print(f"Warning: Could not load models ({e}). Please run train.py first.")
    xgb_model = None
    iso_forest = None

consumer = Consumer({
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'group.id': 'fraud_engine_group',
    'auto.offset.reset': 'latest'
})
producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})

def score_transaction(features):
    if xgb_model and iso_forest:
        # Create DataFrame for model input
        df = pd.DataFrame([{
            'amount': features.get('amount', 0.0),
            'transaction_velocity': features.get('transaction_velocity', 1.0),
            'average_spend': features.get('average_spend', 100.0),
            'location_risk': features.get('location_risk', 0.1)
        }])
        
        # XGBoost probability of fraud (class 1)
        xgb_prob = float(xgb_model.predict_proba(df)[0][1])
        # Isolation Forest anomaly score (negative is anomaly)
        iso_score = float(iso_forest.decision_function(df)[0])
        
        # Normalize iso_score roughly between 0 and 1 (lower score means higher risk)
        normalized_iso_risk = max(0.0, min(1.0, -iso_score + 0.5))
        
        # Ensemble scoring (70% XGBoost, 30% Isolation Forest)
        fraud_score = (0.7 * xgb_prob) + (0.3 * normalized_iso_risk)
        
    else:
        # Fallback to random if models aren't trained
        import random
        fraud_score = random.uniform(0.0, 1.0)

    # Use a realistic threshold of 0.65 for the synthetic data
    is_fraud = fraud_score > 0.65
    
    explanation = "Normal Transaction"
    if is_fraud:
        if features.get('amount', 0) > 400 and features.get('transaction_velocity', 0) > 2.5:
            explanation = "High amount with velocity spike"
        elif features.get('location_risk', 0) > 0.7:
            explanation = "High location risk"
        else:
            explanation = "Anomalous behavioral pattern"

    return {
        "transaction_id": features.get("transaction_id"),
        "user_id": features.get("user_id"),
        "amount": f"${features.get('amount', 0):.2f}",
        "location": features.get("location", "Unknown City"),
        "fraud_score": fraud_score,
        "is_fraud": is_fraud,
        "confidence": round(abs(fraud_score - 0.5) * 2, 2), # 0 to 1 confidence
        "explanation": explanation
    }

def main():
    consumer.subscribe(['engineered-features'])
    print("Starting Fraud Detection Engine")
    
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue
            
        try:
            features = json.loads(msg.value().decode('utf-8'))
            score = score_transaction(features)
            
            # Publish to fraud alerts if high risk, and also general scores topic
            producer.produce("fraud-scores", key=score["user_id"], value=json.dumps(score))
            if score["is_fraud"]:
                producer.produce("fraud-alerts", key=score["user_id"], value=json.dumps(score))
                
            producer.poll(0)
        except Exception as e:
            print(f"Error scoring transaction: {e}")

if __name__ == "__main__":
    main()
