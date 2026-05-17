import pandas as pd
import numpy as np
from xgboost import XGBClassifier
from sklearn.ensemble import IsolationForest
import joblib
import os

def generate_synthetic_data(n_samples=50000):
    # Generates a realistic synthetic banking dataset
    # Features: amount, transaction_velocity, average_spend, location_risk
    np.random.seed(42)
    
    # Normal transactions
    n_normal = int(n_samples * 0.95)
    normal_amount = np.random.lognormal(mean=3, sigma=1, size=n_normal) # typical amounts $20-$100
    normal_velocity = np.random.normal(loc=1.0, scale=0.3, size=n_normal)
    normal_spend = np.random.normal(loc=100, scale=40, size=n_normal)
    normal_loc = np.random.beta(a=2, b=8, size=n_normal) # heavily skewed towards 0 (low risk)
    
    # Fraud transactions
    n_fraud = n_samples - n_normal
    fraud_amount = np.random.lognormal(mean=6, sigma=1.2, size=n_fraud) # high amounts
    fraud_velocity = np.random.normal(loc=3.5, scale=1.0, size=n_fraud) # high velocity
    fraud_spend = np.random.normal(loc=100, scale=40, size=n_fraud)
    fraud_loc = np.random.beta(a=8, b=2, size=n_fraud) # skewed towards 1 (high risk)
    
    amount = np.concatenate([normal_amount, fraud_amount])
    velocity = np.concatenate([normal_velocity, fraud_velocity])
    spend = np.concatenate([normal_spend, fraud_spend])
    loc_risk = np.concatenate([normal_loc, fraud_loc])
    
    y = np.concatenate([np.zeros(n_normal), np.ones(n_fraud)])
    
    # Shuffle
    idx = np.random.permutation(n_samples)
    
    X = pd.DataFrame({
        'amount': amount[idx],
        'transaction_velocity': velocity[idx],
        'average_spend': spend[idx],
        'location_risk': loc_risk[idx]
    })
    y = y[idx].astype(int)
    
    return X, y

def train_models():
    print("Generating balanced synthetic fraud data...")
    X, y = generate_synthetic_data()
    
    print("Training XGBoost Classifier...")
    xgb_model = XGBClassifier(eval_metric='logloss', use_label_encoder=False)
    xgb_model.fit(X, y)
    
    print("Training Isolation Forest...")
    iso_forest = IsolationForest(contamination=0.05, random_state=42)
    iso_forest.fit(X)
    
    # Save models
    os.makedirs('models', exist_ok=True)
    joblib.dump(xgb_model, 'models/xgb_model.pkl')
    joblib.dump(iso_forest, 'models/iso_forest.pkl')
    print("Models saved successfully to models/ directory.")

if __name__ == "__main__":
    train_models()
