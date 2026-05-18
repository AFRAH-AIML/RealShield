import os

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from xgboost import XGBClassifier


def generate_synthetic_data(n_samples=50000):
    """
    Balanced synthetic dataset aligned with feature-service outputs.

    Features: amount, transaction_velocity, average_spend, location_risk, device_risk
    """
    np.random.seed(42)

    n_normal = int(n_samples * 0.95)
    normal_amount = np.random.lognormal(mean=3, sigma=1, size=n_normal)
    normal_velocity = np.random.normal(loc=1.0, scale=0.3, size=n_normal)
    normal_spend = np.random.normal(loc=100, scale=40, size=n_normal)
    normal_loc = np.random.beta(a=2, b=8, size=n_normal)
    normal_device = np.random.beta(a=2, b=8, size=n_normal)

    n_fraud = n_samples - n_normal
    fraud_amount = np.random.lognormal(mean=6, sigma=1.2, size=n_fraud)
    fraud_velocity = np.random.normal(loc=3.5, scale=1.0, size=n_fraud)
    fraud_spend = np.random.normal(loc=100, scale=40, size=n_fraud)
    fraud_loc = np.random.beta(a=8, b=2, size=n_fraud)
    fraud_device = np.random.beta(a=8, b=2, size=n_fraud)

    amount = np.concatenate([normal_amount, fraud_amount])
    velocity = np.concatenate([normal_velocity, fraud_velocity])
    spend = np.concatenate([normal_spend, fraud_spend])
    loc_risk = np.concatenate([normal_loc, fraud_loc])
    device_risk = np.concatenate([normal_device, fraud_device])
    y = np.concatenate([np.zeros(n_normal), np.ones(n_fraud)])

    idx = np.random.permutation(n_samples)
    X = pd.DataFrame(
        {
            "amount": amount[idx],
            "transaction_velocity": velocity[idx],
            "average_spend": spend[idx],
            "location_risk": loc_risk[idx],
            "device_risk": device_risk[idx],
        }
    )
    y = y[idx].astype(int)
    return X, y


def train_models():
    print("Generating balanced synthetic fraud data (Nexus feature set)...")
    X, y = generate_synthetic_data()

    print("Training XGBoost Classifier...")
    xgb_model = XGBClassifier(
        eval_metric="logloss",
        max_depth=6,
        learning_rate=0.05,
        n_estimators=200,
        subsample=0.9,
        colsample_bytree=0.9,
    )
    xgb_model.fit(X, y)

    print("Training Isolation Forest...")
    iso_forest = IsolationForest(contamination=0.05, random_state=42)
    iso_forest.fit(X)

    os.makedirs("models", exist_ok=True)
    joblib.dump(xgb_model, "models/xgb_model.pkl")
    joblib.dump(iso_forest, "models/iso_forest.pkl")
    print("Models saved successfully to models/ directory.")


if __name__ == "__main__":
    train_models()
