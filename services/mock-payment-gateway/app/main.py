"""
RealShield Nexus — Mock Payment Gateway

Customer-facing façade for demos: issues JWTs with RBAC claims and publishes authorized spend events.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from typing import Literal

from confluent_kafka import Producer
from fastapi import Depends, FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel, Field

ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60

app = FastAPI(title="RealShield Nexus — Mock Payment Gateway", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
security = HTTPBearer(auto_error=False)

SECRET_KEY = os.getenv("JWT_SECRET", "nexus-dev-secret-change-me")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

# Demo accounts — DO NOT use in production.
USER_DB = {
    "analyst@test.com": {
        "password": pwd_context.hash("Nexus!234"),
        "role": "analyst",
        "persona": "business_user",
    },
    "admin@test.com": {
        "password": pwd_context.hash("Nexus!234"),
        "role": "admin",
        "persona": "high_spender",
    },
}


class LoginRequest(BaseModel):
    email: str
    password: str


class PaymentRequest(BaseModel):
    amount: float = Field(gt=0, le=250000)
    merchant: str
    persona: str | None = None


def create_token(subject: str, role: Literal["analyst", "admin"]) -> str:
    payload = {
        "sub": subject,
        "role": role,
        "iat": int(time.time()),
        "exp": int(time.time()) + 60 * ACCESS_TOKEN_EXPIRE_MINUTES,
    }
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)


def get_current_user(creds: HTTPAuthorizationCredentials | None = Depends(security)) -> dict:
    if creds is None or creds.scheme.lower() != "bearer":
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="not authenticated")
    try:
        payload = jwt.decode(creds.credentials, SECRET_KEY, algorithms=[ALGORITHM])
        return {"email": payload.get("sub"), "role": payload.get("role")}
    except JWTError as exc:
        raise HTTPException(status_code=401, detail="invalid token") from exc


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "healthy", "service": "mock-payment-gateway"}


@app.post("/auth/login")
def login(body: LoginRequest) -> dict[str, str]:
    user = USER_DB.get(body.email)
    if not user or not pwd_context.verify(body.password, user["password"]):
        raise HTTPException(status_code=401, detail="invalid credentials")
    token = create_token(body.email, user["role"])
    return {"access_token": token, "token_type": "bearer", "role": user["role"]}


@app.post("/api/v1/payments")
def create_payment(body: PaymentRequest, user: dict = Depends(get_current_user)) -> dict[str, str]:
    if user["role"] not in {"analyst", "admin"}:
        raise HTTPException(status_code=403, detail="forbidden")

    persona = body.persona or USER_DB.get(user["email"], {}).get("persona", "standard")
    tx = {
        "transaction_id": str(uuid.uuid4()),
        "user_id": str(uuid.uuid5(uuid.NAMESPACE_URL, user["email"])),
        "amount": round(float(body.amount), 2),
        "location": "Digital Commerce",
        "merchant_type": body.merchant,
        "timestamp": time.time(),
        "device_id": str(uuid.uuid4()),
        "ip_address": "203.0.113.42",
        "persona": persona,
        "origin": "mock-payment-gateway",
    }
    producer.produce("transactions", key=tx["user_id"], value=json.dumps(tx))
    producer.poll(0)
    return {"status": "accepted", "transaction_id": tx["transaction_id"]}
