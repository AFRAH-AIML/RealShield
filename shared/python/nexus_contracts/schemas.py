"""
Pydantic contracts for Kafka and REST payloads across Nexus microservices.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field


class RiskLevel(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class OrchestrationAction(str, Enum):
    ALLOW = "ALLOW"
    MONITOR = "MONITOR"
    TEMPORARY_HOLD = "TEMPORARY_HOLD"
    OTP_CHALLENGE = "OTP_CHALLENGE"
    FREEZE_CARD = "FREEZE_CARD"
    LOCK_ACCOUNT = "LOCK_ACCOUNT"
    ANALYST_ESCALATION = "ANALYST_ESCALATION"
    NOTIFY_CUSTOMER = "NOTIFY_CUSTOMER"


class FraudAssessmentPayload(BaseModel):
    """Post-model explainable fraud assessment emitted by the fraud-engine."""

    model_config = ConfigDict(extra="ignore")

    transaction_id: str
    user_id: str
    fraud_score: float = Field(ge=0.0, le=1.0)
    risk_level: RiskLevel
    fraud_type: str
    confidence: float = Field(description="Model confidence 0-100 scale")
    reasons: list[str] = Field(default_factory=list)
    feature_importance: dict[str, float] = Field(default_factory=dict)
    shap_values: dict[str, float] | None = Field(
        default=None, description="Signed SHAP contributions for waterfall-style UI"
    )
    recommended_action: OrchestrationAction
    amount_display: str = "$0.00"
    location: str = "Unknown"
    merchant_type: str | None = None
    device_id: str | None = None
    ip_address: str | None = None
    persona: str | None = None
    behavioral_drift_score: float | None = None
    is_fraud: bool = False
    raw_features: dict[str, Any] = Field(default_factory=dict)


class NexusIncidentPayload(BaseModel):
    """Incident created by risk-orchestrator after policy evaluation."""

    model_config = ConfigDict(extra="ignore")

    incident_id: str = Field(default_factory=lambda: str(uuid4()))
    transaction_id: str
    user_id: str
    severity: RiskLevel
    fraud_score: float
    fraud_type: str
    orchestrated_action: OrchestrationAction
    policy_rationale: str
    assessment_snapshot: dict[str, Any] = Field(default_factory=dict)
    narrative: str | None = None
    status: str = Field(default="open")
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    entities: dict[str, Any] = Field(default_factory=dict)
