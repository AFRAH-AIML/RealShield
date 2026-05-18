"""
Autonomous risk orchestration decision matrix.

Fraud Score    Action
0.0–0.5        Allow
0.5–0.75       Monitor (+ hold pattern for demo)
0.75–0.9       OTP challenge
>0.9           Freeze card
"""

from __future__ import annotations

from nexus_contracts.schemas import OrchestrationAction, RiskLevel


def evaluate_risk_policy(fraud_score: float) -> tuple[OrchestrationAction, RiskLevel, str]:
    """
    Returns (action, severity, rationale) from the production-style policy matrix.
    Boundaries are upper-exclusive except the last bucket (mirrors ops playbooks).
    """
    if fraud_score < 0.5:
        return (
            OrchestrationAction.ALLOW,
            RiskLevel.LOW,
            "Score below monitoring threshold; authorize under baseline telemetry.",
        )
    if fraud_score < 0.75:
        return (
            OrchestrationAction.TEMPORARY_HOLD,
            RiskLevel.MEDIUM,
            "Elevated score — soft hold + enhanced monitoring for velocity and device context.",
        )
    if fraud_score < 0.9:
        return (
            OrchestrationAction.OTP_CHALLENGE,
            RiskLevel.HIGH,
            "Strong fraud signal — step-up authentication before settlement.",
        )
    return (
        OrchestrationAction.FREEZE_CARD,
        RiskLevel.CRITICAL,
        "Critical threshold exceeded — freeze funding instrument and escalate.",
    )


def risk_level_from_score(fraud_score: float) -> RiskLevel:
    """Heuristic risk band for explainability layer (may differ slightly from policy bucket)."""
    if fraud_score < 0.35:
        return RiskLevel.LOW
    if fraud_score < 0.55:
        return RiskLevel.MEDIUM
    if fraud_score < 0.8:
        return RiskLevel.HIGH
    return RiskLevel.CRITICAL
