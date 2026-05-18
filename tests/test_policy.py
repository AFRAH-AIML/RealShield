"""Unit tests for Nexus autonomous policy matrix."""

import pytest

from nexus_contracts.policy import evaluate_risk_policy
from nexus_contracts.schemas import OrchestrationAction, RiskLevel


@pytest.mark.parametrize(
    ("score", "action", "severity"),
    [
        (0.2, OrchestrationAction.ALLOW, RiskLevel.LOW),
        (0.6, OrchestrationAction.TEMPORARY_HOLD, RiskLevel.MEDIUM),
        (0.8, OrchestrationAction.OTP_CHALLENGE, RiskLevel.HIGH),
        (0.95, OrchestrationAction.FREEZE_CARD, RiskLevel.CRITICAL),
    ],
)
def test_risk_policy_matrix(score, action, severity):
    got_action, got_sev, rationale = evaluate_risk_policy(score)
    assert got_action is action
    assert got_sev is severity
    assert len(rationale) > 10
