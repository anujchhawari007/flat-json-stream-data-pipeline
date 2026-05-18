"""Shared typed constants for the Fraud Detection system."""
from __future__ import annotations

from enum import Enum

try:
    from enum import StrEnum  # Python 3.11+
except ImportError:
    class StrEnum(str, Enum):  # type: ignore[no-redef]
        pass


class FraudStatus(StrEnum):
    PENDING    = "PENDING"
    PROCESSING = "PROCESSING"
    APPROVED   = "APPROVED"
    BLOCKED    = "BLOCKED"
    CHALLENGED = "CHALLENGED"


class RiskLevel(StrEnum):
    LOW      = "LOW"
    MEDIUM   = "MEDIUM"
    HIGH     = "HIGH"
    CRITICAL = "CRITICAL"


class DecisionType(StrEnum):
    APPROVE   = "APPROVE"
    BLOCK     = "BLOCK"
    CHALLENGE = "CHALLENGE"


class EventType(StrEnum):
    TRANSACTION_SUBMITTED = "TRANSACTION_SUBMITTED"
    FRAUD_ANALYZED        = "FRAUD_ANALYZED"
    DECISION_MADE         = "DECISION_MADE"
    ALERT_SENT            = "ALERT_SENT"
    AUDIT_LOGGED          = "AUDIT_LOGGED"


# ML score thresholds ─ tuned against training AUC; update via env vars in decision_engine
BLOCK_THRESHOLD:     float = 0.85
CHALLENGE_THRESHOLD: float = 0.60
ALERT_THRESHOLD:     float = 0.70
