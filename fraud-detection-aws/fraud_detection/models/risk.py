"""Risk assessment and fraud decision models."""
from __future__ import annotations

import dataclasses
import sys
from typing import Any

from fraud_detection.common.constants import DecisionType, RiskLevel

_DATACLASS_KWARGS: dict = {"frozen": True}
if sys.version_info >= (3, 10):
    _DATACLASS_KWARGS["slots"] = True


@dataclasses.dataclass(**_DATACLASS_KWARGS)
class RiskAssessment:
    """Output of the Fraud Detection Engine for a single transaction.

    ml_score: 0.0–1.0 from SageMaker; -1.0 signals SageMaker unavailable
              (decision_engine falls back to rule-only scoring).
    rule_violations: tuple (immutable) of violated rule names so this frozen
                     dataclass remains hashable.
    explanation: per-rule human-readable reason; excluded from hash/compare
                 since dicts are not hashable.
    """
    transaction_id:  str
    ml_score:        float
    rule_violations: tuple[str, ...]
    risk_level:      RiskLevel
    explanation:     dict[str, str] = dataclasses.field(
        default_factory=dict,
        hash=False,
        compare=False,
    )


@dataclasses.dataclass(**_DATACLASS_KWARGS)
class FraudDecision:
    """Final decision produced by the Decision Engine."""
    transaction_id: str
    decision:       DecisionType
    reason:         str
    confidence:     float
    latency_ms:     int
