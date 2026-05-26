"""Long-term End-to-End portfolio optimizer (BRD §5.3).

Combines statistical forecasts with a utility-driven allocation
framework. Outputs portfolio weights on the preference-sensitive
efficient frontier — bypassing the errors of classical two-stage
mean-variance optimisation (Wang et al., 2024).
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class AllocationResult:
    weights: dict[str, float]
    expected_return: float
    variance: float
    utility: float


class LongTermOptimizer:
    """Stub interface for the E2E optimiser invoked by SageMaker Batch
    Transform during the monthly-rebalance Step Function."""

    def __init__(self, risk_aversion: float = 3.0) -> None:
        if risk_aversion <= 0:
            raise ValueError("risk_aversion must be positive")
        self.risk_aversion = risk_aversion

    def optimize(self, expected_returns: dict[str, float], variances: dict[str, float]) -> AllocationResult:
        """Naïve mean-variance heuristic so the stub returns a normalised
        weight vector. Production replaces this with the trained E2E model.
        """
        if not expected_returns:
            return AllocationResult(weights={}, expected_return=0.0, variance=0.0, utility=0.0)

        # Score = expected_return - 0.5 * risk_aversion * variance
        scores = {
            t: expected_returns[t] - 0.5 * self.risk_aversion * variances.get(t, 0.0)
            for t in expected_returns
        }
        # Long-only, clip negatives, normalise.
        clipped = {t: max(0.0, s) for t, s in scores.items()}
        total = sum(clipped.values())
        if total == 0:
            equal = 1.0 / len(clipped)
            weights = {t: equal for t in clipped}
        else:
            weights = {t: clipped[t] / total for t in clipped}

        port_return = sum(weights[t] * expected_returns[t] for t in weights)
        port_var = sum(weights[t] ** 2 * variances.get(t, 0.0) for t in weights)
        utility = port_return - 0.5 * self.risk_aversion * port_var
        return AllocationResult(weights, port_return, port_var, utility)
