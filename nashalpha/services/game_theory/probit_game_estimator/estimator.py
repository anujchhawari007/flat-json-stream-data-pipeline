"""Non-cooperative Probit game estimator (BRD §4.1).

Features extracted from technical/fundamental data are treated as
non-cooperative players. Strategy vectors maximise the log-likelihood
of observed binary direction shifts; convergence is via Differential
Evolution (DE) onto a Nash equilibrium parameter profile.

The heavy lift lives in a SageMaker Processing Job (overnight). This
module exposes the in-cluster pod's read/predict surface — given a
trained parameter set, classify the next-bar direction.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


def _norm_cdf(x: float) -> float:
    """Standard normal CDF — used as the Probit link function."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


@dataclass
class NashEquilibriumParams:
    """Coefficient vector that emerges from the DE-driven Nash search."""

    intercept: float
    coefficients: list[float]
    converged: bool
    log_likelihood: float


class ProbitGameEstimator:
    """Inference-only wrapper. Training uses scipy.optimize.differential_evolution
    in a SageMaker Processing container; the resulting NashEquilibriumParams
    is loaded here."""

    def __init__(self, params: NashEquilibriumParams) -> None:
        self.params = params

    def probability(self, features: list[float]) -> float:
        if len(features) != len(self.params.coefficients):
            raise ValueError(
                f"feature dim mismatch: got {len(features)}, expected {len(self.params.coefficients)}"
            )
        linear = self.params.intercept + sum(c * f for c, f in zip(self.params.coefficients, features))
        return _norm_cdf(linear)

    def classify(self, features: list[float], threshold: float = 0.5) -> tuple[int, float]:
        p = self.probability(features)
        return (1 if p >= threshold else 0), p
