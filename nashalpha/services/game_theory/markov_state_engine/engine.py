"""Speculator-vs-Market Markov state engine (BRD §4.2).

The asset distribution is modelled as a two-player zero-sum game where
Player 1 is our trading entity and Player 2 ("the Market") plays
historical price-state patterns. Market actions are drawn from a
Markov chain over discrete regimes; Nash mixed strategies determine
optimal position sizing under worst-case market scenarios.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from enum import Enum


class Regime(str, Enum):
    BULL = "bull"
    BEAR = "bear"
    CHURN = "churn"


@dataclass
class TransitionMatrix:
    """Row-stochastic transition matrix indexed by Regime."""

    rows: dict[Regime, dict[Regime, float]]

    def step(self, current: Regime) -> dict[Regime, float]:
        return self.rows[current]


class MarkovStateEngine:
    """Estimates transition probabilities via MLE on observed regime
    sequences, then returns mixed-strategy distributions for the
    Speculator-vs-Market game."""

    @staticmethod
    def fit(sequence: list[Regime]) -> TransitionMatrix:
        if not sequence:
            raise ValueError("sequence must contain at least one regime observation")
        counts: dict[Regime, Counter] = {r: Counter() for r in Regime}
        for a, b in zip(sequence, sequence[1:]):
            counts[a][b] += 1
        rows: dict[Regime, dict[Regime, float]] = {}
        for r in Regime:
            total = sum(counts[r].values())
            if total == 0:
                # Smooth uniformly so unobserved regimes don't crash inference.
                rows[r] = {target: 1.0 / len(Regime) for target in Regime}
            else:
                rows[r] = {target: counts[r][target] / total for target in Regime}
        return TransitionMatrix(rows=rows)

    def mixed_strategy(self, current: Regime, matrix: TransitionMatrix) -> dict[Regime, float]:
        """Returns the regime probability vector at the next step."""
        return matrix.step(current)
