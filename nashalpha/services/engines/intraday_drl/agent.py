"""Intraday DRL agent (BRD §5.1) — PPO Actor-Critic stub.

The real training loop runs inside SageMaker RL on g5 GPU instances;
this module is the inference-side wrapper that gets loaded into the
SageMaker real-time endpoint container. It is intentionally framework-
agnostic so the production code can swap between Stable-Baselines3 and
RLlib without touching the calling Lambda.

The 15:45 EST flat-close rule (BRD §5.1) is enforced by the
``intraday-flat-close`` Step Function — this agent only emits signals.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class Action(int, Enum):
    SELL = -1
    HOLD = 0
    BUY = 1


@dataclass
class IntradayState:
    ticker: str
    order_book_imbalance: float
    short_term_oscillator: float
    sentiment_delta: float
    regime_bull_prob: float
    probit_up_prob: float


class IntradayDRLAgent:
    """Stub agent. ``policy`` is a callable that maps state vectors to
    action distributions; the production agent uses a PyTorch actor head."""

    def __init__(self, policy=None) -> None:
        self._policy = policy or self._default_policy

    @staticmethod
    def _default_policy(state: IntradayState) -> dict[Action, float]:
        """A toy heuristic so the stub returns plausible action distributions.
        In production this is replaced by the trained PPO policy network."""
        score = (
            0.4 * state.order_book_imbalance
            + 0.2 * state.short_term_oscillator
            + 0.2 * state.sentiment_delta
            + 0.1 * (state.regime_bull_prob - 0.5)
            + 0.1 * (state.probit_up_prob - 0.5)
        )
        if score > 0.2:
            return {Action.BUY: 0.7, Action.HOLD: 0.25, Action.SELL: 0.05}
        if score < -0.2:
            return {Action.SELL: 0.7, Action.HOLD: 0.25, Action.BUY: 0.05}
        return {Action.HOLD: 0.7, Action.BUY: 0.15, Action.SELL: 0.15}

    def act(self, state: IntradayState) -> tuple[Action, float]:
        dist = self._policy(state)
        best_action = max(dist.items(), key=lambda kv: kv[1])
        return best_action[0], best_action[1]
