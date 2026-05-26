"""Unit tests for the long-term E2E optimiser (BRD §5.3)."""

import pytest

from nashalpha.services.engines.longterm_e2e_optimizer.optimizer import LongTermOptimizer


def test_weights_sum_to_one():
    o = LongTermOptimizer(risk_aversion=2.0)
    result = o.optimize(
        expected_returns={"AAPL": 0.10, "MSFT": 0.08, "JNJ": 0.05},
        variances={"AAPL": 0.04, "MSFT": 0.03, "JNJ": 0.02},
    )
    assert abs(sum(result.weights.values()) - 1.0) < 1e-9


def test_all_negative_scores_falls_back_to_equal_weight():
    o = LongTermOptimizer(risk_aversion=100.0)
    result = o.optimize(
        expected_returns={"X": -0.1, "Y": -0.2},
        variances={"X": 1.0, "Y": 1.0},
    )
    # With very high risk aversion + negative returns all scores clip to 0 -> equal weight.
    assert result.weights["X"] == pytest.approx(0.5)
    assert result.weights["Y"] == pytest.approx(0.5)


def test_empty_inputs_returns_empty_allocation():
    o = LongTermOptimizer()
    result = o.optimize({}, {})
    assert result.weights == {}


def test_negative_risk_aversion_raises():
    with pytest.raises(ValueError):
        LongTermOptimizer(risk_aversion=-1.0)
