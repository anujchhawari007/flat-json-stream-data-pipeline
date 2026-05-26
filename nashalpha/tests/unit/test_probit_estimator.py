"""Unit tests for the Probit game estimator (BRD §4.1)."""

import pytest

from nashalpha.services.game_theory.probit_game_estimator.estimator import (
    NashEquilibriumParams,
    ProbitGameEstimator,
)


def _params():
    return NashEquilibriumParams(
        intercept=0.0,
        coefficients=[1.0, -0.5, 0.25],
        converged=True,
        log_likelihood=-123.4,
    )


def test_probability_in_range():
    e = ProbitGameEstimator(_params())
    assert 0.0 <= e.probability([0.0, 0.0, 0.0]) <= 1.0


def test_positive_features_push_probability_up():
    e = ProbitGameEstimator(_params())
    p_low = e.probability([-2.0, 2.0, -2.0])
    p_high = e.probability([2.0, -2.0, 2.0])
    assert p_high > p_low


def test_classify_threshold():
    e = ProbitGameEstimator(_params())
    label, _ = e.classify([3.0, 0.0, 0.0])
    assert label == 1
    label, _ = e.classify([-3.0, 0.0, 0.0])
    assert label == 0


def test_dim_mismatch_raises():
    e = ProbitGameEstimator(_params())
    with pytest.raises(ValueError):
        e.probability([1.0, 2.0])
