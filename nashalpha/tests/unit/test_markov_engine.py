"""Unit tests for the Markov state engine (BRD §4.2)."""

from nashalpha.services.game_theory.markov_state_engine.engine import MarkovStateEngine, Regime


def test_fit_produces_row_stochastic_matrix():
    seq = [Regime.BULL, Regime.BULL, Regime.BEAR, Regime.BULL, Regime.CHURN, Regime.BULL]
    matrix = MarkovStateEngine.fit(seq)
    for row in matrix.rows.values():
        assert abs(sum(row.values()) - 1.0) < 1e-9


def test_unobserved_regime_gets_uniform_smoothing():
    seq = [Regime.BULL, Regime.BULL, Regime.BULL]  # no transitions from BEAR or CHURN
    matrix = MarkovStateEngine.fit(seq)
    bear_row = matrix.rows[Regime.BEAR]
    # All three regimes get equal probability under uniform smoothing.
    assert all(abs(v - 1.0 / 3.0) < 1e-9 for v in bear_row.values())


def test_mixed_strategy_returns_next_step_distribution():
    engine = MarkovStateEngine()
    seq = [Regime.BULL, Regime.BEAR, Regime.BULL, Regime.BEAR]
    matrix = engine.fit(seq)
    dist = engine.mixed_strategy(Regime.BULL, matrix)
    assert dist[Regime.BEAR] > 0.5
