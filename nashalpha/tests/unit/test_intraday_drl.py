"""Unit tests for the intraday DRL agent stub (BRD §5.1)."""

from nashalpha.services.engines.intraday_drl.agent import Action, IntradayDRLAgent, IntradayState


def _state(**kwargs):
    base = dict(
        ticker="NVDA",
        order_book_imbalance=0.0,
        short_term_oscillator=0.0,
        sentiment_delta=0.0,
        regime_bull_prob=0.5,
        probit_up_prob=0.5,
    )
    base.update(kwargs)
    return IntradayState(**base)


def test_strong_bullish_signal_returns_buy():
    a = IntradayDRLAgent()
    action, prob = a.act(_state(order_book_imbalance=1.0, sentiment_delta=1.0, probit_up_prob=0.9))
    assert action == Action.BUY
    assert prob > 0.5


def test_strong_bearish_signal_returns_sell():
    a = IntradayDRLAgent()
    action, _ = a.act(_state(order_book_imbalance=-1.0, sentiment_delta=-1.0, probit_up_prob=0.1))
    assert action == Action.SELL


def test_neutral_signal_holds():
    a = IntradayDRLAgent()
    action, _ = a.act(_state())
    assert action == Action.HOLD
