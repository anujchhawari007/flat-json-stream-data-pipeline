"""Unit tests for the TokenBucket rate limiter (BRD §3.1 / §6.3)."""

import pytest

from nashalpha.services.shared.rate_limiter import TokenBucket


def test_token_bucket_drains():
    tb = TokenBucket(rate_per_sec=10.0, capacity=10.0)
    for _ in range(10):
        assert tb.try_acquire() is True
    assert tb.try_acquire() is False


def test_token_bucket_refills_over_time():
    # Use a synthetic clock so we don't sleep.
    clock = [0.0]
    tb = TokenBucket(rate_per_sec=2.0, capacity=2.0, time_fn=lambda: clock[0])
    assert tb.try_acquire() is True
    assert tb.try_acquire() is True
    assert tb.try_acquire() is False
    clock[0] += 1.0  # 1 second passes -> 2 tokens refilled
    assert tb.try_acquire() is True
    assert tb.try_acquire() is True


def test_token_bucket_rejects_invalid_rate():
    with pytest.raises(ValueError):
        TokenBucket(rate_per_sec=0)
    with pytest.raises(ValueError):
        TokenBucket(rate_per_sec=-1)
