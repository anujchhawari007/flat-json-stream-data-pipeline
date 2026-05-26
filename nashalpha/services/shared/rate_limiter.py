"""Token-bucket rate limiter — BRD §3.1 (10 req/s SEC ceiling) and §6.3
(robots.txt compliance). The shared distributed counter that gates a
multi-task Fargate fleet lives in DynamoDB ``nashalpha-rate-limits``;
this class is the in-process gate that every request must clear first.
"""

from __future__ import annotations

import threading
import time


class TokenBucket:
    """Classic token bucket. Thread-safe; `acquire` blocks until a token
    is available. Tests can inject `time_fn` to avoid sleeping."""

    def __init__(self, rate_per_sec: float, capacity: float | None = None, time_fn=time.monotonic) -> None:
        if rate_per_sec <= 0:
            raise ValueError("rate_per_sec must be positive")
        self.rate = rate_per_sec
        self.capacity = capacity if capacity is not None else rate_per_sec
        self._tokens = self.capacity
        self._lock = threading.Lock()
        self._last = time_fn()
        self._time_fn = time_fn

    def _refill(self) -> None:
        now = self._time_fn()
        delta = now - self._last
        if delta > 0:
            self._tokens = min(self.capacity, self._tokens + delta * self.rate)
            self._last = now

    def try_acquire(self, n: float = 1.0) -> bool:
        with self._lock:
            self._refill()
            if self._tokens >= n:
                self._tokens -= n
                return True
            return False

    def acquire(self, n: float = 1.0, max_wait_s: float | None = None) -> bool:
        start = self._time_fn()
        while True:
            if self.try_acquire(n):
                return True
            if max_wait_s is not None and (self._time_fn() - start) >= max_wait_s:
                return False
            # Sleep proportional to how many tokens we're short of.
            with self._lock:
                self._refill()
                shortfall = max(0.0, n - self._tokens)
            time.sleep(min(0.05, shortfall / self.rate))
