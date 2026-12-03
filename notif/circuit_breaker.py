"""Per-provider circuit breaker.

Opens when the error ratio over a sliding window exceeds threshold with a
minimum sample count; half-opens after cooldown by letting one probe through.
"""
from __future__ import annotations

import time
from collections import deque


class CircuitBreaker:
    def __init__(self, error_threshold: float = 0.5, min_calls: int = 10,
                 window_s: float = 60.0, cooldown_s: float = 30.0):
        self.error_threshold = error_threshold
        self.min_calls = min_calls
        self.window_s = window_s
        self.cooldown_s = cooldown_s
        self._calls: deque[tuple[float, bool]] = deque()  # (ts, was_error)
        self._opened_at: float | None = None
        self._half_open_probe = False

    def _prune(self, now: float) -> None:
        while self._calls and now - self._calls[0][0] > self.window_s:
            self._calls.popleft()

    def allow_request(self) -> bool:
        now = time.monotonic()
        if self._opened_at is None:
            return True
        if now - self._opened_at < self.cooldown_s:
            return False
        # cooldown elapsed: allow a single probe
        if not self._half_open_probe:
            self._half_open_probe = True
            return True
        return False

    def record(self, error: bool) -> None:
        now = time.monotonic()
        self._prune(now)
        self._calls.append((now, error))
        self._half_open_probe = False
        if self._opened_at is not None:
            # probe result decides
            self._opened_at = None if not error else self._opened_at
            if not error:
                self._calls.clear()
            return
        if len(self._calls) >= self.min_calls:
            errors = sum(1 for _, e in self._calls if e)
            if errors / len(self._calls) >= self.error_threshold:
                self._opened_at = now

    @property
    def is_open(self) -> bool:
        return self._opened_at is not None and not self.allow_request()

    def state(self) -> str:
        if self._opened_at is None:
            return "CLOSED"
        return "OPEN" if time.monotonic() - self._opened_at < self.cooldown_s else "HALF_OPEN"
