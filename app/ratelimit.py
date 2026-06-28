# app/ratelimit.py
import asyncio
import time as _time


class TokenBucket:
    def __init__(self, rate_per_sec: float, capacity: int, now=None):
        self._rate = rate_per_sec
        self._capacity = capacity
        self._tokens = float(capacity)
        self._now = now or _time.monotonic
        self._last = self._now()

    def _refill(self) -> None:
        t = self._now()
        self._tokens = min(self._capacity, self._tokens + (t - self._last) * self._rate)
        self._last = t

    def try_acquire(self) -> bool:
        self._refill()
        if self._tokens >= 1:
            self._tokens -= 1
            return True
        return False

    async def acquire(self) -> None:
        while not self.try_acquire():
            await asyncio.sleep(1.0 / self._rate)
