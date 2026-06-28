# app/messaging/backoff.py
import random as _random


def compute_visibility_seconds(attempt: int, base: int = 30, cap: int = 1800,
                               jitter_ratio: float = 0.2, rng=None) -> int:
    rng = rng or _random
    raw = min(base * (2 ** (attempt - 1)), cap)
    if jitter_ratio:
        delta = raw * jitter_ratio
        raw = raw + rng.uniform(-delta, delta)
    return max(0, int(raw))
