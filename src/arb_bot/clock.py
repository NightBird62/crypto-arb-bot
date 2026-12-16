"""Millisecond wall-clock and monotonic clock helpers."""

import time


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000
