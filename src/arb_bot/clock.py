"""Centralized millisecond wall-clock and monotonic clock helpers."""

import time


def now_ms() -> int:
    """Return current Unix epoch wall-clock time in integer milliseconds."""
    return time.time_ns() // 1_000_000


def monotonic_ms() -> int:
    """Return monotonic clock elapsed time in integer milliseconds."""
    return time.monotonic_ns() // 1_000_000
