"""Shared Decimal-safe JSON, clock-offset, session teardown, and HTTP 429/418/5xx helpers."""

import asyncio
import json
import random
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

import aiohttp
from loguru import logger

from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.types import ExchangeId


class ExchangeQuarantinedError(aiohttp.ClientError):
    """Raised when an exchange REST endpoint is temporarily quarantined after HTTP 429 or 418."""

    def __init__(self, exchange: ExchangeId, status: int, remaining_ms: int) -> None:
        self.exchange = exchange
        self.status = status
        self.remaining_ms = remaining_ms
        super().__init__(
            f"Exchange {exchange.value} REST quarantined (HTTP {status}) for {remaining_ms}ms"
        )


def loads_decimal(raw: str | bytes) -> Any:
    """Decode JSON while parsing any unquoted float tokens directly into exact Decimal."""
    text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    return json.loads(text, parse_float=Decimal)


def parse_json_object(raw: str | bytes) -> dict[str, Any] | None:
    """Safely decode a JSON object mapping with exact Decimal float parsing, or return None."""
    try:
        payload = loads_decimal(raw)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError, InvalidOperation):
        return None
    return payload if isinstance(payload, dict) else None


def compute_ntp_clock_offset_ms(
    local_send_ms: int,
    rtt_ms: int,
    server_time_ms: int,
) -> int:
    """Compute NTP-style midpoint exchange clock offset: server_time - (local_send + rtt // 2)."""
    return server_time_ms - (local_send_ms + (rtt_ms // 2))


def parse_exchange_server_time_ms(
    exchange: ExchangeId | str,
    payload: Mapping[str, Any],
) -> int | None:
    """Extract server epoch timestamp (ms) from Binance `/api/v3/time` or Bybit `/v5/market/time`."""
    ex_key = ExchangeId.parse(exchange)
    if ex_key is ExchangeId.BINANCE:
        raw = payload.get("serverTime")
        if raw is not None and not isinstance(raw, bool):
            try:
                return int(str(raw))
            except (TypeError, ValueError):
                return None
        return None

    result = payload.get("result")
    if isinstance(result, Mapping):
        time_nano = result.get("timeNano")
        if time_nano is not None and not isinstance(time_nano, bool):
            try:
                return int(str(time_nano)) // 1_000_000
            except (TypeError, ValueError):
                pass

    top_time = payload.get("time")
    if top_time is not None and not isinstance(top_time, bool):
        try:
            return int(str(top_time))
        except (TypeError, ValueError):
            pass

    if isinstance(result, Mapping):
        time_sec = result.get("timeSecond")
        if time_sec is not None and not isinstance(time_sec, bool):
            try:
                return int(str(time_sec)) * 1000
            except (TypeError, ValueError):
                pass
    return None


async def close_owned_session(
    session: aiohttp.ClientSession | None,
    external_session: aiohttp.ClientSession | None,
) -> None:
    """Close `session` only when owned by the adapter (not externally injected)."""
    if session is not None and session is not external_session and not session.closed:
        await session.close()
        if sys.platform == "win32":
            await asyncio.sleep(0.25)


def parse_retry_after_ms(
    headers: Mapping[str, Any] | None,
    *,
    default_ms: int,
    max_ms: int = 300_000,
) -> int:
    """Extract `Retry-After` header duration in milliseconds, clamped to `[100, max_ms]`."""
    if headers is None:
        return default_ms
    raw: Any = None
    for key in ("Retry-After", "retry-after", "X-MBX-Retry-After"):
        if key in headers:
            raw = headers[key]
            break
    if raw is None:
        return default_ms
    try:
        seconds = Decimal(str(raw).strip())
    except (InvalidOperation, ValueError, TypeError):
        return default_ms
    if not seconds.is_finite() or seconds <= Decimal("0"):
        return default_ms
    parsed_ms = int(seconds * Decimal("1000"))
    return max(100, min(max_ms, parsed_ms))


def compute_jittered_backoff_ms(
    base_ms: int,
    attempt: int,
    *,
    max_ms: int,
    rng: random.Random | None = None,
) -> int:
    """Compute exponential backoff `base_ms * 2^attempt` with +/-25% jitter, capped at `max_ms`."""
    raw_ms = min(max_ms, max(50, base_ms * (1 << max(0, min(attempt, 16)))))
    rand_fn = rng.uniform if rng is not None else random.uniform
    jittered = int(raw_ms * rand_fn(0.75, 1.25))
    return max(50, min(max_ms, jittered))


@dataclass(slots=True)
class _QuarantineEntry:
    until_ms: int = 0
    last_status: int = 0
    rate_limit_strikes: int = 0
    server_error_strikes: int = 0


class ExchangeHttpBackoffGate:
    """Per-exchange HTTP 429 / 418 quarantine and 5xx exponential backoff coordinator."""

    def __init__(
        self,
        *,
        base_429_ms: int = 2_000,
        max_429_ms: int = 60_000,
        base_418_ms: int = 60_000,
        max_418_ms: int = 300_000,
        base_5xx_ms: int = 500,
        max_5xx_ms: int = 15_000,
        now_ms_fn: Callable[[], int] = clock_now_ms,
        seed: int | None = None,
    ) -> None:
        self._base_429_ms = base_429_ms
        self._max_429_ms = max_429_ms
        self._base_418_ms = base_418_ms
        self._max_418_ms = max_418_ms
        self._base_5xx_ms = base_5xx_ms
        self._max_5xx_ms = max_5xx_ms
        self._now_ms_fn = now_ms_fn
        self._rng = random.Random(seed)
        self._entries: dict[ExchangeId, _QuarantineEntry] = {}

    def remaining_quarantine_ms(self, exchange: ExchangeId, *, now_ms: int | None = None) -> int:
        """Return remaining quarantine milliseconds for `exchange`, or 0 when clear."""
        entry = self._entries.get(exchange)
        if entry is None or entry.until_ms <= 0:
            return 0
        current = now_ms if now_ms is not None else self._now_ms_fn()
        return max(0, entry.until_ms - current)

    def assert_not_quarantined(self, exchange: ExchangeId, *, now_ms: int | None = None) -> None:
        """Raise `ExchangeQuarantinedError` if `exchange` is under an active 429/418 cooldown."""
        remaining = self.remaining_quarantine_ms(exchange, now_ms=now_ms)
        if remaining > 0:
            entry = self._entries[exchange]
            raise ExchangeQuarantinedError(exchange, entry.last_status, remaining)

    def record_success(self, exchange: ExchangeId) -> None:
        """Clear strike counters and expired quarantines upon a 2xx response."""
        entry = self._entries.get(exchange)
        if entry is not None:
            entry.until_ms = 0
            entry.last_status = 200
            entry.rate_limit_strikes = 0
            entry.server_error_strikes = 0

    def record_http_error(
        self,
        exchange: ExchangeId,
        status: int,
        headers: Mapping[str, Any] | None = None,
        *,
        now_ms: int | None = None,
    ) -> int:
        """Record an HTTP error status and return recommended backoff delay in milliseconds."""
        current = now_ms if now_ms is not None else self._now_ms_fn()
        entry = self._entries.setdefault(exchange, _QuarantineEntry())
        entry.last_status = status

        if status == 418:
            attempt = entry.rate_limit_strikes
            entry.rate_limit_strikes += 1
            fallback = compute_jittered_backoff_ms(
                self._base_418_ms,
                attempt,
                max_ms=self._max_418_ms,
                rng=self._rng,
            )
            delay_ms = parse_retry_after_ms(
                headers,
                default_ms=fallback,
                max_ms=self._max_418_ms,
            )
            entry.until_ms = max(entry.until_ms, current + delay_ms)
            logger.error(
                "HTTP 418 IP auto-ban detected on {}! Quarantining REST calls for {}ms",
                exchange.value,
                delay_ms,
            )
            return delay_ms

        if status == 429:
            attempt = entry.rate_limit_strikes
            entry.rate_limit_strikes += 1
            fallback = compute_jittered_backoff_ms(
                self._base_429_ms,
                attempt,
                max_ms=self._max_429_ms,
                rng=self._rng,
            )
            delay_ms = parse_retry_after_ms(
                headers,
                default_ms=fallback,
                max_ms=self._max_429_ms,
            )
            entry.until_ms = max(entry.until_ms, current + delay_ms)
            logger.warning(
                "HTTP 429 rate limit on {}; backing off REST calls for {}ms (strike={})",
                exchange.value,
                delay_ms,
                entry.rate_limit_strikes,
            )
            return delay_ms

        if 500 <= status < 600:
            attempt = entry.server_error_strikes
            entry.server_error_strikes += 1
            delay_ms = compute_jittered_backoff_ms(
                self._base_5xx_ms,
                attempt,
                max_ms=self._max_5xx_ms,
                rng=self._rng,
            )
            logger.warning(
                "HTTP {} server error on {}; backoff={}ms (strike={})",
                status,
                exchange.value,
                delay_ms,
                entry.server_error_strikes,
            )
            return delay_ms

        return 0
