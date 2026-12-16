"""Active asynchronous REST RTT & NTP clock-offset prober over HTTP Keep-Alive."""

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from types import MappingProxyType

import aiohttp
from loguru import logger

from arb_bot.adapters.exchanges._http_common import (
    ExchangeHttpBackoffGate,
    ExchangeQuarantinedError,
    close_owned_session,
    compute_jittered_backoff_ms,
    compute_ntp_clock_offset_ms,
    parse_exchange_server_time_ms,
    parse_json_object,
)
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.models import ExchangeTelemetry
from arb_bot.core.types import ONE, TWO, ExchangeId, median_int

BINANCE_TIME_URL = "https://api.binance.com/api/v3/time"
BYBIT_TIME_URL = "https://api.bybit.com/v5/market/time"

DEFAULT_PROBE_ENDPOINTS: Mapping[ExchangeId, str] = MappingProxyType(
    {
        ExchangeId.BINANCE: BINANCE_TIME_URL,
        ExchangeId.BYBIT: BYBIT_TIME_URL,
    }
)

_NS_PER_MS = Decimal("1000000")
_PROBE_ERRORS = (
    aiohttp.ClientError,
    ExchangeQuarantinedError,
    OSError,
    TimeoutError,
    ValueError,
    KeyError,
    TypeError,
)


@dataclass(frozen=True, slots=True)
class RestProbeStats:
    exchange: ExchangeId
    median_rtt_ms: Decimal | None
    p95_rtt_ms: Decimal | None
    last_rtt_ms: Decimal | None
    samples_ms: tuple[Decimal, ...]
    sample_count: int
    last_probe_ts_ms: int | None
    error_count: int
    consecutive_errors: int
    is_stale: bool
    warmed_up: bool
    clock_offset_ms: int | None = None


@dataclass(slots=True)
class _ExchangeProbeState:
    samples: deque[Decimal]
    clock_offsets: deque[int]
    last_probe_ts_ms: int | None = None
    error_count: int = 0
    consecutive_errors: int = 0
    warmed_up: bool = False


def _decimal_median(values: Sequence[Decimal]) -> Decimal:
    ordered = sorted(values)
    n = len(ordered)
    mid = n // 2
    return ordered[mid] if n % 2 == 1 else (ordered[mid - 1] + ordered[mid]) / TWO


def _decimal_p95(values: Sequence[Decimal]) -> Decimal:
    ordered = sorted(values)
    n = len(ordered)
    return ordered[min(n - 1, max(0, ((95 * n + 99) // 100) - 1))]


def _quantize_rtt_ms(value: Decimal) -> int:
    return max(0, int(value.quantize(ONE, rounding=ROUND_HALF_UP)))


class RestLatencyProber:
    """Continuous async REST RTT and NTP clock-offset prober over HTTP Keep-Alive."""

    def __init__(
        self,
        exchanges: Sequence[ExchangeId | str] = (ExchangeId.BINANCE, ExchangeId.BYBIT),
        *,
        probe_interval_ms: int = 2000,
        window_size: int = 15,
        timeout_ms: int = 1500,
        stale_threshold_ms: int = 20_000,
        clock_offset_window_size: int = 9,
        keepalive_timeout_sec: float = 30.0,
        connector_limit: int = 4,
        endpoints: Mapping[ExchangeId | str, str] | None = None,
        session: aiohttp.ClientSession | None = None,
        backoff_gate: ExchangeHttpBackoffGate | None = None,
        perf_counter_ns_fn: Callable[[], int] = time.perf_counter_ns,
        now_ms_fn: Callable[[], int] = clock_now_ms,
    ) -> None:
        parsed_exchanges = list(dict.fromkeys(ExchangeId.parse(ex) for ex in exchanges))
        if not parsed_exchanges:
            raise ValueError("RestLatencyProber requires at least one exchange.")
        if isinstance(probe_interval_ms, bool) or probe_interval_ms <= 0:
            raise ValueError("probe_interval_ms must be a strictly positive integer.")
        if window_size < 1:
            raise ValueError("window_size must be at least 1.")
        if timeout_ms <= 0:
            raise ValueError("timeout_ms must be strictly positive.")
        if stale_threshold_ms <= 0:
            raise ValueError("stale_threshold_ms must be strictly positive.")
        if clock_offset_window_size < 1:
            raise ValueError("clock_offset_window_size must be at least 1.")
        if keepalive_timeout_sec <= 0:
            raise ValueError("keepalive_timeout_sec must be strictly positive.")
        if connector_limit < 1:
            raise ValueError("connector_limit must be at least 1.")

        resolved_endpoints: dict[ExchangeId, str] = dict(DEFAULT_PROBE_ENDPOINTS)
        if endpoints:
            for ex_key_raw, url in endpoints.items():
                resolved_endpoints[ExchangeId.parse(ex_key_raw)] = str(url)
        for ex_id in parsed_exchanges:
            url = resolved_endpoints.get(ex_id, "")
            if not isinstance(url, str) or not url.strip():
                raise ValueError(f"No REST probe endpoint configured for exchange '{ex_id}'.")

        self._exchanges: tuple[ExchangeId, ...] = tuple(parsed_exchanges)
        self._endpoints = resolved_endpoints
        self._probe_interval_ms = int(probe_interval_ms)
        self._probe_interval_sec = self._probe_interval_ms / 1000.0
        self._window_size = window_size
        self._timeout_ms = timeout_ms
        self._stale_threshold_ms = stale_threshold_ms
        self._clock_offset_window_size = clock_offset_window_size
        self._keepalive_timeout_sec = keepalive_timeout_sec
        self._connector_limit = connector_limit

        self._external_session = session
        self._session: aiohttp.ClientSession | None = session
        self._perf_counter_ns = perf_counter_ns_fn
        self._now_ms_fn = now_ms_fn
        self._backoff_gate = backoff_gate or ExchangeHttpBackoffGate(now_ms_fn=now_ms_fn)
        self._next_probe_after_ms: dict[ExchangeId, tuple[int, int]] = {}
        self._states: dict[ExchangeId, _ExchangeProbeState] = {
            ex_id: _ExchangeProbeState(
                samples=deque(maxlen=window_size),
                clock_offsets=deque(maxlen=clock_offset_window_size),
            )
            for ex_id in self._exchanges
        }

    @property
    def exchanges(self) -> tuple[ExchangeId, ...]:
        return self._exchanges

    @property
    def backoff_gate(self) -> ExchangeHttpBackoffGate:
        return self._backoff_gate

    async def __aenter__(self) -> "RestLatencyProber":
        await self._get_session()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(
                keepalive_timeout=self._keepalive_timeout_sec,
                limit=self._connector_limit,
            )
            timeout = aiohttp.ClientTimeout(total=self._timeout_ms / 1000.0)
            self._session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self._session

    async def close(self) -> None:
        await close_owned_session(self._session, self._external_session)
        if self._session is not self._external_session:
            self._session = None

    def _is_state_stale(self, state: _ExchangeProbeState, now_ms: int) -> bool:
        return (
            state.last_probe_ts_ms is not None
            and (now_ms - state.last_probe_ts_ms) > self._stale_threshold_ms
        )

    async def _execute_http_probe(self, exchange: ExchangeId) -> tuple[Decimal, int, bytes]:
        self._backoff_gate.assert_not_quarantined(exchange)
        now_ms = self._now_ms_fn()
        next_allowed = self._next_probe_after_ms.get(exchange)
        if next_allowed is not None and now_ms < next_allowed[0]:
            raise ExchangeQuarantinedError(exchange, next_allowed[1], next_allowed[0] - now_ms)
        session = await self._get_session()
        url = self._endpoints[exchange]
        local_send_ms = now_ms
        start_ns = self._perf_counter_ns()
        try:
            async with session.get(url) as resp:
                status = int(resp.status)
                if status >= 400:
                    resp.raise_for_status()
                    raise ValueError(f"HTTP {status} probe error from {url}")
                body = await resp.read()
        except aiohttp.ClientResponseError as exc:
            delay_ms = self._backoff_gate.record_http_error(exchange, exc.status, exc.headers)
            if delay_ms > 0 and 500 <= exc.status < 600:
                self._next_probe_after_ms[exchange] = (self._now_ms_fn() + delay_ms, exc.status)
            raise
        end_ns = self._perf_counter_ns()
        self._backoff_gate.record_success(exchange)
        self._next_probe_after_ms.pop(exchange, None)
        return Decimal(max(0, end_ns - start_ns)) / _NS_PER_MS, local_send_ms, body

    async def warmup_exchange(self, exchange: ExchangeId | str) -> bool:
        """Perform 1 initial warmup request (discarded from RTT metrics) to open TLS/TCP pool."""
        ex_key = ExchangeId.parse(exchange)
        state = self._states.get(ex_key)
        if state is None:
            raise ValueError(f"Exchange '{ex_key}' is not configured in RestLatencyProber.")
        try:
            rtt_ms, _, _ = await self._execute_http_probe(ex_key)
        except asyncio.CancelledError:
            raise
        except _PROBE_ERRORS as exc:
            state.error_count += 1
            state.consecutive_errors += 1
            logger.warning(
                "REST probe warmup failed for {} (errors={}, consecutive={}): {}",
                ex_key.value,
                state.error_count,
                state.consecutive_errors,
                exc,
            )
            return False

        state.warmed_up = True
        state.consecutive_errors = 0
        logger.debug("REST probe TLS warmup completed for {} (discarded_rtt_ms={:.3f})", ex_key.value, rtt_ms)
        return True

    async def warmup(self) -> dict[ExchangeId, bool]:
        results = await asyncio.gather(*(self.warmup_exchange(ex_id) for ex_id in self._exchanges))
        return dict(zip(self._exchanges, results, strict=True))

    async def probe_exchange(self, exchange: ExchangeId | str) -> Decimal | None:
        ex_key = ExchangeId.parse(exchange)
        state = self._states.get(ex_key)
        if state is None:
            raise ValueError(f"Exchange '{ex_key}' is not configured in RestLatencyProber.")

        if not state.warmed_up:
            await self.warmup_exchange(ex_key)
            return None

        try:
            rtt_ms, local_send_ms, body = await self._execute_http_probe(ex_key)
        except asyncio.CancelledError:
            raise
        except _PROBE_ERRORS as exc:
            state.error_count += 1
            state.consecutive_errors += 1
            logger.warning(
                "REST RTT probe failed for {} (errors={}, consecutive={}): {}",
                ex_key.value,
                state.error_count,
                state.consecutive_errors,
                exc,
            )
            return None

        now_ms = self._now_ms_fn()
        if self._is_state_stale(state, now_ms):
            state.samples.clear()
            state.clock_offsets.clear()

        state.samples.append(rtt_ms)
        state.last_probe_ts_ms = now_ms
        state.consecutive_errors = 0

        if body:
            payload = parse_json_object(body)
            if payload is not None:
                server_time_ms = parse_exchange_server_time_ms(ex_key, payload)
                if server_time_ms is not None:
                    state.clock_offsets.append(
                        compute_ntp_clock_offset_ms(
                            local_send_ms, _quantize_rtt_ms(rtt_ms), server_time_ms
                        )
                    )
        return rtt_ms

    async def probe_once(self) -> dict[ExchangeId, Decimal | None]:
        results = await asyncio.gather(*(self.probe_exchange(ex_id) for ex_id in self._exchanges))
        return dict(zip(self._exchanges, results, strict=True))

    def get_stats(self, exchange: ExchangeId | str, *, now_ms: int | None = None) -> RestProbeStats:
        ex_key = ExchangeId.parse(exchange)
        state = self._states.get(ex_key)
        if state is None:
            return RestProbeStats(
                exchange=ex_key,
                median_rtt_ms=None,
                p95_rtt_ms=None,
                last_rtt_ms=None,
                samples_ms=(),
                sample_count=0,
                last_probe_ts_ms=None,
                error_count=0,
                consecutive_errors=0,
                is_stale=False,
                warmed_up=False,
                clock_offset_ms=None,
            )

        current_ms = now_ms if now_ms is not None else self._now_ms_fn()
        is_stale = self._is_state_stale(state, current_ms)
        if is_stale or not state.samples:
            return RestProbeStats(
                exchange=ex_key,
                median_rtt_ms=None,
                p95_rtt_ms=None,
                last_rtt_ms=None,
                samples_ms=(),
                sample_count=0,
                last_probe_ts_ms=state.last_probe_ts_ms,
                error_count=state.error_count,
                consecutive_errors=state.consecutive_errors,
                is_stale=is_stale,
                warmed_up=state.warmed_up,
                clock_offset_ms=None,
            )

        samples_tuple = tuple(state.samples)
        return RestProbeStats(
            exchange=ex_key,
            median_rtt_ms=_decimal_median(samples_tuple),
            p95_rtt_ms=_decimal_p95(samples_tuple),
            last_rtt_ms=samples_tuple[-1],
            samples_ms=samples_tuple,
            sample_count=len(samples_tuple),
            last_probe_ts_ms=state.last_probe_ts_ms,
            error_count=state.error_count,
            consecutive_errors=state.consecutive_errors,
            is_stale=False,
            warmed_up=state.warmed_up,
            clock_offset_ms=median_int(list(state.clock_offsets)) if state.clock_offsets else None,
        )

    def get_all_stats(self, *, now_ms: int | None = None) -> dict[ExchangeId, RestProbeStats]:
        current_ms = now_ms if now_ms is not None else self._now_ms_fn()
        return {ex_id: self.get_stats(ex_id, now_ms=current_ms) for ex_id in self._exchanges}

    def get_telemetry(
        self,
        exchange: ExchangeId | str,
        *,
        now_ms: int | None = None,
    ) -> ExchangeTelemetry | None:
        stats = self.get_stats(exchange, now_ms=now_ms)
        if stats.is_stale or stats.median_rtt_ms is None or stats.last_probe_ts_ms is None:
            return None
        return ExchangeTelemetry(
            exchange=stats.exchange,
            rest_rtt_ms=_quantize_rtt_ms(stats.median_rtt_ms),
            rest_rtt_samples=tuple(_quantize_rtt_ms(s) for s in stats.samples_ms),
            clock_offset_ms=stats.clock_offset_ms,
            rest_updated_at_ms=stats.last_probe_ts_ms,
        )

    def _compute_cycle_sleep_sec(self) -> float:
        min_errors = min((st.consecutive_errors for st in self._states.values()), default=0)
        if min_errors <= 0:
            return self._probe_interval_sec
        return (
            compute_jittered_backoff_ms(
                self._probe_interval_ms,
                min_errors - 1,
                max_ms=max(self._probe_interval_ms, 30_000),
            )
            / 1000.0
        )

    async def run(
        self,
        stop_event: asyncio.Event,
        *,
        on_cycle: Callable[[dict[ExchangeId, RestProbeStats]], Awaitable[None]] | None = None,
    ) -> None:
        logger.info(
            "Starting RestLatencyProber | exchanges={} | interval_ms={} | window_size={} | timeout_ms={}",
            [ex.value for ex in self._exchanges],
            self._probe_interval_ms,
            self._window_size,
            self._timeout_ms,
        )
        try:
            await self.warmup()
            while not stop_event.is_set():
                await self.probe_once()
                if on_cycle is not None:
                    await on_cycle(self.get_all_stats())
                try:
                    await asyncio.wait_for(
                        stop_event.wait(),
                        timeout=self._compute_cycle_sleep_sec(),
                    )
                except TimeoutError:
                    continue
        except asyncio.CancelledError:
            logger.info("RestLatencyProber cancelled")
            raise
        finally:
            await self.close()
