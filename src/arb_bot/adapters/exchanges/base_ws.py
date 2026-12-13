"""Shared async WebSocket transport base class for ExchangeFeed adapters."""

import asyncio
import random
from abc import abstractmethod
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from typing import Any

import websockets
from loguru import logger
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import WebSocketException

from arb_bot.adapters.exchanges._http_common import parse_json_object
from arb_bot.clock import monotonic_ms
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.errors import ModelValidationError
from arb_bot.core.interfaces import ExchangeFeed
from arb_bot.core.models import ExchangeTelemetry, OrderBookLevel, OrderBookSnapshot, Quote
from arb_bot.core.types import ZERO, ExchangeId


@dataclass(frozen=True, slots=True)
class ParsedWsMessage:
    """Typed outcome of parsing a single inbound exchange WebSocket message."""

    quote: Quote | None = None
    has_server_ts: bool = False
    reconnect_reason: str | None = None


class BaseWebSocketFeed(ExchangeFeed):
    """Shared WebSocket reconnect, keepalive, RTT circuit-breaker, and quote refresh engine."""

    def __init__(
        self,
        *,
        exchange: ExchangeId,
        pairs: Sequence[str],
        initial_backoff_s: int = 1,
        max_backoff_s: int = 60,
        quote_refresh_interval_ms: int = 0,
        max_ws_rtt_ms: int = 1500,
        liveness_timeout_ms: int = 5000,
        clock_offset_provider: Callable[[ExchangeId], int | None] | None = None,
    ) -> None:
        if not pairs:
            raise ValueError(f"{type(self).__name__} requires at least one trading pair.")
        if quote_refresh_interval_ms < 0:
            raise ValueError("quote_refresh_interval_ms must be non-negative.")
        if max_ws_rtt_ms <= 0:
            raise ValueError("max_ws_rtt_ms must be positive.")

        self._exchange = exchange
        self._pairs = list(pairs)
        self._initial_backoff_s = initial_backoff_s
        self._max_backoff_s = max_backoff_s
        self._quote_refresh_interval_ms = quote_refresh_interval_ms
        self._max_ws_rtt_ms = max_ws_rtt_ms
        self._liveness_timeout_ms = liveness_timeout_ms
        self._clock_offset_provider = clock_offset_provider

        self._symbol_map: dict[str, str] = {
            pair.replace("/", "").upper(): pair for pair in pairs
        }

        self._ws: ClientConnection | None = None
        self._ping_task: asyncio.Task[None] | None = None
        self._running = False
        self._pong_event = asyncio.Event()

        self._last_quotes: dict[str, Quote] = {}
        self._last_orderbooks: dict[str, OrderBookSnapshot] = {}
        self._last_emitted_ms: dict[str, int] = {}
        self._seen_symbols: set[str] = set()
        self._last_rx_monotonic_ms: int = 0
        self._last_ping_sent_mono_ms: int | None = None
        self._last_rtt_ms: int | None = None
        self._last_feed_delay_ms: int | None = None
        self._latency_updated_ms: int = 0
        self._healthy: bool = False
        self._unhealthy_reason: str | None = None

    @property
    def is_healthy(self) -> bool:
        """Return True when the exchange WebSocket stream is actively responsive."""
        return self._healthy

    def get_latest_orderbook(self, symbol: str) -> OrderBookSnapshot | None:
        """Return latest cached L2 OrderBookSnapshot for `symbol`, if available."""
        return self._last_orderbooks.get(symbol)

    def map_symbol(self, exchange_symbol: str) -> str:
        """Map exchange symbol (e.g. SOLUSDT) to normalized pair (e.g. SOL/USDT)."""
        normalized = exchange_symbol.upper()
        if normalized in self._symbol_map:
            return self._symbol_map[normalized]
        if normalized.endswith("USDT") and len(normalized) > 4:
            return f"{normalized[:-4]}/USDT"
        return normalized

    def _invalidate_cached_books(self) -> None:
        """Immediately purge cached quotes, L2 orderbooks, and subclass sequence state."""
        self._last_quotes.clear()
        self._last_orderbooks.clear()
        self._last_emitted_ms.clear()
        self._reset_exchange_state()

    def _mark_unhealthy(self, reason: str) -> None:
        self._healthy = False
        self._unhealthy_reason = reason
        self._latency_updated_ms = clock_now_ms()

    def _mark_healthy(self) -> None:
        self._healthy = True
        self._unhealthy_reason = None

    def _get_clock_offset_ms(self) -> int:
        if self._clock_offset_provider is None:
            return 0
        offset = self._clock_offset_provider(self._exchange)
        return offset if offset is not None else 0

    def set_clock_offset_provider(
        self,
        provider: Callable[[ExchangeId], int | None] | None,
    ) -> None:
        """Attach or replace the exchange clock-offset callback."""
        self._clock_offset_provider = provider

    def get_latency_metrics(self) -> ExchangeTelemetry | None:
        """Return latest measured WebSocket RTT, feed latency, and health telemetry."""
        if (
            self._last_rtt_ms is None
            and self._last_feed_delay_ms is None
            and self._unhealthy_reason is None
            and not self._healthy
        ):
            return None
        updated_ms = self._latency_updated_ms or clock_now_ms()
        return ExchangeTelemetry(
            exchange=self._exchange,
            network_rtt_ms=self._last_rtt_ms,
            feed_delay_ms=self._last_feed_delay_ms,
            healthy=self._healthy,
            unhealthy_reason=self._unhealthy_reason,
            updated_at_ms=updated_ms,
        )

    @staticmethod
    def _parse_json_object(raw_message: str | bytes) -> dict[str, Any] | None:
        return parse_json_object(raw_message)

    @staticmethod
    def _parse_server_timestamp_ms(raw_ts: object) -> tuple[int, bool]:
        if raw_ts is not None and not isinstance(raw_ts, bool):
            try:
                return int(str(raw_ts)), True
            except (TypeError, ValueError):
                pass
        return clock_now_ms(), False

    @staticmethod
    def _parse_sequence_id(raw_seq: object) -> tuple[int | None, bool]:
        """Parse an optional integer sequence ID; return `(parsed_int_or_none, is_malformed)`."""
        if raw_seq is None:
            return None, False
        if isinstance(raw_seq, bool):
            return None, True
        try:
            parsed = int(str(raw_seq).strip())
        except (TypeError, ValueError):
            return None, True
        if parsed < 0:
            return None, True
        return parsed, False

    @staticmethod
    def _parse_decimal_pair(raw_price: object, raw_volume: object) -> tuple[Decimal, Decimal] | None:
        """Parse `(price, volume)` into finite non-negative Decimals without touching float."""
        if raw_price is None or raw_volume is None:
            return None
        if isinstance(raw_price, (bool, float)) or isinstance(raw_volume, (bool, float)):
            return None
        p_str = str(raw_price).strip()
        v_str = str(raw_volume).strip()
        if not p_str or not v_str:
            return None
        try:
            price = raw_price if isinstance(raw_price, Decimal) else Decimal(p_str)
            volume = raw_volume if isinstance(raw_volume, Decimal) else Decimal(v_str)
        except (TypeError, ValueError, InvalidOperation):
            return None
        if not price.is_finite() or not volume.is_finite():
            return None
        if price <= ZERO or volume < ZERO:
            return None
        return price, volume

    @classmethod
    def _parse_decimal_levels(
        cls,
        raw_levels: object,
        *,
        descending: bool,
    ) -> tuple[OrderBookLevel, ...]:
        if not isinstance(raw_levels, (list, tuple)):
            return ()
        agg: dict[Decimal, Decimal] = {}
        for level in raw_levels:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                continue
            parsed = cls._parse_decimal_pair(level[0], level[1])
            if parsed is None:
                continue
            price, volume = parsed
            if volume > ZERO:
                agg[price] = agg.get(price, ZERO) + volume
        return tuple(sorted(agg.items(), key=lambda lvl: lvl[0], reverse=descending))

    def _record_pong_rtt(self) -> str | None:
        """Record pong RTT, trip circuit breaker if over limit, and wake ping waiter."""
        self._pong_event.set()
        ping_sent_ms = self._last_ping_sent_mono_ms
        self._last_ping_sent_mono_ms = None
        if ping_sent_ms is None:
            return None
        rtt = max(0, monotonic_ms() - ping_sent_ms)
        self._last_rtt_ms = rtt
        self._latency_updated_ms = clock_now_ms()
        if rtt > self._max_ws_rtt_ms:
            reason = f"ws_rtt_exceeded({rtt}ms>{self._max_ws_rtt_ms}ms)"
            self._mark_unhealthy(reason)
            logger.warning(
                "{} WebSocket RTT circuit breaker tripped ({}); scheduling reconnect",
                self._exchange.value.capitalize(),
                reason,
            )
            return reason
        self._mark_healthy()
        logger.debug("Measured {} WebSocket RTT: {}ms", self._exchange.value.capitalize(), rtt)
        return None

    async def _close_ws_quietly(self, ws: ClientConnection, *, timeout: float | None = None) -> None:
        try:
            if timeout is not None:
                await asyncio.wait_for(ws.close(), timeout=timeout)
            else:
                await ws.close()
        except (WebSocketException, OSError, TimeoutError):
            pass

    async def _run_app_ping_loop(
        self,
        ws: ClientConnection,
        *,
        ping_payload: str,
        interval_s: int,
        timeout_s: int,
    ) -> None:
        """Send periodic JSON ping frames and await `self._pong_event` without busy-polling."""
        ex_label = self._exchange.value.capitalize()
        delay_s = min(1, interval_s)
        while self._running:
            await asyncio.sleep(delay_s)
            delay_s = interval_s
            if not self._running:
                break

            self._pong_event.clear()
            self._last_ping_sent_mono_ms = monotonic_ms()
            try:
                await asyncio.wait_for(ws.send(ping_payload), timeout=timeout_s)
            except asyncio.CancelledError:
                raise
            except (WebSocketException, OSError, TimeoutError, RuntimeError) as exc:
                reason = f"ws_ping_send_error({type(exc).__name__})"
                self._mark_unhealthy(reason)
                logger.warning("{} WebSocket ping send failed ({}); forcing reconnect", ex_label, exc)
                await self._close_ws_quietly(ws, timeout=5)
                return

            logger.debug("Sent {} WebSocket ping", ex_label)
            try:
                await asyncio.wait_for(self._pong_event.wait(), timeout=timeout_s)
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                reason = f"ws_pong_timeout(>{timeout_s}s)"
                self._mark_unhealthy(reason)
                logger.warning("{} WebSocket pong timed out ({}); forcing reconnect", ex_label, reason)
                await self._close_ws_quietly(ws)
                return

    async def _run_ws_ping_probe_loop(
        self,
        ws: ClientConnection,
        *,
        interval_s: int,
        timeout_s: int,
    ) -> None:
        """Measure protocol-level WebSocket ping/pong RTT and trip circuit breaker on timeout/lag."""
        if not hasattr(ws, "ping") or not callable(ws.ping):
            return
        ex_label = self._exchange.value.capitalize()
        delay_s = 1
        while self._running:
            await asyncio.sleep(delay_s)
            delay_s = interval_s
            if not self._running:
                break
            try:
                self._last_ping_sent_mono_ms = monotonic_ms()
                pong_waiter = await ws.ping()
                if pong_waiter is None:
                    continue
                await asyncio.wait_for(pong_waiter, timeout=timeout_s)
                if self._record_pong_rtt() is not None:
                    await self._close_ws_quietly(ws, timeout=5)
                    return
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                reason = f"ws_ping_timeout(>{timeout_s}s)"
                self._mark_unhealthy(reason)
                logger.warning("{} WebSocket ping timed out ({}); forcing reconnect", ex_label, reason)
                await self._close_ws_quietly(ws)
                return
            except (WebSocketException, OSError, RuntimeError) as exc:
                self._mark_unhealthy(f"ws_probe_error({type(exc).__name__})")
                logger.warning("{} WebSocket RTT probe failed ({}); forcing reconnect", ex_label, exc)
                await self._close_ws_quietly(ws)
                return

    def _compute_backoff_delay(self, backoff_s: int) -> float:
        jittered = backoff_s * random.uniform(0.75, 1.25)
        return min(float(self._max_backoff_s), max(0.1, jittered))

    def _build_refresh_quotes(self, now_mono_ms: int) -> list[Quote]:
        """Re-emit standing BBO quotes only when explicitly configured and feed is healthy."""
        if self._quote_refresh_interval_ms <= 0 or not self._healthy:
            return []
        if (now_mono_ms - self._last_rx_monotonic_ms) > self._liveness_timeout_ms:
            return []

        refreshed: list[Quote] = []
        refresh_ts_ms = clock_now_ms() + self._get_clock_offset_ms()
        for symbol, last_quote in self._last_quotes.items():
            last_emitted = self._last_emitted_ms.get(symbol, 0)
            if now_mono_ms - last_emitted < self._quote_refresh_interval_ms:
                continue
            self._last_emitted_ms[symbol] = now_mono_ms
            if symbol in self._last_orderbooks:
                self._last_orderbooks[symbol] = replace(
                    self._last_orderbooks[symbol],
                    timestamp_ms=refresh_ts_ms,
                )
            refreshed.append(replace(last_quote, timestamp_ms=refresh_ts_ms))
        return refreshed

    @abstractmethod
    def _build_connect_url(self) -> str:
        """Return WebSocket URL to connect to."""

    def _reset_exchange_state(self) -> None:
        """Reset subclass-specific caches before opening a new WebSocket connection."""
        return None

    async def _on_connected(self, ws: ClientConnection) -> None:
        """Send initial subscription frames after opening the WebSocket connection."""
        return None

    def _create_keepalive_task(self, ws: ClientConnection) -> asyncio.Task[None] | None:
        """Start background keepalive / RTT probe task for `ws`."""
        return None

    @abstractmethod
    def _parse_frame(self, raw_message: str | bytes) -> ParsedWsMessage:
        """Parse an exchange payload into a `ParsedWsMessage` without mutable side-flags."""

    def parse_message(self, raw_message: str | bytes) -> Quote | None:
        """Parse a raw exchange JSON payload into a validated Quote, if present."""
        return self._parse_frame(raw_message).quote

    async def connect(self) -> None:
        """Establish WebSocket connection, reset caches, subscribe, and start keepalive."""
        if self._ws is not None:
            return

        self._invalidate_cached_books()
        self._seen_symbols.clear()
        self._pong_event.clear()
        self._last_ping_sent_mono_ms = None

        url = self._build_connect_url()
        self._ws = await websockets.connect(
            url,
            ping_interval=None,
            ping_timeout=None,
            open_timeout=10,
            close_timeout=5,
            max_size=1_048_576,
            max_queue=64,
        )
        self._last_rx_monotonic_ms = monotonic_ms()
        self._mark_healthy()
        self._latency_updated_ms = clock_now_ms()
        logger.info("Connected to {} WebSocket: {}", self._exchange.value.capitalize(), url)

        await self._on_connected(self._ws)
        self._ping_task = self._create_keepalive_task(self._ws)

    async def _cleanup_connection(self, *, invalidate_books: bool = True) -> None:
        """Cancel keepalive task, close active WebSocket, and purge stale orderbook caches."""
        ex_label = self._exchange.value.capitalize()
        if invalidate_books:
            self._invalidate_cached_books()

        if self._ping_task is not None:
            self._ping_task.cancel()
            try:
                await self._ping_task
            except asyncio.CancelledError:
                pass
            except (WebSocketException, OSError, TimeoutError, RuntimeError) as exc:
                logger.debug("{} keepalive task ended with error: {}", ex_label, exc)
            finally:
                self._ping_task = None

        if self._ws is not None:
            try:
                await self._ws.close()
            except (WebSocketException, OSError, TimeoutError) as exc:
                logger.warning("Error closing {} WebSocket: {}", ex_label, exc)
            finally:
                self._ws = None

    async def disconnect(self) -> None:
        """Gracefully stop stream, invalidate cached books, and close WebSocket connection."""
        self._running = False
        had_ws = self._ws is not None
        self._mark_unhealthy("stopped")
        await self._cleanup_connection(invalidate_books=True)
        if had_ws:
            logger.info("Disconnected from {} WebSocket", self._exchange.value.capitalize())

    def _assert_keepalive_healthy(self) -> None:
        ex_label = self._exchange.value.capitalize()
        if self._ping_task is None or not self._ping_task.done():
            return
        if self._ping_task.cancelled():
            raise OSError(f"{ex_label} keepalive task cancelled unexpectedly")
        exc = self._ping_task.exception()
        if exc is not None:
            raise OSError(f"{ex_label} keepalive task failed: {exc}") from exc
        if not self._healthy:
            raise TimeoutError(
                f"{ex_label} WebSocket unhealthy ({self._unhealthy_reason}); reconnecting"
            )
        raise OSError(
            f"{ex_label} keepalive task exited ({self._unhealthy_reason or 'closed'})"
        )

    def _process_parsed_frame(
        self,
        parsed: ParsedWsMessage,
        *,
        now_mono_ms: int,
    ) -> Quote | None:
        ex_label = self._exchange.value.capitalize()
        if parsed.reconnect_reason is not None:
            self._invalidate_cached_books()
            raise TimeoutError(
                f"{ex_label} WebSocket circuit breaker ({parsed.reconnect_reason}); reconnecting"
            )
        quote = parsed.quote
        if quote is None:
            return None

        local_ts_ms = clock_now_ms()
        clock_offset_ms = self._get_clock_offset_ms()
        if parsed.has_server_ts:
            feed_delay = local_ts_ms - (quote.timestamp_ms - clock_offset_ms)
            if 0 <= feed_delay <= 60_000:
                self._last_feed_delay_ms = feed_delay
                self._latency_updated_ms = local_ts_ms
                if feed_delay > self._max_ws_rtt_ms:
                    reason = f"feed_delay_exceeded({feed_delay}ms>{self._max_ws_rtt_ms}ms)"
                    self._mark_unhealthy(reason)
                    self._invalidate_cached_books()
                    raise TimeoutError(
                        f"{ex_label} feed lag {feed_delay}ms exceeded max {self._max_ws_rtt_ms}ms"
                    )
            emitted_ts_ms = quote.timestamp_ms
        else:
            emitted_ts_ms = local_ts_ms + clock_offset_ms

        if not self._healthy:
            return None

        live_quote = (
            quote
            if quote.timestamp_ms == emitted_ts_ms
            else replace(quote, timestamp_ms=emitted_ts_ms)
        )
        if (
            live_quote.symbol in self._last_orderbooks
            and self._last_orderbooks[live_quote.symbol].timestamp_ms != emitted_ts_ms
        ):
            self._last_orderbooks[live_quote.symbol] = replace(
                self._last_orderbooks[live_quote.symbol],
                timestamp_ms=emitted_ts_ms,
            )
        self._last_quotes[live_quote.symbol] = live_quote
        self._last_emitted_ms[live_quote.symbol] = now_mono_ms
        if live_quote.symbol not in self._seen_symbols:
            self._seen_symbols.add(live_quote.symbol)
            logger.info(
                "{} quote stream active | symbol={} | bid={} | ask={}",
                ex_label,
                live_quote.symbol,
                live_quote.bid_price,
                live_quote.ask_price,
            )
        return live_quote

    async def _poll_single_connection(
        self,
        ws: ClientConnection,
        poll_timeout_s: float,
    ) -> AsyncIterator[Quote]:
        ex_label = self._exchange.value.capitalize()
        last_refresh_check_ms = monotonic_ms()

        while self._running:
            self._assert_keepalive_healthy()
            try:
                raw_message = await asyncio.wait_for(ws.recv(), timeout=poll_timeout_s)
            except TimeoutError:
                now_mono_ms = monotonic_ms()
                silence_ms = now_mono_ms - self._last_rx_monotonic_ms
                if silence_ms > self._liveness_timeout_ms:
                    self._mark_unhealthy(f"ws_silent({silence_ms}ms)")
                    self._invalidate_cached_books()
                    raise TimeoutError(
                        f"{ex_label} WebSocket silent for {silence_ms}ms; reconnecting"
                    ) from None
                last_refresh_check_ms = now_mono_ms
                for refresh_quote in self._build_refresh_quotes(now_mono_ms):
                    yield refresh_quote
                continue

            now_mono_ms = monotonic_ms()
            self._last_rx_monotonic_ms = now_mono_ms
            try:
                parsed = self._parse_frame(raw_message)
            except (ValueError, KeyError, TypeError, InvalidOperation, ModelValidationError) as exc:
                logger.warning(
                    "Failed to parse {} message: {} | error={}",
                    ex_label,
                    repr(raw_message)[:256],
                    exc,
                )
                continue

            live_quote = self._process_parsed_frame(parsed, now_mono_ms=now_mono_ms)
            if live_quote is not None:
                yield live_quote

            if (
                self._quote_refresh_interval_ms > 0
                and now_mono_ms - last_refresh_check_ms >= self._quote_refresh_interval_ms
            ):
                last_refresh_check_ms = now_mono_ms
                for refresh_quote in self._build_refresh_quotes(now_mono_ms):
                    yield refresh_quote

    async def stream_quotes(self) -> AsyncIterator[Quote]:
        """Yield normalized Quote events with exponential backoff and jitter on reconnect."""
        self._running = True
        ex_label = self._exchange.value.capitalize()
        backoff_s = self._initial_backoff_s
        poll_timeout_s = (
            1.0
            if self._quote_refresh_interval_ms <= 0 or self._quote_refresh_interval_ms >= 1000
            else self._quote_refresh_interval_ms / 1000.0
        )

        while self._running:
            try:
                await self.connect()
                ws = self._ws
                if ws is None:
                    raise OSError(f"{ex_label} WebSocket connection was not established")
                backoff_s = self._initial_backoff_s
                async for quote in self._poll_single_connection(ws, poll_timeout_s):
                    yield quote
            except asyncio.CancelledError:
                self._mark_unhealthy("cancelled")
                logger.info("{} stream cancelled", type(self).__name__)
                raise
            except (WebSocketException, OSError, TimeoutError) as exc:
                if not self._running:
                    break
                if self._healthy:
                    self._mark_unhealthy(f"disconnected({type(exc).__name__})")
                await self._cleanup_connection(invalidate_books=True)
                delay_s = self._compute_backoff_delay(backoff_s)
                logger.warning(
                    "{} WebSocket error: {}. Reconnecting in {:.2f}s...",
                    ex_label,
                    exc,
                    delay_s,
                )
                backoff_s = min(backoff_s * 2, self._max_backoff_s)
                if self._running:
                    await asyncio.sleep(delay_s)
                continue
            finally:
                if not self._running:
                    self._mark_unhealthy("stopped")
                await self._cleanup_connection(invalidate_books=True)
