"""Bybit Spot v5 WebSocket adapter for the ExchangeFeed port."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from decimal import Decimal, InvalidOperation
import json
import time
from typing import Any

from loguru import logger
import websockets
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import WebSocketException

from arb_bot.core.errors import ModelValidationError
from arb_bot.core.interfaces import ExchangeFeed
from arb_bot.core.models import ExchangeTelemetry, OrderBookLevel, OrderBookSnapshot, Quote
from arb_bot.core.types import ZERO, ExchangeId

SUPPORTED_TOPIC_TYPES = frozenset({"tickers", "orderbook.1", "orderbook.50"})
MAX_L2_CACHE_LEVELS = 200


class BybitFeed(ExchangeFeed):
    """Async WebSocket feed for Bybit v5 Spot ticker / orderbook.1 / orderbook.50 streams."""

    BASE_WS_URL = "wss://stream.bybit.com/v5/public/spot"

    def __init__(
        self,
        pairs: list[str],
        ws_url: str = BASE_WS_URL,
        ping_interval_s: int = 10,
        ping_timeout_s: int = 5,
        initial_backoff_s: int = 1,
        max_backoff_s: int = 60,
        topic_type: str = "orderbook.1",
        quote_refresh_interval_ms: int = 0,
        max_ws_rtt_ms: int = 1500,
    ) -> None:
        if not pairs:
            raise ValueError("BybitFeed requires at least one trading pair.")
        if topic_type not in SUPPORTED_TOPIC_TYPES:
            raise ValueError(
                f"Unsupported Bybit topic_type '{topic_type}'; "
                f"expected one of {sorted(SUPPORTED_TOPIC_TYPES)}."
            )
        if quote_refresh_interval_ms < 0:
            raise ValueError("quote_refresh_interval_ms must be non-negative.")
        if max_ws_rtt_ms <= 0:
            raise ValueError("max_ws_rtt_ms must be positive.")

        self._pairs = pairs
        self._ws_url = ws_url
        self._ping_interval_s = ping_interval_s
        self._ping_timeout_s = ping_timeout_s
        self._initial_backoff_s = initial_backoff_s
        self._max_backoff_s = max_backoff_s
        self._topic_type = topic_type
        self._quote_refresh_interval_ms = quote_refresh_interval_ms
        self._max_ws_rtt_ms = max_ws_rtt_ms

        self._symbol_map: dict[str, str] = {
            pair.replace("/", "").upper(): pair for pair in pairs
        }
        self._topics: list[str] = [
            f"{topic_type}.{pair.replace('/', '').upper()}" for pair in pairs
        ]

        self._ws: ClientConnection | None = None
        self._ping_task: asyncio.Task[None] | None = None
        self._running = False
        self._book_state: dict[str, dict[str, tuple[Decimal, Decimal]]] = {}
        self._l2_books: dict[str, dict[str, dict[Decimal, Decimal]]] = {}
        self._has_snapshot: set[str] = set()
        self._last_seq_u: dict[str, int] = {}
        self._last_orderbooks: dict[str, OrderBookSnapshot] = {}
        self._last_emitted_ms: dict[str, int] = {}
        self._seen_symbols: set[str] = set()
        self._last_rx_monotonic_ms: int = 0
        self._last_ping_sent_mono_ms: int | None = None
        self._awaiting_pong: bool = False
        self._last_rtt_ms: int | None = None
        self._last_feed_delay_ms: int | None = None
        self._latency_updated_ms: int = 0
        self._last_quote_had_server_ts: bool = False
        self._healthy: bool = False
        self._unhealthy_reason: str | None = None
        self._force_reconnect_reason: str | None = None

    def get_latest_orderbook(self, symbol: str) -> OrderBookSnapshot | None:
        """Return latest L2 OrderBookSnapshot for `symbol`, if streaming orderbook.50."""
        return self._last_orderbooks.get(symbol)

    def map_symbol(self, exchange_symbol: str) -> str:
        """Map Bybit symbol (e.g. SOLUSDT) to normalized pair (e.g. SOL/USDT)."""
        normalized = exchange_symbol.upper()
        if normalized in self._symbol_map:
            return self._symbol_map[normalized]
        if normalized.endswith("USDT") and len(normalized) > 4:
            return f"{normalized[:-4]}/USDT"
        return normalized

    @property
    def is_healthy(self) -> bool:
        """Return True when the Bybit WebSocket stream is actively responsive."""
        return self._healthy

    def _mark_unhealthy(self, reason: str) -> None:
        self._healthy = False
        self._unhealthy_reason = reason
        self._latency_updated_ms = time.time_ns() // 1_000_000

    def get_latency_metrics(self) -> ExchangeTelemetry | None:
        """Return latest measured Bybit WebSocket RTT, feed latency, and health telemetry."""
        if (
            self._last_rtt_ms is None
            and self._last_feed_delay_ms is None
            and self._unhealthy_reason is None
            and not self._healthy
        ):
            return None
        updated_ms = self._latency_updated_ms or (time.time_ns() // 1_000_000)
        return ExchangeTelemetry(
            exchange=ExchangeId.BYBIT,
            network_rtt_ms=self._last_rtt_ms,
            feed_delay_ms=self._last_feed_delay_ms,
            healthy=self._healthy,
            unhealthy_reason=self._unhealthy_reason,
            updated_at_ms=updated_ms,
        )

    async def _ping_loop(self, ws: ClientConnection) -> None:
        """Send periodic application-level ping and enforce strict pong deadline."""
        ping_payload = json.dumps({"op": "ping"})
        delay_s = min(1, self._ping_interval_s)
        while self._running:
            await asyncio.sleep(delay_s)
            delay_s = self._ping_interval_s
            if not self._running:
                break
            self._awaiting_pong = True
            self._last_ping_sent_mono_ms = time.monotonic_ns() // 1_000_000
            try:
                await asyncio.wait_for(ws.send(ping_payload), timeout=self._ping_timeout_s)
            except asyncio.CancelledError:
                raise
            except (WebSocketException, OSError, TimeoutError, RuntimeError) as exc:
                reason = f"ws_ping_send_error({type(exc).__name__})"
                self._mark_unhealthy(reason)
                self._force_reconnect_reason = reason
                logger.warning("Bybit WebSocket ping send failed ({}); forcing reconnect", exc)
                try:
                    await asyncio.wait_for(ws.close(), timeout=5)
                except (WebSocketException, OSError, TimeoutError):
                    pass
                return
            logger.debug("Sent Bybit WebSocket ping")

            deadline_mono_ms = self._last_ping_sent_mono_ms + (self._ping_timeout_s * 1000)
            while self._running and self._awaiting_pong:
                now_mono_ms = time.monotonic_ns() // 1_000_000
                if now_mono_ms >= deadline_mono_ms:
                    reason = f"ws_pong_timeout(>{self._ping_timeout_s}s)"
                    self._mark_unhealthy(reason)
                    self._force_reconnect_reason = reason
                    logger.warning(
                        "Bybit WebSocket pong timed out ({}); forcing reconnect",
                        reason,
                    )
                    try:
                        await ws.close()
                    except (WebSocketException, OSError, TimeoutError):
                        pass
                    return
                await asyncio.sleep(0.1)

    @staticmethod
    def _apply_orderbook_levels(
        state: dict[str, tuple[Decimal, Decimal]],
        side_key: str,
        levels: list[Any],
    ) -> bool:
        """Apply Bybit orderbook.1 bid/ask level entries to local BBO state."""
        if not isinstance(levels, (list, tuple)) or not levels:
            return False

        updated = False
        for level in levels:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                continue
            try:
                price = Decimal(str(level[0]))
                volume = Decimal(str(level[1]))
            except (IndexError, TypeError, ValueError, InvalidOperation):
                continue
            if not price.is_finite() or not volume.is_finite():
                continue
            if volume > ZERO and price > ZERO:
                state[side_key] = (price, volume)
                updated = True
            elif side_key in state and (len(levels) == 1 or state[side_key][0] == price):
                state.pop(side_key, None)
        return updated

    @staticmethod
    def _apply_ticker_snapshot(
        state: dict[str, tuple[Decimal, Decimal]],
        data: dict[str, Any],
    ) -> bool:
        """Apply Bybit Spot tickers.{symbol} BBO fields to local BBO state."""
        updated = False

        bid_price_raw = data.get("bid1Price")
        bid_size_raw = data.get("bid1Size")
        if bid_price_raw is not None and bid_size_raw is not None:
            bid_p_str = str(bid_price_raw).strip()
            bid_s_str = str(bid_size_raw).strip()
            if bid_p_str and bid_s_str:
                try:
                    bid_price = Decimal(bid_p_str)
                    bid_vol = Decimal(bid_s_str)
                except (TypeError, ValueError, InvalidOperation):
                    bid_price = ZERO
                    bid_vol = ZERO
                if bid_price.is_finite() and bid_vol.is_finite() and bid_price > ZERO and bid_vol > ZERO:
                    state["bid"] = (bid_price, bid_vol)
                    updated = True
                else:
                    state.pop("bid", None)

        ask_price_raw = data.get("ask1Price")
        ask_size_raw = data.get("ask1Size")
        if ask_price_raw is not None and ask_size_raw is not None:
            ask_p_str = str(ask_price_raw).strip()
            ask_s_str = str(ask_size_raw).strip()
            if ask_p_str and ask_s_str:
                try:
                    ask_price = Decimal(ask_p_str)
                    ask_vol = Decimal(ask_s_str)
                except (TypeError, ValueError, InvalidOperation):
                    ask_price = ZERO
                    ask_vol = ZERO
                if ask_price.is_finite() and ask_vol.is_finite() and ask_price > ZERO and ask_vol > ZERO:
                    state["ask"] = (ask_price, ask_vol)
                    updated = True
                else:
                    state.pop("ask", None)

        return updated

    @staticmethod
    def _apply_l2_levels(
        l2_book: dict[str, dict[Decimal, Decimal]],
        side_key: str,
        levels: list[Any],
    ) -> bool:
        """Apply Bybit orderbook.50 snapshot/delta entries to full L2 price-level map."""
        if not isinstance(levels, (list, tuple)) or not levels:
            return False
        side_map = l2_book.setdefault(side_key, {})
        updated = False
        for level in levels:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                continue
            try:
                price = Decimal(str(level[0]))
                volume = Decimal(str(level[1]))
            except (IndexError, TypeError, ValueError, InvalidOperation):
                continue
            if not price.is_finite() or not volume.is_finite():
                continue
            if price <= ZERO:
                continue
            if volume > ZERO:
                side_map[price] = volume
                updated = True
            elif price in side_map:
                side_map.pop(price, None)
                updated = True
        return updated

    def parse_message(self, raw_message: str | bytes) -> Quote | None:
        """Parse a Bybit tickers, orderbook.1, or orderbook.50 JSON payload into a Quote."""
        try:
            if isinstance(raw_message, bytes):
                raw_message = raw_message.decode("utf-8")
            payload = json.loads(raw_message)
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
            return None
        if not isinstance(payload, dict):
            return None

        op = payload.get("op")
        if op == "subscribe":
            if payload.get("success") is False:
                logger.error("Bybit subscription failed: {}", payload)
            else:
                logger.info("Bybit subscription confirmed: {}", payload.get("ret_msg", "ok"))
            return None
        if op in {"ping", "pong"} or payload.get("ret_msg") == "pong":
            self._awaiting_pong = False
            if self._last_ping_sent_mono_ms is not None:
                rtt = max(0, (time.monotonic_ns() // 1_000_000) - self._last_ping_sent_mono_ms)
                self._last_rtt_ms = rtt
                self._latency_updated_ms = time.time_ns() // 1_000_000
                if rtt > self._max_ws_rtt_ms:
                    reason = f"ws_rtt_exceeded({rtt}ms>{self._max_ws_rtt_ms}ms)"
                    self._mark_unhealthy(reason)
                    self._force_reconnect_reason = reason
                    logger.warning(
                        "Bybit WebSocket RTT circuit breaker tripped ({}); scheduling reconnect",
                        reason,
                    )
                else:
                    self._healthy = True
                    self._unhealthy_reason = None
                    logger.debug("Measured Bybit WebSocket RTT: {}ms", rtt)
            return None

        topic = str(payload.get("topic", ""))
        data = payload.get("data")
        if not isinstance(data, dict):
            return None

        raw_symbol_val = data.get("symbol") or data.get("s")
        if not raw_symbol_val:
            return None

        raw_symbol = str(raw_symbol_val).upper()
        symbol = self.map_symbol(raw_symbol)
        state = self._book_state.setdefault(raw_symbol, {})
        msg_type = str(payload.get("type", "")).lower()
        seq_u_raw = data.get("u")
        try:
            seq_u = int(seq_u_raw) if seq_u_raw is not None else None
        except (TypeError, ValueError):
            seq_u = None

        if topic.startswith("orderbook.50."):
            is_reset_snapshot = msg_type == "snapshot" or seq_u == 1
            if is_reset_snapshot:
                staged_book: dict[str, dict[Decimal, Decimal]] = {"bids": {}, "asks": {}}
                self._apply_l2_levels(staged_book, "bids", data.get("b") or [])
                self._apply_l2_levels(staged_book, "asks", data.get("a") or [])
                if not staged_book["bids"] or not staged_book["asks"]:
                    return None
                l2_book = staged_book
                self._l2_books[raw_symbol] = l2_book
                self._has_snapshot.add(raw_symbol)
                if seq_u is not None:
                    self._last_seq_u[raw_symbol] = seq_u
            else:
                if raw_symbol not in self._has_snapshot:
                    logger.debug("Ignoring Bybit L2 delta before initial snapshot for {}", symbol)
                    return None
                if seq_u is not None:
                    prev_u = self._last_seq_u.get(raw_symbol)
                    if prev_u is not None and seq_u <= prev_u:
                        logger.debug(
                            "Ignoring non-monotonic Bybit L2 delta | symbol={} | u={} <= prev_u={}",
                            symbol,
                            seq_u,
                            prev_u,
                        )
                        return None
                    self._last_seq_u[raw_symbol] = seq_u
                l2_book = self._l2_books.setdefault(raw_symbol, {"bids": {}, "asks": {}})
                bid_updated = self._apply_l2_levels(l2_book, "bids", data.get("b") or [])
                ask_updated = self._apply_l2_levels(l2_book, "asks", data.get("a") or [])
                if not (bid_updated or ask_updated):
                    return None
                if not l2_book["bids"] or not l2_book["asks"]:
                    return None

            sorted_bids: tuple[OrderBookLevel, ...] = tuple(
                sorted(l2_book["bids"].items(), key=lambda lvl: lvl[0], reverse=True)[:50]
            )
            sorted_asks: tuple[OrderBookLevel, ...] = tuple(
                sorted(l2_book["asks"].items(), key=lambda lvl: lvl[0])[:50]
            )
            if len(l2_book["bids"]) > MAX_L2_CACHE_LEVELS:
                l2_book["bids"] = dict(sorted_bids)
            if len(l2_book["asks"]) > MAX_L2_CACHE_LEVELS:
                l2_book["asks"] = dict(sorted_asks)

            has_server_ts = "ts" in payload and payload["ts"] is not None
            try:
                timestamp_ms = (
                    int(payload["ts"])
                    if has_server_ts
                    else time.time_ns() // 1_000_000
                )
            except (TypeError, ValueError):
                has_server_ts = False
                timestamp_ms = time.time_ns() // 1_000_000

            try:
                snapshot = OrderBookSnapshot(
                    exchange=ExchangeId.BYBIT,
                    symbol=symbol,
                    bids=sorted_bids,
                    asks=sorted_asks,
                    timestamp_ms=timestamp_ms,
                )
                quote = Quote(
                    exchange=ExchangeId.BYBIT,
                    symbol=symbol,
                    bid_price=sorted_bids[0][0],
                    bid_volume=sorted_bids[0][1],
                    ask_price=sorted_asks[0][0],
                    ask_volume=sorted_asks[0][1],
                    timestamp_ms=timestamp_ms,
                )
            except ModelValidationError:
                reason = (
                    f"crossed_l2_book({symbol}:{sorted_bids[0][0]}>={sorted_asks[0][0]})"
                )
                logger.warning(
                    "Crossed Bybit L2 orderbook detected ({}); invalidating book and reconnecting",
                    reason,
                )
                l2_book["bids"].clear()
                l2_book["asks"].clear()
                state.clear()
                self._has_snapshot.discard(raw_symbol)
                self._last_seq_u.pop(raw_symbol, None)
                self._last_orderbooks.pop(symbol, None)
                self._mark_unhealthy(reason)
                self._force_reconnect_reason = reason
                return None

            self._last_quote_had_server_ts = has_server_ts
            state["bid"] = sorted_bids[0]
            state["ask"] = sorted_asks[0]
            self._last_orderbooks[symbol] = snapshot
            return quote

        if topic.startswith("tickers."):
            updated = self._apply_ticker_snapshot(state, data)
        elif topic.startswith("orderbook.1."):
            is_reset_snapshot = msg_type == "snapshot" or seq_u == 1
            if is_reset_snapshot:
                state.clear()
                self._has_snapshot.add(raw_symbol)
                if seq_u is not None:
                    self._last_seq_u[raw_symbol] = seq_u
            else:
                if raw_symbol not in self._has_snapshot:
                    return None
                if seq_u is not None:
                    prev_u = self._last_seq_u.get(raw_symbol)
                    if prev_u is not None and seq_u <= prev_u:
                        return None
                    self._last_seq_u[raw_symbol] = seq_u
            bid_updated = self._apply_orderbook_levels(state, "bid", data.get("b") or [])
            ask_updated = self._apply_orderbook_levels(state, "ask", data.get("a") or [])
            updated = bid_updated or ask_updated
        else:
            return None

        if not updated or "bid" not in state or "ask" not in state:
            return None

        bid_price, bid_volume = state["bid"]
        ask_price, ask_volume = state["ask"]
        has_server_ts = "ts" in payload and payload["ts"] is not None
        try:
            timestamp_ms = (
                int(payload["ts"])
                if has_server_ts
                else time.time_ns() // 1_000_000
            )
        except (TypeError, ValueError):
            has_server_ts = False
            timestamp_ms = time.time_ns() // 1_000_000

        try:
            quote = Quote(
                exchange=ExchangeId.BYBIT,
                symbol=symbol,
                bid_price=bid_price,
                bid_volume=bid_volume,
                ask_price=ask_price,
                ask_volume=ask_volume,
                timestamp_ms=timestamp_ms,
            )
        except ModelValidationError as exc:
            logger.warning(
                "Crossed/invalid Bybit BBO rejected | symbol={} | err={}",
                symbol,
                exc,
            )
            state.clear()
            self._has_snapshot.discard(raw_symbol)
            self._last_seq_u.pop(raw_symbol, None)
            return None

        self._last_quote_had_server_ts = has_server_ts
        return quote

    def _build_refresh_quotes(self, now_mono_ms: int) -> list[Quote]:
        """Re-emit standing BBO quotes only when explicitly configured and feed is healthy."""
        if self._quote_refresh_interval_ms <= 0 or not self._healthy:
            return []
        liveness_limit_ms = (self._ping_interval_s + self._ping_timeout_s) * 1000
        if (now_mono_ms - self._last_rx_monotonic_ms) > liveness_limit_ms:
            return []

        refreshed: list[Quote] = []
        now_wall_ms = time.time_ns() // 1_000_000

        for raw_symbol, state in self._book_state.items():
            if "bid" not in state or "ask" not in state:
                continue
            symbol = self.map_symbol(raw_symbol)
            last_emitted = self._last_emitted_ms.get(symbol, 0)
            if now_mono_ms - last_emitted < self._quote_refresh_interval_ms:
                continue

            bid_price, bid_volume = state["bid"]
            ask_price, ask_volume = state["ask"]
            self._last_emitted_ms[symbol] = now_mono_ms
            if symbol in self._last_orderbooks:
                self._last_orderbooks[symbol] = replace(
                    self._last_orderbooks[symbol],
                    timestamp_ms=now_wall_ms,
                )
            try:
                refreshed.append(
                    Quote(
                        exchange=ExchangeId.BYBIT,
                        symbol=symbol,
                        bid_price=bid_price,
                        bid_volume=bid_volume,
                        ask_price=ask_price,
                        ask_volume=ask_volume,
                        timestamp_ms=now_wall_ms,
                    )
                )
            except ModelValidationError:
                continue
        return refreshed

    async def connect(self) -> None:
        """Establish connection to Bybit v5 public spot WebSocket and subscribe."""
        if self._ws is not None:
            return

        self._book_state.clear()
        self._l2_books.clear()
        self._has_snapshot.clear()
        self._last_seq_u.clear()
        self._last_orderbooks.clear()
        self._last_emitted_ms.clear()
        self._seen_symbols.clear()
        self._awaiting_pong = False
        self._force_reconnect_reason = None
        self._ws = await websockets.connect(
            self._ws_url,
            ping_interval=None,
            ping_timeout=None,
            open_timeout=10,
            close_timeout=5,
            max_size=1_048_576,
            max_queue=64,
        )
        self._last_rx_monotonic_ms = time.monotonic_ns() // 1_000_000
        self._healthy = True
        self._unhealthy_reason = None
        self._latency_updated_ms = time.time_ns() // 1_000_000
        logger.info("Connected to Bybit WebSocket: {}", self._ws_url)

        for idx in range(0, len(self._topics), 10):
            batch = self._topics[idx : idx + 10]
            subscribe_msg = {"op": "subscribe", "args": batch}
            await self._ws.send(json.dumps(subscribe_msg))
            logger.info("Subscribed to Bybit topics: {}", batch)

        self._ping_task = asyncio.create_task(
            self._ping_loop(self._ws),
            name="bybit-ws-ping",
        )

    async def _cleanup_connection(self) -> None:
        """Cancel ping task and close active WebSocket connection."""
        if self._ping_task is not None:
            self._ping_task.cancel()
            try:
                await self._ping_task
            except asyncio.CancelledError:
                pass
            except (WebSocketException, OSError, TimeoutError, RuntimeError) as exc:
                logger.debug("Bybit ping task ended with error: {}", exc)
            finally:
                self._ping_task = None

        if self._ws is not None:
            try:
                await self._ws.close()
            except (WebSocketException, OSError, TimeoutError) as exc:
                logger.warning("Error closing Bybit WebSocket: {}", exc)
            finally:
                self._ws = None

    async def disconnect(self) -> None:
        """Gracefully close Bybit WebSocket connection and stop ping task."""
        self._running = False
        await self._cleanup_connection()
        logger.info("Disconnected from Bybit WebSocket")

    async def stream_quotes(self) -> AsyncIterator[Quote]:
        """Yield normalized Quote events with exponential backoff on reconnect."""
        self._running = True
        backoff_s = self._initial_backoff_s
        poll_timeout_s: int | float = (
            1
            if self._quote_refresh_interval_ms <= 0 or self._quote_refresh_interval_ms >= 1000
            else self._quote_refresh_interval_ms / 1000
        )
        liveness_timeout_ms = (self._ping_interval_s + self._ping_timeout_s) * 1000

        while self._running:
            try:
                await self.connect()
                if self._ws is None:
                    raise OSError("Bybit WebSocket connection was not established")
                backoff_s = self._initial_backoff_s
                last_refresh_check_ms = time.monotonic_ns() // 1_000_000

                while self._running:
                    if self._force_reconnect_reason is not None:
                        reason = self._force_reconnect_reason
                        self._force_reconnect_reason = None
                        raise TimeoutError(f"Bybit WebSocket circuit breaker ({reason}); reconnecting")

                    if self._ping_task is not None and self._ping_task.done():
                        if self._ping_task.cancelled():
                            raise OSError("Bybit ping task cancelled unexpectedly")
                        exc = self._ping_task.exception()
                        if exc is not None:
                            raise OSError(f"Bybit ping task failed: {exc}") from exc
                        raise OSError(
                            f"Bybit ping task exited ({self._unhealthy_reason or 'closed'})"
                        )

                    try:
                        raw_message = await asyncio.wait_for(
                            self._ws.recv(),
                            timeout=poll_timeout_s,
                        )
                    except TimeoutError:
                        now_mono_ms = time.monotonic_ns() // 1_000_000
                        silence_ms = now_mono_ms - self._last_rx_monotonic_ms
                        if silence_ms > liveness_timeout_ms:
                            self._mark_unhealthy(f"ws_silent({silence_ms}ms)")
                            raise TimeoutError(
                                f"Bybit WebSocket silent for {silence_ms}ms; reconnecting"
                            )
                        last_refresh_check_ms = now_mono_ms
                        for refresh_quote in self._build_refresh_quotes(now_mono_ms):
                            yield refresh_quote
                        continue

                    now_mono_ms = time.monotonic_ns() // 1_000_000
                    self._last_rx_monotonic_ms = now_mono_ms

                    try:
                        quote = self.parse_message(raw_message)
                    except (ValueError, KeyError, TypeError, InvalidOperation, ModelValidationError) as exc:
                        preview = repr(raw_message)[:256]
                        logger.warning(
                            "Failed to parse Bybit message: {} | error={}",
                            preview,
                            exc,
                        )
                        continue

                    if self._force_reconnect_reason is not None:
                        reason = self._force_reconnect_reason
                        self._force_reconnect_reason = None
                        raise TimeoutError(f"Bybit WebSocket circuit breaker ({reason}); reconnecting")

                    if quote is not None:
                        local_ts_ms = time.time_ns() // 1_000_000
                        if self._last_quote_had_server_ts:
                            feed_delay = local_ts_ms - quote.timestamp_ms
                            if 0 <= feed_delay <= 60_000:
                                self._last_feed_delay_ms = feed_delay
                                self._latency_updated_ms = local_ts_ms
                                if feed_delay > self._max_ws_rtt_ms:
                                    reason = f"feed_delay_exceeded({feed_delay}ms>{self._max_ws_rtt_ms}ms)"
                                    self._mark_unhealthy(reason)
                                    raise TimeoutError(
                                        f"Bybit feed lag {feed_delay}ms exceeded max {self._max_ws_rtt_ms}ms"
                                    )
                        if not self._healthy:
                            continue
                        live_quote = replace(quote, timestamp_ms=local_ts_ms)
                        if live_quote.symbol in self._last_orderbooks:
                            self._last_orderbooks[live_quote.symbol] = replace(
                                self._last_orderbooks[live_quote.symbol],
                                timestamp_ms=local_ts_ms,
                            )
                        self._last_emitted_ms[live_quote.symbol] = now_mono_ms
                        if live_quote.symbol not in self._seen_symbols:
                            self._seen_symbols.add(live_quote.symbol)
                            logger.info(
                                "Bybit quote stream active | symbol={} | bid={} | ask={}",
                                live_quote.symbol,
                                live_quote.bid_price,
                                live_quote.ask_price,
                            )
                        yield live_quote

                    if (
                        self._quote_refresh_interval_ms > 0
                        and now_mono_ms - last_refresh_check_ms >= self._quote_refresh_interval_ms
                    ):
                        last_refresh_check_ms = now_mono_ms
                        for refresh_quote in self._build_refresh_quotes(now_mono_ms):
                            yield refresh_quote

            except asyncio.CancelledError:
                self._mark_unhealthy("cancelled")
                logger.info("BybitFeed stream cancelled")
                raise
            except (WebSocketException, OSError, TimeoutError) as exc:
                if not self._running:
                    break
                if self._healthy:
                    self._mark_unhealthy(f"disconnected({type(exc).__name__})")
                logger.warning(
                    "Bybit WebSocket error: {}. Reconnecting in {}s...",
                    exc,
                    backoff_s,
                )
            finally:
                if not self._running:
                    self._mark_unhealthy("stopped")
                await self._cleanup_connection()

            if self._running:
                await asyncio.sleep(backoff_s)
                backoff_s = min(backoff_s * 2, self._max_backoff_s)
