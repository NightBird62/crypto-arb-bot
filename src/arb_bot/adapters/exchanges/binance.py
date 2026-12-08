"""Binance Spot WebSocket adapter for the ExchangeFeed port."""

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

SUPPORTED_STREAM_TYPES = frozenset({"bookTicker", "depth20"})


class BinanceFeed(ExchangeFeed):
    """Async WebSocket feed for Binance Spot bookTicker or depth20 L2 streams."""

    BASE_WS_URL = "wss://stream.binance.com:9443/ws"

    def __init__(
        self,
        pairs: list[str],
        ws_base_url: str = BASE_WS_URL,
        initial_backoff_s: int = 1,
        max_backoff_s: int = 60,
        stream_type: str = "bookTicker",
        depth_update_ms: int = 100,
        enable_realtime_bbo: bool = False,
        quote_refresh_interval_ms: int = 0,
        max_ws_rtt_ms: int = 1500,
        rtt_probe_interval_s: int = 5,
        rtt_probe_timeout_s: int = 5,
        liveness_timeout_ms: int = 5000,
    ) -> None:
        if not pairs:
            raise ValueError("BinanceFeed requires at least one trading pair.")
        if stream_type not in SUPPORTED_STREAM_TYPES:
            raise ValueError(
                f"Unsupported Binance stream_type '{stream_type}'; "
                f"expected one of {sorted(SUPPORTED_STREAM_TYPES)}."
            )
        if quote_refresh_interval_ms < 0:
            raise ValueError("quote_refresh_interval_ms must be non-negative.")
        if max_ws_rtt_ms <= 0:
            raise ValueError("max_ws_rtt_ms must be positive.")

        self._pairs = pairs
        self._ws_base_url = ws_base_url.rstrip("/")
        self._initial_backoff_s = initial_backoff_s
        self._max_backoff_s = max_backoff_s
        self._stream_type = stream_type
        self._depth_update_ms = depth_update_ms
        self._enable_realtime_bbo = bool(enable_realtime_bbo) and stream_type == "depth20"

        self._symbol_map: dict[str, str] = {
            pair.replace("/", "").upper(): pair for pair in pairs
        }
        if stream_type == "depth20":
            suffix = f"@depth20@{depth_update_ms}ms" if depth_update_ms > 0 else "@depth20"
            self._streams: list[str] = [
                f"{pair.replace('/', '').lower()}{suffix}" for pair in pairs
            ]
            if self._enable_realtime_bbo:
                self._streams.extend(
                    f"{pair.replace('/', '').lower()}@bookTicker" for pair in pairs
                )
        else:
            self._streams = [
                f"{pair.replace('/', '').lower()}@bookTicker" for pair in pairs
            ]

        self._ws: ClientConnection | None = None
        self._ping_task: asyncio.Task[None] | None = None
        self._running = False
        self._quote_refresh_interval_ms = quote_refresh_interval_ms
        self._max_ws_rtt_ms = max_ws_rtt_ms
        self._rtt_probe_interval_s = rtt_probe_interval_s
        self._rtt_probe_timeout_s = rtt_probe_timeout_s
        self._liveness_timeout_ms = liveness_timeout_ms
        self._last_quotes: dict[str, Quote] = {}
        self._last_orderbooks: dict[str, OrderBookSnapshot] = {}
        self._last_emitted_ms: dict[str, int] = {}
        self._seen_symbols: set[str] = set()
        self._last_rx_monotonic_ms: int = 0
        self._last_rtt_ms: int | None = None
        self._last_feed_delay_ms: int | None = None
        self._latency_updated_ms: int = 0
        self._last_quote_had_server_ts: bool = False
        self._healthy: bool = False
        self._unhealthy_reason: str | None = None

    def build_ws_url(self) -> str:
        """Build WebSocket URL for bookTicker or combined L2 depth20 streams."""
        if self._stream_type == "depth20":
            base = (
                self._ws_base_url[:-3]
                if self._ws_base_url.endswith("/ws")
                else self._ws_base_url
            )
            return f"{base}/stream?streams={'/'.join(self._streams)}"
        return f"{self._ws_base_url}/{self._streams[0]}"

    def get_latest_orderbook(self, symbol: str) -> OrderBookSnapshot | None:
        """Return latest L2 OrderBookSnapshot for `symbol`, if streaming depth20."""
        return self._last_orderbooks.get(symbol)

    def map_symbol(self, exchange_symbol: str) -> str:
        """Map Binance symbol (e.g. SOLUSDT) to normalized pair (e.g. SOL/USDT)."""
        normalized = exchange_symbol.upper()
        if normalized in self._symbol_map:
            return self._symbol_map[normalized]
        if normalized.endswith("USDT") and len(normalized) > 4:
            return f"{normalized[:-4]}/USDT"
        return normalized

    @staticmethod
    def _parse_depth_levels(
        raw_levels: list[Any],
        *,
        descending: bool,
    ) -> tuple[OrderBookLevel, ...]:
        if not isinstance(raw_levels, (list, tuple)):
            return ()
        agg: dict[Decimal, Decimal] = {}
        for level in raw_levels:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                continue
            try:
                price = Decimal(str(level[0]))
                volume = Decimal(str(level[1]))
            except (IndexError, TypeError, ValueError, InvalidOperation):
                continue
            if not price.is_finite() or not volume.is_finite():
                continue
            if price > ZERO and volume > ZERO:
                agg[price] = agg.get(price, ZERO) + volume
        return tuple(sorted(agg.items(), key=lambda lvl: lvl[0], reverse=descending))

    def parse_message(self, raw_message: str | bytes) -> Quote | None:
        """Parse a Binance bookTicker or depth20 JSON payload into a validated Quote."""
        try:
            if isinstance(raw_message, bytes):
                raw_message = raw_message.decode("utf-8")
            raw_payload = json.loads(raw_message)
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
            return None
        if not isinstance(raw_payload, dict):
            return None

        stream_name = str(raw_payload.get("stream", ""))
        payload: dict[str, Any] = (
            raw_payload["data"]
            if "data" in raw_payload and isinstance(raw_payload["data"], dict)
            else raw_payload
        )

        # Partial L2 book depth payload: {"bids": [...], "asks": [...]}
        if "bids" in payload and "asks" in payload:
            raw_sym = payload.get("s")
            if not raw_sym and stream_name:
                raw_sym = stream_name.split("@", 1)[0]
            if not raw_sym and len(self._pairs) == 1:
                symbol = self._pairs[0]
            elif raw_sym:
                symbol = self.map_symbol(str(raw_sym))
            else:
                return None

            bids = self._parse_depth_levels(payload.get("bids") or [], descending=True)
            asks = self._parse_depth_levels(payload.get("asks") or [], descending=False)
            if not bids or not asks:
                return None

            has_server_ts = "E" in payload and payload["E"] is not None
            try:
                timestamp_ms = (
                    int(payload["E"])
                    if has_server_ts
                    else time.time_ns() // 1_000_000
                )
            except (TypeError, ValueError):
                has_server_ts = False
                timestamp_ms = time.time_ns() // 1_000_000
            self._last_quote_had_server_ts = has_server_ts

            try:
                snapshot = OrderBookSnapshot(
                    exchange=ExchangeId.BINANCE,
                    symbol=symbol,
                    bids=bids,
                    asks=asks,
                    timestamp_ms=timestamp_ms,
                )
                quote = Quote(
                    exchange=ExchangeId.BINANCE,
                    symbol=symbol,
                    bid_price=bids[0][0],
                    bid_volume=bids[0][1],
                    ask_price=asks[0][0],
                    ask_volume=asks[0][1],
                    timestamp_ms=timestamp_ms,
                )
            except ModelValidationError as exc:
                logger.warning(
                    "Crossed/locked Binance L2 orderbook rejected | symbol={} | err={}",
                    symbol,
                    exc,
                )
                self._last_orderbooks.pop(symbol, None)
                self._last_quotes.pop(symbol, None)
                return None

            self._last_orderbooks[symbol] = snapshot
            return quote

        # Ignore subscription ack messages (e.g. {"result": null, "id": 1})
        if (
            "b" not in payload
            or "B" not in payload
            or "a" not in payload
            or "A" not in payload
            or "s" not in payload
        ):
            return None

        symbol = self.map_symbol(str(payload["s"]))
        has_server_ts = "E" in payload and payload["E"] is not None
        try:
            timestamp_ms = (
                int(payload["E"])
                if has_server_ts
                else time.time_ns() // 1_000_000
            )
        except (TypeError, ValueError):
            has_server_ts = False
            timestamp_ms = time.time_ns() // 1_000_000

        try:
            quote = Quote(
                exchange=ExchangeId.BINANCE,
                symbol=symbol,
                bid_price=str(payload["b"]),  # type: ignore[arg-type]
                bid_volume=str(payload["B"]),  # type: ignore[arg-type]
                ask_price=str(payload["a"]),  # type: ignore[arg-type]
                ask_volume=str(payload["A"]),  # type: ignore[arg-type]
                timestamp_ms=timestamp_ms,
            )
        except (ModelValidationError, KeyError, TypeError) as exc:
            logger.warning(
                "Invalid/crossed Binance BBO rejected | symbol={} | err={}",
                symbol,
                exc,
            )
            self._last_quotes.pop(symbol, None)
            return None

        self._last_quote_had_server_ts = has_server_ts

        if self._enable_realtime_bbo and symbol in self._last_orderbooks:
            cached_book = self._last_orderbooks[symbol]
            overlaid_bids = ((quote.bid_price, quote.bid_volume),) + tuple(
                lvl for lvl in cached_book.bids if lvl[0] < quote.bid_price
            )
            overlaid_asks = ((quote.ask_price, quote.ask_volume),) + tuple(
                lvl for lvl in cached_book.asks if lvl[0] > quote.ask_price
            )
            self._last_orderbooks[symbol] = OrderBookSnapshot(
                exchange=ExchangeId.BINANCE,
                symbol=symbol,
                bids=overlaid_bids,
                asks=overlaid_asks,
                timestamp_ms=timestamp_ms,
            )

        return quote

    @property
    def is_healthy(self) -> bool:
        """Return True when the Binance WebSocket stream is actively responsive."""
        return self._healthy

    def _mark_unhealthy(self, reason: str) -> None:
        self._healthy = False
        self._unhealthy_reason = reason
        self._latency_updated_ms = time.time_ns() // 1_000_000

    def _build_refresh_quotes(self, now_mono_ms: int) -> list[Quote]:
        """Re-emit standing BBO quotes only when explicitly configured and feed is healthy."""
        if self._quote_refresh_interval_ms <= 0 or not self._healthy:
            return []
        if (now_mono_ms - self._last_rx_monotonic_ms) > self._liveness_timeout_ms:
            return []

        refreshed: list[Quote] = []
        now_wall_ms = time.time_ns() // 1_000_000
        for symbol, last_quote in self._last_quotes.items():
            last_emitted = self._last_emitted_ms.get(symbol, 0)
            if now_mono_ms - last_emitted < self._quote_refresh_interval_ms:
                continue
            self._last_emitted_ms[symbol] = now_mono_ms
            if symbol in self._last_orderbooks:
                self._last_orderbooks[symbol] = replace(
                    self._last_orderbooks[symbol],
                    timestamp_ms=now_wall_ms,
                )
            refreshed.append(replace(last_quote, timestamp_ms=now_wall_ms))
        return refreshed

    def get_latency_metrics(self) -> ExchangeTelemetry | None:
        """Return latest measured WebSocket RTT / feed latency and health telemetry for Binance."""
        if (
            self._last_rtt_ms is None
            and self._last_feed_delay_ms is None
            and self._unhealthy_reason is None
            and not self._healthy
        ):
            return None
        updated_ms = self._latency_updated_ms or (time.time_ns() // 1_000_000)
        return ExchangeTelemetry(
            exchange=ExchangeId.BINANCE,
            network_rtt_ms=self._last_rtt_ms,
            feed_delay_ms=self._last_feed_delay_ms,
            healthy=self._healthy,
            unhealthy_reason=self._unhealthy_reason,
            updated_at_ms=updated_ms,
        )

    async def _rtt_probe_loop(self, ws: ClientConnection) -> None:
        """Measure real Binance WebSocket RTT and trip circuit breaker on stall/high RTT."""
        if not hasattr(ws, "ping") or not callable(ws.ping):
            return
        delay_s = 1
        while self._running:
            await asyncio.sleep(delay_s)
            delay_s = self._rtt_probe_interval_s
            if not self._running:
                break
            try:
                sent_mono_ms = time.monotonic_ns() // 1_000_000
                pong_waiter = await ws.ping()
                if pong_waiter is not None:
                    await asyncio.wait_for(pong_waiter, timeout=self._rtt_probe_timeout_s)
                    rtt = (time.monotonic_ns() // 1_000_000) - sent_mono_ms
                    self._last_rtt_ms = max(0, rtt)
                    self._latency_updated_ms = time.time_ns() // 1_000_000
                    if rtt > self._max_ws_rtt_ms:
                        reason = f"ws_rtt_exceeded({rtt}ms>{self._max_ws_rtt_ms}ms)"
                        self._mark_unhealthy(reason)
                        logger.warning(
                            "Binance WebSocket RTT circuit breaker tripped ({}); forcing reconnect",
                            reason,
                        )
                        try:
                            await asyncio.wait_for(ws.close(), timeout=5)
                        except (WebSocketException, OSError, TimeoutError):
                            pass
                        return
                    self._healthy = True
                    self._unhealthy_reason = None
                    logger.debug("Measured Binance WebSocket RTT: {}ms", rtt)
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                reason = f"ws_ping_timeout(>{self._rtt_probe_timeout_s}s)"
                self._mark_unhealthy(reason)
                logger.warning(
                    "Binance WebSocket ping timed out ({}); forcing reconnect",
                    reason,
                )
                try:
                    await ws.close()
                except (WebSocketException, OSError, TimeoutError):
                    pass
                return
            except (WebSocketException, OSError, RuntimeError) as exc:
                self._mark_unhealthy(f"ws_probe_error({type(exc).__name__})")
                logger.warning("Binance WebSocket RTT probe failed ({}); forcing reconnect", exc)
                try:
                    await ws.close()
                except (WebSocketException, OSError, TimeoutError):
                    pass
                return

    async def connect(self) -> None:
        """Establish connection to Binance bookTicker/depth20 WebSocket."""
        if self._ws is not None:
            return

        self._last_quotes.clear()
        self._last_orderbooks.clear()
        self._last_emitted_ms.clear()
        self._seen_symbols.clear()
        url = self.build_ws_url()
        self._ws = await websockets.connect(
            url,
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
        logger.info("Connected to Binance WebSocket: {}", url)

        if self._stream_type != "depth20" and len(self._streams) > 1:
            subscribe_msg = {
                "method": "SUBSCRIBE",
                "params": self._streams[1:],
                "id": 1,
            }
            await self._ws.send(json.dumps(subscribe_msg))
            logger.info(
                "Subscribed to additional Binance streams: {}",
                self._streams[1:],
            )

        self._ping_task = asyncio.create_task(
            self._rtt_probe_loop(self._ws),
            name="binance-ws-rtt-probe",
        )

    async def _cleanup_connection(self) -> None:
        """Cancel RTT probe task and close active WebSocket connection."""
        if self._ping_task is not None:
            self._ping_task.cancel()
            try:
                await self._ping_task
            except asyncio.CancelledError:
                pass
            except (WebSocketException, OSError, TimeoutError, RuntimeError):
                pass
            finally:
                self._ping_task = None

        if self._ws is not None:
            try:
                await self._ws.close()
            except (WebSocketException, OSError, TimeoutError) as exc:
                logger.warning("Error closing Binance WebSocket: {}", exc)
            finally:
                self._ws = None

    async def disconnect(self) -> None:
        """Gracefully close Binance WebSocket connection."""
        self._running = False
        had_ws = self._ws is not None
        await self._cleanup_connection()
        if had_ws:
            logger.info("Disconnected from Binance WebSocket")

    async def stream_quotes(self) -> AsyncIterator[Quote]:
        """Yield normalized Quote events with exponential backoff on reconnect."""
        self._running = True
        backoff_s = self._initial_backoff_s
        poll_timeout_s: int | float = (
            1
            if self._quote_refresh_interval_ms <= 0 or self._quote_refresh_interval_ms >= 1000
            else self._quote_refresh_interval_ms / 1000
        )

        while self._running:
            try:
                await self.connect()
                if self._ws is None:
                    raise OSError("Binance WebSocket connection was not established")
                backoff_s = self._initial_backoff_s
                last_refresh_check_ms = time.monotonic_ns() // 1_000_000

                while self._running:
                    if self._ping_task is not None and self._ping_task.done():
                        if self._ping_task.cancelled():
                            raise OSError("Binance RTT probe task cancelled unexpectedly")
                        exc = self._ping_task.exception()
                        if exc is not None:
                            raise OSError(f"Binance RTT probe failed: {exc}") from exc
                        if not self._healthy:
                            raise TimeoutError(
                                f"Binance WebSocket unhealthy ({self._unhealthy_reason}); reconnecting"
                            )

                    try:
                        raw_message = await asyncio.wait_for(
                            self._ws.recv(),
                            timeout=poll_timeout_s,
                        )
                    except TimeoutError:
                        now_mono_ms = time.monotonic_ns() // 1_000_000
                        silence_ms = now_mono_ms - self._last_rx_monotonic_ms
                        if silence_ms > self._liveness_timeout_ms:
                            self._mark_unhealthy(f"ws_silent({silence_ms}ms)")
                            raise TimeoutError(
                                f"Binance WebSocket silent for {silence_ms}ms; reconnecting"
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
                            "Failed to parse Binance message: {} | error={}",
                            preview,
                            exc,
                        )
                        continue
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
                                        f"Binance feed lag {feed_delay}ms exceeded max {self._max_ws_rtt_ms}ms"
                                    )
                        if not self._healthy:
                            continue
                        live_quote = replace(quote, timestamp_ms=local_ts_ms)
                        if live_quote.symbol in self._last_orderbooks:
                            self._last_orderbooks[live_quote.symbol] = replace(
                                self._last_orderbooks[live_quote.symbol],
                                timestamp_ms=local_ts_ms,
                            )
                        self._last_quotes[live_quote.symbol] = live_quote
                        self._last_emitted_ms[live_quote.symbol] = now_mono_ms
                        if live_quote.symbol not in self._seen_symbols:
                            self._seen_symbols.add(live_quote.symbol)
                            logger.info(
                                "Binance quote stream active | symbol={} | bid={} | ask={}",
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
                logger.info("BinanceFeed stream cancelled")
                raise
            except (WebSocketException, OSError, TimeoutError) as exc:
                if not self._running:
                    break
                if self._healthy:
                    self._mark_unhealthy(f"disconnected({type(exc).__name__})")
                logger.warning(
                    "Binance WebSocket error: {}. Reconnecting in {}s...",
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
