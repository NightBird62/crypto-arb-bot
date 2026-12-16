"""Binance Spot WebSocket adapter for @depth20 L2 + optional @bookTicker BBO overlay."""

import asyncio
from collections.abc import Callable
from typing import Any

from loguru import logger
from websockets.asyncio.client import ClientConnection

from arb_bot.adapters.exchanges.base_ws import BaseWebSocketFeed, ParsedWsMessage
from arb_bot.core.errors import ModelValidationError
from arb_bot.core.models import OrderBookSnapshot, Quote
from arb_bot.core.types import ZERO, ExchangeId


class BinanceFeed(BaseWebSocketFeed):
    """Async WebSocket feed for Binance Spot depth20 L2 streams with optional bookTicker overlay."""

    BASE_WS_URL = "wss://stream.binance.com:9443/ws"

    def __init__(
        self,
        pairs: list[str],
        ws_base_url: str = BASE_WS_URL,
        initial_backoff_s: int = 1,
        max_backoff_s: int = 60,
        depth_update_ms: int = 100,
        enable_realtime_bbo: bool = False,
        max_ws_rtt_ms: int = 1500,
        rtt_probe_interval_s: int = 5,
        rtt_probe_timeout_s: int = 5,
        liveness_timeout_ms: int = 5000,
        clock_offset_provider: Callable[[ExchangeId], int | None] | None = None,
    ) -> None:
        super().__init__(
            exchange=ExchangeId.BINANCE,
            pairs=pairs,
            initial_backoff_s=initial_backoff_s,
            max_backoff_s=max_backoff_s,
            max_ws_rtt_ms=max_ws_rtt_ms,
            liveness_timeout_ms=liveness_timeout_ms,
            clock_offset_provider=clock_offset_provider,
        )
        self._ws_base_url = ws_base_url.rstrip("/")
        self._depth_update_ms = depth_update_ms
        self._enable_realtime_bbo = bool(enable_realtime_bbo)
        self._rtt_probe_interval_s = rtt_probe_interval_s
        self._rtt_probe_timeout_s = rtt_probe_timeout_s
        self._last_depth_update_id: dict[str, int] = {}
        self._last_bbo_update_id: dict[str, int] = {}

        suffix = f"@depth20@{depth_update_ms}ms" if depth_update_ms > 0 else "@depth20"
        self._streams = [f"{pair.replace('/', '').lower()}{suffix}" for pair in pairs]
        if self._enable_realtime_bbo:
            self._streams.extend(f"{pair.replace('/', '').lower()}@bookTicker" for pair in pairs)

    def _reset_exchange_state(self) -> None:
        self._last_depth_update_id.clear()
        self._last_bbo_update_id.clear()

    def build_ws_url(self) -> str:
        base = self._ws_base_url
        if base.endswith("/ws"):
            base = base[:-3]
        elif base.endswith("/stream"):
            base = base[:-7]
        return f"{base}/stream?streams={'/'.join(self._streams)}"

    def _build_connect_url(self) -> str:
        return self.build_ws_url()

    def _create_keepalive_task(self, ws: ClientConnection) -> asyncio.Task[None] | None:
        if not hasattr(ws, "ping") or not callable(ws.ping):
            return None
        return asyncio.create_task(
            self._run_ws_ping_probe_loop(
                ws,
                interval_s=self._rtt_probe_interval_s,
                timeout_s=self._rtt_probe_timeout_s,
            ),
            name="binance-ws-rtt-probe",
        )

    def _accept_seq_id(
        self,
        store: dict[str, int],
        symbol: str,
        raw_seq: object,
        *,
        label: str,
    ) -> tuple[bool, int | None]:
        seq_id, is_malformed = self._parse_sequence_id(raw_seq)
        if is_malformed:
            logger.warning("Malformed Binance {} update ID rejected | symbol={} | raw={}", label, symbol, raw_seq)
            return False, None
        if seq_id is None:
            return True, None
        prev_id = store.get(symbol)
        if prev_id is not None and seq_id <= prev_id:
            logger.debug(
                "Ignoring stale Binance {} frame | symbol={} | id={} <= prev={}",
                label,
                symbol,
                seq_id,
                prev_id,
            )
            return False, seq_id
        store[symbol] = seq_id
        return True, seq_id

    def _overlay_bbo_on_book(
        self,
        symbol: str,
        bids: tuple[tuple[Any, Any], ...],
        asks: tuple[tuple[Any, Any], ...],
        quote: Quote,
        timestamp_ms: int,
    ) -> OrderBookSnapshot | None:
        overlaid_bids = (
            (quote.bid_price, quote.bid_volume),
            *(lvl for lvl in bids if lvl[0] < quote.bid_price),
        )
        overlaid_asks = (
            (quote.ask_price, quote.ask_volume),
            *(lvl for lvl in asks if lvl[0] > quote.ask_price),
        )
        try:
            return OrderBookSnapshot(
                exchange=ExchangeId.BINANCE,
                symbol=symbol,
                bids=overlaid_bids,
                asks=overlaid_asks,
                timestamp_ms=timestamp_ms,
            )
        except ModelValidationError:
            return None

    def _parse_depth20(self, payload: dict[str, Any], stream_name: str) -> ParsedWsMessage:
        raw_sym = payload.get("s") or (stream_name.split("@", 1)[0] if stream_name else None)
        if raw_sym:
            symbol = self.map_symbol(str(raw_sym))
        elif len(self._pairs) == 1:
            symbol = self._pairs[0]
        else:
            return ParsedWsMessage()

        raw_seq = payload.get("lastUpdateId")
        if raw_seq is None:
            raw_seq = payload.get("u")
        accepted, depth_seq_id = self._accept_seq_id(
            self._last_depth_update_id, symbol, raw_seq, label="depth20"
        )
        if not accepted:
            return ParsedWsMessage()

        bids = self._parse_decimal_levels(payload.get("bids") or [], descending=True)
        asks = self._parse_decimal_levels(payload.get("asks") or [], descending=False)
        if not bids or not asks:
            return ParsedWsMessage()

        timestamp_ms, has_server_ts = self._parse_server_timestamp_ms(payload.get("E"))
        bbo_seq_id = self._last_bbo_update_id.get(symbol)
        bbo_quote = self._last_quotes.get(symbol)
        if depth_seq_id is not None and bbo_seq_id is not None and depth_seq_id < bbo_seq_id:
            if (
                self._enable_realtime_bbo
                and bbo_quote is not None
                and bbo_quote.bid_volume > ZERO
                and bbo_quote.ask_volume > ZERO
            ):
                overlaid = self._overlay_bbo_on_book(
                    symbol, bids, asks, bbo_quote, max(timestamp_ms, bbo_quote.timestamp_ms)
                )
                if overlaid is not None:
                    self._last_orderbooks[symbol] = overlaid
                    return ParsedWsMessage(quote=bbo_quote, has_server_ts=has_server_ts)
            logger.debug(
                "Ignoring delayed Binance depth20 frame older than BBO | symbol={} | depth_id={} < bbo_id={}",
                symbol,
                depth_seq_id,
                bbo_seq_id,
            )
            return ParsedWsMessage()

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
            logger.warning("Crossed/locked Binance L2 orderbook rejected | symbol={} | err={}", symbol, exc)
            self._last_orderbooks.pop(symbol, None)
            self._last_quotes.pop(symbol, None)
            return ParsedWsMessage()

        self._last_orderbooks[symbol] = snapshot
        return ParsedWsMessage(quote=quote, has_server_ts=has_server_ts)

    def _parse_book_ticker(self, payload: dict[str, Any]) -> ParsedWsMessage:
        if any(field not in payload for field in ("b", "B", "a", "A", "s")):
            return ParsedWsMessage()

        symbol = self.map_symbol(str(payload["s"]))
        accepted, bbo_seq_id = self._accept_seq_id(
            self._last_bbo_update_id, symbol, payload.get("u"), label="bookTicker"
        )
        if not accepted:
            return ParsedWsMessage()

        bid_pair = self._parse_decimal_pair(payload["b"], payload["B"])
        ask_pair = self._parse_decimal_pair(payload["a"], payload["A"])
        if bid_pair is None or ask_pair is None:
            logger.warning("Invalid Binance BBO price/volume rejected | symbol={}", symbol)
            self._last_quotes.pop(symbol, None)
            return ParsedWsMessage()

        timestamp_ms, has_server_ts = self._parse_server_timestamp_ms(payload.get("E"))
        try:
            quote = Quote(
                exchange=ExchangeId.BINANCE,
                symbol=symbol,
                bid_price=bid_pair[0],
                bid_volume=bid_pair[1],
                ask_price=ask_pair[0],
                ask_volume=ask_pair[1],
                timestamp_ms=timestamp_ms,
            )
        except ModelValidationError as exc:
            logger.warning("Invalid/crossed Binance BBO rejected | symbol={} | err={}", symbol, exc)
            self._last_quotes.pop(symbol, None)
            return ParsedWsMessage()

        prev_depth_id = self._last_depth_update_id.get(symbol)
        if (
            self._enable_realtime_bbo
            and symbol in self._last_orderbooks
            and quote.bid_volume > ZERO
            and quote.ask_volume > ZERO
            and (bbo_seq_id is None or prev_depth_id is None or bbo_seq_id >= prev_depth_id)
        ):
            cached = self._last_orderbooks[symbol]
            overlaid = self._overlay_bbo_on_book(symbol, cached.bids, cached.asks, quote, timestamp_ms)
            if overlaid is not None:
                self._last_orderbooks[symbol] = overlaid
            else:
                self._last_orderbooks.pop(symbol, None)

        return ParsedWsMessage(quote=quote, has_server_ts=has_server_ts)

    def _parse_frame(self, raw_message: str | bytes) -> ParsedWsMessage:
        raw_payload = self._parse_json_object(raw_message)
        if raw_payload is None:
            return ParsedWsMessage()

        stream_name = str(raw_payload.get("stream", ""))
        payload: dict[str, Any] = (
            raw_payload["data"]
            if "data" in raw_payload and isinstance(raw_payload["data"], dict)
            else raw_payload
        )
        if "bids" in payload and "asks" in payload:
            return self._parse_depth20(payload, stream_name)
        return self._parse_book_ticker(payload)
