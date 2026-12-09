"""Binance Spot WebSocket adapter for the ExchangeFeed port."""

import asyncio
import json
from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from typing import Any, Literal

from loguru import logger
from websockets.asyncio.client import ClientConnection

from arb_bot.adapters.exchanges.base_ws import BaseWebSocketFeed, ParsedWsMessage
from arb_bot.core.errors import ModelValidationError
from arb_bot.core.models import OrderBookSnapshot, Quote
from arb_bot.core.types import ZERO, ExchangeId

SUPPORTED_STREAM_TYPES = frozenset({"bookTicker", "depth20"})


class BinanceFeed(BaseWebSocketFeed):
    """Async WebSocket feed for Binance Spot bookTicker or depth20 L2 streams."""

    BASE_WS_URL = "wss://stream.binance.com:9443/ws"

    def __init__(
        self,
        pairs: list[str],
        ws_base_url: str = BASE_WS_URL,
        initial_backoff_s: int = 1,
        max_backoff_s: int = 60,
        stream_type: Literal["bookTicker", "depth20"] = "bookTicker",
        depth_update_ms: int = 100,
        enable_realtime_bbo: bool = False,
        quote_refresh_interval_ms: int = 0,
        max_ws_rtt_ms: int = 1500,
        rtt_probe_interval_s: int = 5,
        rtt_probe_timeout_s: int = 5,
        liveness_timeout_ms: int = 5000,
        clock_offset_provider: Callable[[ExchangeId], int | None] | None = None,
    ) -> None:
        if stream_type not in SUPPORTED_STREAM_TYPES:
            raise ValueError(
                f"Unsupported Binance stream_type '{stream_type}'; "
                f"expected one of {sorted(SUPPORTED_STREAM_TYPES)}."
            )
        super().__init__(
            exchange=ExchangeId.BINANCE,
            pairs=pairs,
            initial_backoff_s=initial_backoff_s,
            max_backoff_s=max_backoff_s,
            quote_refresh_interval_ms=quote_refresh_interval_ms,
            max_ws_rtt_ms=max_ws_rtt_ms,
            liveness_timeout_ms=liveness_timeout_ms,
            clock_offset_provider=clock_offset_provider,
        )
        self._ws_base_url = ws_base_url.rstrip("/")
        self._stream_type = stream_type
        self._depth_update_ms = depth_update_ms
        self._enable_realtime_bbo = bool(enable_realtime_bbo) and stream_type == "depth20"
        self._rtt_probe_interval_s = rtt_probe_interval_s
        self._rtt_probe_timeout_s = rtt_probe_timeout_s

        if stream_type == "depth20":
            suffix = f"@depth20@{depth_update_ms}ms" if depth_update_ms > 0 else "@depth20"
            self._streams = [f"{pair.replace('/', '').lower()}{suffix}" for pair in pairs]
            if self._enable_realtime_bbo:
                self._streams.extend(
                    f"{pair.replace('/', '').lower()}@bookTicker" for pair in pairs
                )
        else:
            self._streams = [f"{pair.replace('/', '').lower()}@bookTicker" for pair in pairs]

    def build_ws_url(self) -> str:
        """Build WebSocket URL for bookTicker or combined L2 depth20 streams."""
        if self._stream_type != "depth20":
            return f"{self._ws_base_url}/{self._streams[0]}"
        base = self._ws_base_url
        if base.endswith("/ws"):
            base = base[:-3]
        elif base.endswith("/stream"):
            base = base[:-7]
        return f"{base}/stream?streams={'/'.join(self._streams)}"

    def _build_connect_url(self) -> str:
        return self.build_ws_url()

    async def _on_connected(self, ws: ClientConnection) -> None:
        if self._stream_type != "depth20" and len(self._streams) > 1:
            subscribe_msg = {"method": "SUBSCRIBE", "params": self._streams[1:], "id": 1}
            await ws.send(json.dumps(subscribe_msg))
            logger.info("Subscribed to additional Binance streams: {}", self._streams[1:])

    def _create_keepalive_task(self, ws: ClientConnection) -> asyncio.Task[None]:
        return asyncio.create_task(
            self._run_ws_ping_probe_loop(
                ws,
                interval_s=self._rtt_probe_interval_s,
                timeout_s=self._rtt_probe_timeout_s,
            ),
            name="binance-ws-rtt-probe",
        )

    def _parse_depth20(
        self,
        payload: dict[str, Any],
        stream_name: str,
    ) -> ParsedWsMessage:
        raw_sym = payload.get("s") or (stream_name.split("@", 1)[0] if stream_name else None)
        if raw_sym:
            symbol = self.map_symbol(str(raw_sym))
        elif len(self._pairs) == 1:
            symbol = self._pairs[0]
        else:
            return ParsedWsMessage()

        bids = self._parse_decimal_levels(payload.get("bids") or [], descending=True)
        asks = self._parse_decimal_levels(payload.get("asks") or [], descending=False)
        if not bids or not asks:
            return ParsedWsMessage()

        timestamp_ms, has_server_ts = self._parse_server_timestamp_ms(payload.get("E"))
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
            return ParsedWsMessage()

        self._last_orderbooks[symbol] = snapshot
        return ParsedWsMessage(quote=quote, has_server_ts=has_server_ts)

    def _parse_book_ticker(self, payload: dict[str, Any]) -> ParsedWsMessage:
        if any(field not in payload for field in ("b", "B", "a", "A", "s")):
            return ParsedWsMessage()

        symbol = self.map_symbol(str(payload["s"]))
        timestamp_ms, has_server_ts = self._parse_server_timestamp_ms(payload.get("E"))
        try:
            quote = Quote(
                exchange=ExchangeId.BINANCE,
                symbol=symbol,
                bid_price=Decimal(str(payload["b"])),
                bid_volume=Decimal(str(payload["B"])),
                ask_price=Decimal(str(payload["a"])),
                ask_volume=Decimal(str(payload["A"])),
                timestamp_ms=timestamp_ms,
            )
        except (ModelValidationError, KeyError, TypeError, ValueError, InvalidOperation) as exc:
            logger.warning(
                "Invalid/crossed Binance BBO rejected | symbol={} | err={}",
                symbol,
                exc,
            )
            self._last_quotes.pop(symbol, None)
            return ParsedWsMessage()

        if (
            self._enable_realtime_bbo
            and symbol in self._last_orderbooks
            and quote.bid_volume > ZERO
            and quote.ask_volume > ZERO
        ):
            cached_book = self._last_orderbooks[symbol]
            overlaid_bids = (
                (quote.bid_price, quote.bid_volume),
                *(lvl for lvl in cached_book.bids if lvl[0] < quote.bid_price),
            )
            overlaid_asks = (
                (quote.ask_price, quote.ask_volume),
                *(lvl for lvl in cached_book.asks if lvl[0] > quote.ask_price),
            )
            self._last_orderbooks[symbol] = OrderBookSnapshot(
                exchange=ExchangeId.BINANCE,
                symbol=symbol,
                bids=overlaid_bids,
                asks=overlaid_asks,
                timestamp_ms=timestamp_ms,
            )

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
