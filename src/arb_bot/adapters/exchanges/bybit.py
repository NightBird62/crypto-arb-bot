"""Bybit Spot v5 WebSocket adapter for orderbook.50 L2 streams."""

import asyncio
import json
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from loguru import logger
from websockets.asyncio.client import ClientConnection

from arb_bot.adapters.exchanges.base_ws import BaseWebSocketFeed, ParsedWsMessage
from arb_bot.core.errors import ModelValidationError
from arb_bot.core.models import OrderBookLevel, OrderBookSnapshot, Quote
from arb_bot.core.types import ZERO, ExchangeId

MAX_L2_CACHE_LEVELS = 200


class BybitFeed(BaseWebSocketFeed):
    """Async WebSocket feed for Bybit v5 Spot orderbook.50 snapshot+delta streams."""

    BASE_WS_URL = "wss://stream.bybit.com/v5/public/spot"

    def __init__(
        self,
        pairs: list[str],
        ws_url: str = BASE_WS_URL,
        ping_interval_s: int = 10,
        ping_timeout_s: int = 5,
        initial_backoff_s: int = 1,
        max_backoff_s: int = 60,
        max_ws_rtt_ms: int = 1500,
        clock_offset_provider: Callable[[ExchangeId], int | None] | None = None,
        resync_timeout_ms: int = 10_000,
    ) -> None:
        super().__init__(
            exchange=ExchangeId.BYBIT,
            pairs=pairs,
            initial_backoff_s=initial_backoff_s,
            max_backoff_s=max_backoff_s,
            max_ws_rtt_ms=max_ws_rtt_ms,
            liveness_timeout_ms=(ping_interval_s + ping_timeout_s) * 1000,
            clock_offset_provider=clock_offset_provider,
        )
        self._ws_url = ws_url
        self._ping_interval_s = ping_interval_s
        self._ping_timeout_s = ping_timeout_s
        self._topics: list[str] = [
            f"orderbook.50.{pair.replace('/', '').upper()}" for pair in pairs
        ]

        self._l2_books: dict[str, dict[str, dict[Decimal, Decimal]]] = {}
        self._has_snapshot: set[str] = set()
        self._last_seq_u: dict[str, int] = {}
        self._resyncing_symbols: set[str] = set()
        self._resync_events: dict[str, asyncio.Event] = {}
        self._resync_tasks: set[asyncio.Task[None]] = set()
        self._resync_timeout_ms = max(500, resync_timeout_ms)

    def _build_connect_url(self) -> str:
        return self._ws_url

    def _reset_exchange_state(self) -> None:
        self._l2_books.clear()
        self._has_snapshot.clear()
        self._last_seq_u.clear()
        self._resyncing_symbols.clear()
        self._resync_events.clear()
        for task in list(self._resync_tasks):
            task.cancel()
        self._resync_tasks.clear()

    def _invalidate_symbol_book(self, raw_symbol: str, symbol: str) -> None:
        if raw_symbol in self._l2_books:
            self._l2_books[raw_symbol]["bids"].clear()
            self._l2_books[raw_symbol]["asks"].clear()
        self._has_snapshot.discard(raw_symbol)
        self._last_seq_u.pop(raw_symbol, None)
        self._last_orderbooks.pop(symbol, None)
        self._last_quotes.pop(symbol, None)

    async def _resync_symbol_topic(self, raw_symbol: str, symbol: str) -> None:
        """Attempt per-symbol unsubscribe + subscribe resync before falling back to full reconnect."""
        ws = self._ws
        if ws is None:
            self._resyncing_symbols.discard(raw_symbol)
            self._resync_events.pop(raw_symbol, None)
            self._mark_unhealthy(f"resync_no_ws({symbol})")
            return
        topic = f"orderbook.50.{raw_symbol}"
        snapshot_event = self._resync_events.setdefault(raw_symbol, asyncio.Event())
        try:
            await ws.send(json.dumps({"op": "unsubscribe", "args": [topic]}))
            await ws.send(json.dumps({"op": "subscribe", "args": [topic]}))
            logger.info("Triggered per-symbol Bybit resync | symbol={} | topic={}", symbol, topic)
        except Exception as exc:
            self._resyncing_symbols.discard(raw_symbol)
            self._resync_events.pop(raw_symbol, None)
            reason = f"resync_failed({symbol})"
            logger.warning("Bybit per-symbol resync failed ({}); closing WS: {}", reason, exc)
            self._mark_unhealthy(reason)
            await self._close_ws_quietly(ws, timeout=2.0)
            return

        try:
            await asyncio.wait_for(snapshot_event.wait(), timeout=self._resync_timeout_ms / 1000.0)
        except TimeoutError:
            self._resyncing_symbols.discard(raw_symbol)
            self._resync_events.pop(raw_symbol, None)
            if self._ws is ws and raw_symbol not in self._has_snapshot:
                reason = f"resync_timeout({symbol})"
                logger.warning(
                    "Bybit per-symbol resync timed out after {}ms ({}); closing WS",
                    self._resync_timeout_ms,
                    reason,
                )
                self._mark_unhealthy(reason)
                self._invalidate_cached_books()
                await self._close_ws_quietly(ws, timeout=2.0)
        except asyncio.CancelledError:
            self._resyncing_symbols.discard(raw_symbol)
            self._resync_events.pop(raw_symbol, None)
            raise

    def _schedule_symbol_resync(self, raw_symbol: str, symbol: str) -> bool:
        if self._ws is None or raw_symbol in self._resyncing_symbols:
            return False
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return False
        self._resyncing_symbols.add(raw_symbol)
        self._resync_events[raw_symbol] = asyncio.Event()
        task = loop.create_task(
            self._resync_symbol_topic(raw_symbol, symbol),
            name=f"bybit-resync-{raw_symbol}",
        )
        self._resync_tasks.add(task)
        task.add_done_callback(self._resync_tasks.discard)
        return True

    async def _on_connected(self, ws: ClientConnection) -> None:
        for idx in range(0, len(self._topics), 10):
            batch = self._topics[idx : idx + 10]
            await ws.send(json.dumps({"op": "subscribe", "args": batch}))
            logger.info("Subscribed to Bybit topics: {}", batch)

    def _create_keepalive_task(self, ws: ClientConnection) -> asyncio.Task[None]:
        return asyncio.create_task(
            self._run_app_ping_loop(
                ws,
                ping_payload=json.dumps({"op": "ping"}),
                interval_s=self._ping_interval_s,
                timeout_s=self._ping_timeout_s,
            ),
            name="bybit-ws-ping",
        )

    @classmethod
    def _apply_l2_levels(
        cls,
        l2_book: dict[str, dict[Decimal, Decimal]],
        side_key: str,
        levels: list[Any],
    ) -> bool:
        if not isinstance(levels, (list, tuple)) or not levels:
            return False
        side_map = l2_book.setdefault(side_key, {})
        updated = False
        for level in levels:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                continue
            parsed = cls._parse_decimal_pair(level[0], level[1])
            if parsed is None:
                continue
            price, volume = parsed
            if volume > ZERO:
                side_map[price] = volume
                updated = True
            elif price in side_map:
                side_map.pop(price, None)
                updated = True
        return updated

    def _handle_control_message(self, payload: dict[str, Any]) -> tuple[bool, ParsedWsMessage]:
        op = payload.get("op")
        if op == "subscribe":
            if payload.get("success") is False:
                reason = f"bybit_subscribe_failed({payload.get('ret_msg', 'rejected')})"
                logger.error("Bybit subscription failed ({}); reconnecting", payload)
                self._mark_unhealthy(reason)
                return True, ParsedWsMessage(reconnect_reason=reason)
            logger.info("Bybit subscription confirmed: {}", payload.get("ret_msg", "ok"))
            return True, ParsedWsMessage()
        if op in {"ping", "pong"} or payload.get("ret_msg") == "pong":
            return True, ParsedWsMessage(reconnect_reason=self._record_pong_rtt())
        return False, ParsedWsMessage()

    def _validate_delta_sequence(
        self,
        raw_symbol: str,
        symbol: str,
        seq_u: int | None,
        *,
        is_malformed_u: bool,
    ) -> tuple[bool, str | None]:
        if raw_symbol not in self._has_snapshot:
            logger.debug("Ignoring Bybit delta before initial snapshot for {}", symbol)
            return False, None

        prev_u = self._last_seq_u.get(raw_symbol)
        if is_malformed_u or (prev_u is not None and seq_u is None):
            reason = f"missing_or_malformed_seq({symbol}:prev_u={prev_u})"
            logger.warning("Bybit delta missing/malformed u ({}); reconnecting", reason)
            self._invalidate_symbol_book(raw_symbol, symbol)
            self._mark_unhealthy(reason)
            return False, reason

        if seq_u is None:
            return True, None

        if prev_u is not None:
            if seq_u <= prev_u:
                return False, None
            if seq_u > prev_u + 1:
                reason = f"sequence_gap({symbol}:{prev_u}->{seq_u})"
                self._invalidate_symbol_book(raw_symbol, symbol)
                if self._schedule_symbol_resync(raw_symbol, symbol):
                    logger.warning("Bybit sequence gap ({}); resyncing symbol", reason)
                    return False, None
                logger.warning("Bybit sequence gap ({}); reconnecting", reason)
                self._mark_unhealthy(reason)
                return False, reason

        self._last_seq_u[raw_symbol] = seq_u
        return True, None

    def _parse_frame(self, raw_message: str | bytes) -> ParsedWsMessage:
        payload = self._parse_json_object(raw_message)
        if payload is None:
            return ParsedWsMessage()

        handled, control_msg = self._handle_control_message(payload)
        if handled:
            return control_msg

        topic = str(payload.get("topic", ""))
        data = payload.get("data")
        if not topic.startswith("orderbook.50.") or not isinstance(data, dict):
            return ParsedWsMessage()

        raw_symbol_val = data.get("symbol") or data.get("s")
        if not raw_symbol_val:
            return ParsedWsMessage()

        raw_symbol = str(raw_symbol_val).upper()
        symbol = self.map_symbol(raw_symbol)
        msg_type = str(payload.get("type", "")).lower()
        seq_u, is_malformed_u = self._parse_sequence_id(data.get("u"))
        is_reset_snapshot = msg_type == "snapshot" or seq_u == 1

        if is_reset_snapshot:
            if is_malformed_u:
                return ParsedWsMessage()
            l2_book: dict[str, dict[Decimal, Decimal]] = {"bids": {}, "asks": {}}
            self._apply_l2_levels(l2_book, "bids", data.get("b") or [])
            self._apply_l2_levels(l2_book, "asks", data.get("a") or [])
            if not l2_book["bids"] or not l2_book["asks"]:
                return ParsedWsMessage()
            self._l2_books[raw_symbol] = l2_book
            self._has_snapshot.add(raw_symbol)
            self._resyncing_symbols.discard(raw_symbol)
            resync_ev = self._resync_events.pop(raw_symbol, None)
            if resync_ev is not None:
                resync_ev.set()
            if seq_u is not None:
                self._last_seq_u[raw_symbol] = seq_u
            else:
                self._last_seq_u.pop(raw_symbol, None)
        else:
            accepted, reconnect_reason = self._validate_delta_sequence(
                raw_symbol, symbol, seq_u, is_malformed_u=is_malformed_u
            )
            if not accepted:
                return ParsedWsMessage(reconnect_reason=reconnect_reason)
            l2_book = self._l2_books.setdefault(raw_symbol, {"bids": {}, "asks": {}})
            bid_upd = self._apply_l2_levels(l2_book, "bids", data.get("b") or [])
            ask_upd = self._apply_l2_levels(l2_book, "asks", data.get("a") or [])
            if not (bid_upd or ask_upd) or not l2_book["bids"] or not l2_book["asks"]:
                return ParsedWsMessage()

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

        timestamp_ms, has_server_ts = self._parse_server_timestamp_ms(payload.get("ts"))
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
            reason = f"crossed_l2_book({symbol}:{sorted_bids[0][0]}>={sorted_asks[0][0]})"
            logger.warning("Crossed Bybit L2 orderbook detected ({}); reconnecting", reason)
            self._invalidate_symbol_book(raw_symbol, symbol)
            self._mark_unhealthy(reason)
            return ParsedWsMessage(reconnect_reason=reason)

        self._last_orderbooks[symbol] = snapshot
        self._last_quotes[symbol] = quote
        return ParsedWsMessage(quote=quote, has_server_ts=has_server_ts)
