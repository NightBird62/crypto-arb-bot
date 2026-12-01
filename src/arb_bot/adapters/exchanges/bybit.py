"""Bybit Spot v5 WebSocket adapter for the ExchangeFeed port."""

import asyncio
from collections.abc import AsyncIterator
from decimal import Decimal
import json
import time
from typing import Any

from loguru import logger
import websockets
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import WebSocketException

from arb_bot.core.interfaces import ExchangeFeed
from arb_bot.core.models import Quote


class BybitFeed(ExchangeFeed):
    """Async WebSocket feed for Bybit v5 Spot orderbook.1 streams."""

    BASE_WS_URL = "wss://stream.bybit.com/v5/public/spot"

    def __init__(
        self,
        pairs: list[str],
        ws_url: str = BASE_WS_URL,
        ping_interval_s: int = 20,
        initial_backoff_s: int = 1,
        max_backoff_s: int = 60,
    ) -> None:
        if not pairs:
            raise ValueError("BybitFeed requires at least one trading pair.")

        self._pairs = pairs
        self._ws_url = ws_url
        self._ping_interval_s = ping_interval_s
        self._initial_backoff_s = initial_backoff_s
        self._max_backoff_s = max_backoff_s

        self._symbol_map: dict[str, str] = {
            pair.replace("/", "").upper(): pair for pair in pairs
        }
        self._topics: list[str] = [
            f"orderbook.1.{pair.replace('/', '').upper()}" for pair in pairs
        ]

        self._ws: ClientConnection | None = None
        self._ping_task: asyncio.Task[None] | None = None
        self._running = False
        self._book_state: dict[str, dict[str, tuple[Decimal, Decimal]]] = {}

    def map_symbol(self, exchange_symbol: str) -> str:
        """Map Bybit symbol (e.g. SOLUSDT) to normalized pair (e.g. SOL/USDT)."""
        normalized = exchange_symbol.upper()
        if normalized in self._symbol_map:
            return self._symbol_map[normalized]
        if normalized.endswith("USDT") and len(normalized) > 4:
            return f"{normalized[:-4]}/USDT"
        return normalized

    async def _ping_loop(self, ws: ClientConnection) -> None:
        """Send application-level ping every 20 seconds to keep the Bybit stream alive."""
        ping_payload = json.dumps({"op": "ping"})
        while self._running:
            await asyncio.sleep(self._ping_interval_s)
            if not self._running:
                break
            await ws.send(ping_payload)
            logger.debug("Sent Bybit WebSocket ping")

    def parse_message(self, raw_message: str | bytes) -> Quote | None:
        """Parse a Bybit orderbook.1 JSON payload into a normalized Quote."""
        if isinstance(raw_message, bytes):
            raw_message = raw_message.decode("utf-8")

        payload: dict[str, Any] = json.loads(raw_message)

        # Ignore pong and subscription confirmation frames
        op = payload.get("op")
        if op in {"pong", "subscribe"} or payload.get("ret_msg") == "pong":
            return None

        topic = str(payload.get("topic", ""))
        if not topic.startswith("orderbook.1."):
            return None

        data = payload.get("data")
        if not isinstance(data, dict) or "s" not in data:
            return None

        raw_symbol = str(data["s"]).upper()
        symbol = self.map_symbol(raw_symbol)
        state = self._book_state.setdefault(raw_symbol, {})

        updated = False
        bids = data.get("b") or []
        if bids:
            bid_price = Decimal(str(bids[0][0]))
            bid_vol = Decimal(str(bids[0][1]))
            if bid_vol > Decimal("0"):
                state["bid"] = (bid_price, bid_vol)
                updated = True
            else:
                state.pop("bid", None)

        asks = data.get("a") or []
        if asks:
            ask_price = Decimal(str(asks[0][0]))
            ask_vol = Decimal(str(asks[0][1]))
            if ask_vol > Decimal("0"):
                state["ask"] = (ask_price, ask_vol)
                updated = True
            else:
                state.pop("ask", None)

        if not updated or "bid" not in state or "ask" not in state:
            return None

        bid_price, bid_volume = state["bid"]
        ask_price, ask_volume = state["ask"]
        timestamp_ms = (
            int(payload["ts"])
            if "ts" in payload and payload["ts"] is not None
            else time.time_ns() // 1_000_000
        )

        return Quote(
            exchange="bybit",
            symbol=symbol,
            bid_price=bid_price,
            bid_volume=bid_volume,
            ask_price=ask_price,
            ask_volume=ask_volume,
            timestamp_ms=timestamp_ms,
        )

    async def connect(self) -> None:
        """Establish connection to Bybit v5 public spot WebSocket and subscribe."""
        if self._ws is not None:
            return

        self._book_state.clear()
        self._ws = await websockets.connect(
            self._ws_url,
            ping_interval=None,
            ping_timeout=None,
        )
        logger.info("Connected to Bybit WebSocket: {}", self._ws_url)

        subscribe_msg = {"op": "subscribe", "args": self._topics}
        await self._ws.send(json.dumps(subscribe_msg))
        logger.info("Subscribed to Bybit topics: {}", self._topics)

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
            except Exception as exc:
                logger.debug("Bybit ping task ended with error: {}", exc)
            finally:
                self._ping_task = None

        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception as exc:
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

        while self._running:
            try:
                await self.connect()
                assert self._ws is not None
                backoff_s = self._initial_backoff_s

                async for raw_message in self._ws:
                    if not self._running:
                        break
                    try:
                        quote = self.parse_message(raw_message)
                    except Exception as exc:
                        logger.warning(
                            "Failed to parse Bybit message: {} | error={}",
                            raw_message,
                            exc,
                        )
                        continue
                    if quote is not None:
                        yield quote

            except asyncio.CancelledError:
                logger.info("BybitFeed stream cancelled")
                raise
            except (WebSocketException, OSError, TimeoutError) as exc:
                if not self._running:
                    break
                logger.warning(
                    "Bybit WebSocket error: {}. Reconnecting in {}s...",
                    exc,
                    backoff_s,
                )
            finally:
                await self._cleanup_connection()

            if self._running:
                await asyncio.sleep(backoff_s)
                backoff_s = min(backoff_s * 2, self._max_backoff_s)
