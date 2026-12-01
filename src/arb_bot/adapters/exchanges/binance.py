"""Binance Spot WebSocket adapter for the ExchangeFeed port."""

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


class BinanceFeed(ExchangeFeed):
    """Async WebSocket feed for Binance Spot bookTicker streams."""

    BASE_WS_URL = "wss://stream.binance.com:9443/ws"

    def __init__(
        self,
        pairs: list[str],
        ws_base_url: str = BASE_WS_URL,
        initial_backoff_s: int = 1,
        max_backoff_s: int = 60,
    ) -> None:
        if not pairs:
            raise ValueError("BinanceFeed requires at least one trading pair.")

        self._pairs = pairs
        self._ws_base_url = ws_base_url.rstrip("/")
        self._initial_backoff_s = initial_backoff_s
        self._max_backoff_s = max_backoff_s

        self._symbol_map: dict[str, str] = {
            pair.replace("/", "").upper(): pair for pair in pairs
        }
        self._streams: list[str] = [
            f"{pair.replace('/', '').lower()}@bookTicker" for pair in pairs
        ]

        self._ws: ClientConnection | None = None
        self._running = False

    def build_ws_url(self) -> str:
        """Build the primary WebSocket URL for the first configured bookTicker stream."""
        return f"{self._ws_base_url}/{self._streams[0]}"

    def map_symbol(self, exchange_symbol: str) -> str:
        """Map Binance symbol (e.g. SOLUSDT) to normalized pair (e.g. SOL/USDT)."""
        normalized = exchange_symbol.upper()
        if normalized in self._symbol_map:
            return self._symbol_map[normalized]
        if normalized.endswith("USDT") and len(normalized) > 4:
            return f"{normalized[:-4]}/USDT"
        return normalized

    def parse_message(self, raw_message: str | bytes) -> Quote | None:
        """Parse a Binance bookTicker JSON payload into a normalized Quote."""
        if isinstance(raw_message, bytes):
            raw_message = raw_message.decode("utf-8")

        payload: dict[str, Any] = json.loads(raw_message)
        if "data" in payload and isinstance(payload["data"], dict):
            payload = payload["data"]

        # Ignore subscription ack messages (e.g. {"result": null, "id": 1})
        if "b" not in payload or "a" not in payload or "s" not in payload:
            return None

        symbol = self.map_symbol(str(payload["s"]))
        timestamp_ms = (
            int(payload["E"])
            if "E" in payload and payload["E"] is not None
            else time.time_ns() // 1_000_000
        )

        return Quote(
            exchange="binance",
            symbol=symbol,
            bid_price=Decimal(str(payload["b"])),
            bid_volume=Decimal(str(payload["B"])),
            ask_price=Decimal(str(payload["a"])),
            ask_volume=Decimal(str(payload["A"])),
            timestamp_ms=timestamp_ms,
        )

    async def connect(self) -> None:
        """Establish connection to Binance bookTicker WebSocket."""
        if self._ws is not None:
            return

        url = self.build_ws_url()
        self._ws = await websockets.connect(url, ping_interval=20, ping_timeout=20)
        logger.info("Connected to Binance WebSocket: {}", url)

        if len(self._streams) > 1:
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

    async def disconnect(self) -> None:
        """Gracefully close Binance WebSocket connection."""
        self._running = False
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception as exc:
                logger.warning("Error closing Binance WebSocket: {}", exc)
            finally:
                self._ws = None
            logger.info("Disconnected from Binance WebSocket")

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
                            "Failed to parse Binance message: {} | error={}",
                            raw_message,
                            exc,
                        )
                        continue
                    if quote is not None:
                        yield quote

            except asyncio.CancelledError:
                logger.info("BinanceFeed stream cancelled")
                raise
            except (WebSocketException, OSError, TimeoutError) as exc:
                if not self._running:
                    break
                logger.warning(
                    "Binance WebSocket error: {}. Reconnecting in {}s...",
                    exc,
                    backoff_s,
                )
            finally:
                if self._ws is not None:
                    try:
                        await self._ws.close()
                    except Exception:
                        pass
                    self._ws = None

            if self._running:
                await asyncio.sleep(backoff_s)
                backoff_s = min(backoff_s * 2, self._max_backoff_s)
