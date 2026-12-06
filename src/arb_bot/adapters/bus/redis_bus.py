"""Redis Streams adapter for the MessageBus port."""

import asyncio
from collections.abc import AsyncIterator, Sequence
import json
from typing import Any

from loguru import logger
import redis.asyncio as aioredis
from redis.exceptions import RedisError

from arb_bot.core.exchange_rules import (
    CoinTransferRules,
    SymbolTradingRules,
    deserialize_symbol_rules,
    deserialize_wallet_rules,
    serialize_symbol_rules,
    serialize_wallet_rules,
)
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.models import OrderBookSnapshot, Quote


class RedisBus(MessageBus):
    """Async Redis Streams implementation of the MessageBus interface."""

    def __init__(
        self,
        redis_url: str = "redis://localhost:6379/0",
        stream: str = "market:quotes",
        maxlen: int = 10000,
        block_ms: int = 1000,
        client: aioredis.Redis | None = None,
        latency_hash: str = "arb:exchange:latency",
        rules_hash: str = "arb:exchange:rules",
        wallet_hash: str = "arb:exchange:wallet_status",
    ) -> None:
        self._redis_url = redis_url
        self._stream = stream
        self._maxlen = maxlen
        self._block_ms = block_ms
        self._latency_hash = latency_hash
        self._rules_hash = rules_hash
        self._wallet_hash = wallet_hash
        self._client: aioredis.Redis = (
            client
            if client is not None
            else aioredis.from_url(
                redis_url,
                decode_responses=True,
                socket_connect_timeout=5.0,
                socket_timeout=max(5.0, (block_ms / 1000.0) + 5.0),
                health_check_interval=30,
            )
        )

    @staticmethod
    def serialize_quote(quote: Quote) -> str:
        """Serialize a Quote to JSON with Decimal fields encoded as strings."""
        payload: dict[str, Any] = {
            "exchange": quote.exchange,
            "symbol": quote.symbol,
            "bid_price": str(quote.bid_price),
            "bid_volume": str(quote.bid_volume),
            "ask_price": str(quote.ask_price),
            "ask_volume": str(quote.ask_volume),
            "timestamp_ms": quote.timestamp_ms,
        }
        return json.dumps(payload)

    @staticmethod
    def deserialize_quote(raw_json: str | bytes) -> Quote:
        """Deserialize JSON payload back into a Quote with finite Decimal fields."""
        if isinstance(raw_json, bytes):
            raw_json = raw_json.decode("utf-8")
        quote = Quote.model_validate_json(raw_json)
        if not (
            quote.bid_price.is_finite()
            and quote.bid_volume.is_finite()
            and quote.ask_price.is_finite()
            and quote.ask_volume.is_finite()
        ):
            raise ValueError("Quote contains non-finite Decimal values (NaN/Infinity).")
        return quote

    @staticmethod
    def serialize_orderbook(orderbook: OrderBookSnapshot) -> str:
        """Serialize an OrderBookSnapshot to JSON with Decimal levels encoded as strings."""
        payload: dict[str, Any] = {
            "exchange": orderbook.exchange,
            "symbol": orderbook.symbol,
            "bids": [[str(p), str(v)] for p, v in orderbook.bids],
            "asks": [[str(p), str(v)] for p, v in orderbook.asks],
            "timestamp_ms": orderbook.timestamp_ms,
        }
        return json.dumps(payload)

    @staticmethod
    def deserialize_orderbook(raw_json: str | bytes) -> OrderBookSnapshot:
        """Deserialize JSON payload back into an OrderBookSnapshot with finite Decimal levels."""
        if isinstance(raw_json, bytes):
            raw_json = raw_json.decode("utf-8")
        book = OrderBookSnapshot.model_validate_json(raw_json)
        if any(
            not (px.is_finite() and vol.is_finite())
            for side in (book.bids, book.asks)
            for px, vol in side
        ):
            raise ValueError("OrderBookSnapshot contains non-finite Decimal levels.")
        return book

    async def publish_quote(
        self,
        quote: Quote,
        *,
        orderbook: OrderBookSnapshot | None = None,
    ) -> None:
        """Publish a normalized quote event (and optional L2 orderbook) onto Redis."""
        fields: dict[str, str] = {"quote": self.serialize_quote(quote)}
        if orderbook is not None:
            fields["orderbook"] = self.serialize_orderbook(orderbook)
        await self._client.xadd(
            name=self._stream,
            fields=fields,
            maxlen=self._maxlen,
            approximate=True,
        )

    def _parse_stream_fields(
        self,
        fields: dict[Any, Any],
    ) -> tuple[Quote, OrderBookSnapshot | None] | None:
        raw_quote = fields.get("quote") or fields.get(b"quote")
        if raw_quote is None:
            return None
        quote = self.deserialize_quote(raw_quote)
        raw_book = fields.get("orderbook") or fields.get(b"orderbook")
        book: OrderBookSnapshot | None = None
        if raw_book is not None:
            try:
                book = self.deserialize_orderbook(raw_book)
            except Exception as exc:
                logger.debug("Skipping invalid cached L2 orderbook payload: {}", exc)
        return quote, book

    async def fetch_latest_market_events(
        self,
        count: int = 500,
    ) -> tuple[list[tuple[Quote, OrderBookSnapshot | None]], str | None]:
        """Fetch latest (Quote, OrderBookSnapshot?) per (symbol, exchange) from stream tail."""
        if count <= 0:
            return [], None

        entries = await self._client.xrevrange(self._stream, max="+", min="-", count=count)
        if not entries:
            return [], None

        latest_id_raw = entries[0][0]
        latest_id = (
            latest_id_raw.decode("utf-8")
            if isinstance(latest_id_raw, bytes)
            else str(latest_id_raw)
        )

        latest_by_key: dict[tuple[str, str], tuple[Quote, OrderBookSnapshot | None]] = {}
        for message_id, fields in entries:
            try:
                parsed = self._parse_stream_fields(fields)
            except Exception as exc:
                logger.warning("Skipping invalid cached Redis quote {}: {}", message_id, exc)
                continue
            if parsed is None:
                continue
            quote, book = parsed
            key = (quote.symbol, quote.exchange)
            if key not in latest_by_key:
                latest_by_key[key] = (quote, book)

        events = sorted(latest_by_key.values(), key=lambda item: item[0].timestamp_ms)
        return events, latest_id

    async def fetch_latest_quotes(
        self,
        count: int = 500,
    ) -> tuple[list[Quote], str | None]:
        """Fetch latest Quote per (symbol, exchange) from the tail of the stream."""
        events, latest_id = await self.fetch_latest_market_events(count=count)
        return [quote for quote, _ in events], latest_id

    async def subscribe_market_events(
        self,
        start_id: str = "$",
    ) -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
        """Yield (Quote, OrderBookSnapshot?) tuples asynchronously from Redis XREAD."""
        last_id = start_id
        backoff_s = 0.5
        while True:
            try:
                entries = await self._client.xread(
                    streams={self._stream: last_id},
                    count=100,
                    block=self._block_ms,
                )
                backoff_s = 0.5
            except asyncio.CancelledError:
                raise
            except (RedisError, OSError, TimeoutError) as exc:
                logger.warning(
                    "Redis XREAD error on stream '{}': {}. Retrying in {}s...",
                    self._stream,
                    exc,
                    backoff_s,
                )
                await asyncio.sleep(backoff_s)
                backoff_s = min(backoff_s * 2, 10.0)
                continue

            if not entries:
                continue

            for _stream_name, messages in entries:
                for message_id, fields in messages:
                    last_id = (
                        message_id.decode("utf-8")
                        if isinstance(message_id, bytes)
                        else message_id
                    )
                    try:
                        parsed = self._parse_stream_fields(fields)
                    except Exception as exc:
                        logger.warning(
                            "Skipping malformed Redis stream entry {}: {}",
                            last_id,
                            exc,
                        )
                        continue
                    if parsed is None:
                        logger.warning(
                            "Skipping Redis stream entry {} missing 'quote' field",
                            last_id,
                        )
                        continue
                    yield parsed

    async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
        """Yield Quote events asynchronously from the Redis stream using XREAD."""
        async for quote, _ in self.subscribe_market_events(start_id=start_id):
            yield quote

    async def publish_exchange_latency(
        self,
        exchange: str,
        metrics: dict[str, Any],
    ) -> None:
        """Publish live exchange latency telemetry into Redis hash."""
        await self._client.hset(self._latency_hash, exchange.lower(), json.dumps(metrics))

    async def fetch_exchange_latencies(self) -> dict[str, dict[str, Any]]:
        """Fetch latest per-exchange latency telemetry from Redis hash."""
        raw_map = await self._client.hgetall(self._latency_hash)
        parsed: dict[str, dict[str, Any]] = {}
        if not raw_map:
            return parsed
        for ex_raw, val_raw in raw_map.items():
            ex_key = ex_raw.decode("utf-8") if isinstance(ex_raw, bytes) else str(ex_raw)
            val_str = val_raw.decode("utf-8") if isinstance(val_raw, bytes) else str(val_raw)
            try:
                data = json.loads(val_str)
            except Exception as exc:
                logger.debug("Skipping malformed latency telemetry for {}: {}", ex_key, exc)
                continue
            if isinstance(data, dict):
                parsed[ex_key.lower()] = data
        return parsed

    async def publish_exchange_rules(self, rules: Sequence[SymbolTradingRules]) -> None:
        """Publish per-(exchange, symbol) trading filters into Redis hash."""
        if not rules:
            return
        mapping = {
            f"{r.exchange.lower()}:{r.symbol.upper()}": json.dumps(serialize_symbol_rules(r))
            for r in rules
        }
        await self._client.hset(self._rules_hash, mapping=mapping)

    async def fetch_exchange_rules(self) -> list[SymbolTradingRules]:
        """Fetch latest symbol trading filters from Redis hash."""
        raw_map = await self._client.hgetall(self._rules_hash)
        parsed: list[SymbolTradingRules] = []
        if not raw_map:
            return parsed
        for key_raw, val_raw in raw_map.items():
            key_str = key_raw.decode("utf-8") if isinstance(key_raw, bytes) else str(key_raw)
            val_str = val_raw.decode("utf-8") if isinstance(val_raw, bytes) else str(val_raw)
            try:
                payload = json.loads(val_str)
                if isinstance(payload, dict):
                    parsed.append(deserialize_symbol_rules(payload))
            except Exception as exc:
                logger.debug("Skipping malformed exchange rule {}: {}", key_str, exc)
        return parsed

    async def publish_wallet_statuses(self, statuses: Sequence[CoinTransferRules]) -> None:
        """Publish per-(exchange, asset) deposit/withdrawal statuses into Redis hash."""
        if not statuses:
            return
        mapping = {
            f"{s.exchange.lower()}:{s.asset.upper()}": json.dumps(serialize_wallet_rules(s))
            for s in statuses
        }
        await self._client.hset(self._wallet_hash, mapping=mapping)

    async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
        """Fetch latest deposit/withdrawal statuses from Redis hash."""
        raw_map = await self._client.hgetall(self._wallet_hash)
        parsed: list[CoinTransferRules] = []
        if not raw_map:
            return parsed
        for key_raw, val_raw in raw_map.items():
            key_str = key_raw.decode("utf-8") if isinstance(key_raw, bytes) else str(key_raw)
            val_str = val_raw.decode("utf-8") if isinstance(val_raw, bytes) else str(val_raw)
            try:
                payload = json.loads(val_str)
                if isinstance(payload, dict):
                    parsed.append(deserialize_wallet_rules(payload))
            except Exception as exc:
                logger.debug("Skipping malformed wallet status {}: {}", key_str, exc)
        return parsed

    async def clear_stream(self) -> int:
        """Delete the Redis stream to clear all queued market quote events."""
        deleted = await self._client.delete(self._stream)
        return int(deleted)

    async def close(self) -> None:
        """Close the underlying Redis client connection."""
        await self._client.aclose()
