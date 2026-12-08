"""Redis Streams adapter for the MessageBus port."""

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from decimal import Decimal
import json
from typing import Any

from loguru import logger
import redis.asyncio as aioredis
from redis.exceptions import RedisError

from arb_bot.core.errors import DomainError
from arb_bot.core.exchange_rules import (
    DEFAULT_STEP_SIZE,
    DEFAULT_TICK_SIZE,
    CoinNetworkInfo,
    CoinTransferRules,
    SymbolTradingRules,
)
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.models import ExchangeTelemetry, OrderBookSnapshot, Quote
from arb_bot.core.types import ExchangeId


def serialize_symbol_rules(rules: SymbolTradingRules) -> dict[str, object]:
    """Convert `SymbolTradingRules` into a JSON-safe dict preserving Decimal strings."""
    return {
        "exchange": rules.exchange.value,
        "symbol": rules.symbol,
        "status": rules.status,
        "tick_size": str(rules.tick_size),
        "step_size": str(rules.step_size),
        "quote_precision": str(rules.quote_precision),
        "min_qty": str(rules.min_qty),
        "max_qty": str(rules.max_qty) if rules.max_qty is not None else None,
        "min_notional": str(rules.min_notional),
        "max_notional": str(rules.max_notional) if rules.max_notional is not None else None,
        "updated_at_ms": rules.updated_at_ms,
    }


def deserialize_symbol_rules(payload: Mapping[str, object]) -> SymbolTradingRules:
    """Reconstruct `SymbolTradingRules` from JSON-deserialized mapping."""
    max_qty_raw = payload.get("max_qty")
    max_notional_raw = payload.get("max_notional")
    return SymbolTradingRules(
        exchange=ExchangeId.parse(str(payload["exchange"])),
        symbol=str(payload["symbol"]).upper(),
        status=str(payload.get("status", "TRADING")),
        tick_size=Decimal(str(payload.get("tick_size", DEFAULT_TICK_SIZE))),
        step_size=Decimal(str(payload.get("step_size", DEFAULT_STEP_SIZE))),
        quote_precision=Decimal(str(payload.get("quote_precision", DEFAULT_STEP_SIZE))),
        min_qty=Decimal(str(payload.get("min_qty", "0"))),
        max_qty=Decimal(str(max_qty_raw)) if max_qty_raw is not None else None,
        min_notional=Decimal(str(payload.get("min_notional", "0"))),
        max_notional=Decimal(str(max_notional_raw)) if max_notional_raw is not None else None,
        updated_at_ms=int(str(payload.get("updated_at_ms", 0))),
    )


def serialize_wallet_rules(rules: CoinTransferRules) -> dict[str, object]:
    """Convert `CoinTransferRules` into a JSON-safe dict preserving Decimal strings."""
    return {
        "exchange": rules.exchange.value,
        "asset": rules.asset,
        "deposit_enabled": rules.deposit_enabled,
        "withdraw_enabled": rules.withdraw_enabled,
        "withdraw_status_known": rules.withdraw_status_known,
        "updated_at_ms": rules.updated_at_ms,
        "networks": [
            {
                "network": net.network,
                "deposit_enabled": net.deposit_enabled,
                "withdraw_enabled": net.withdraw_enabled,
                "withdraw_fee": str(net.withdraw_fee),
                "min_withdraw": str(net.min_withdraw),
                "min_confirm": net.min_confirm,
            }
            for net in rules.networks
        ],
    }


def deserialize_wallet_rules(payload: Mapping[str, object]) -> CoinTransferRules:
    """Reconstruct `CoinTransferRules` from JSON-deserialized mapping."""
    raw_nets = payload.get("networks")
    networks: list[CoinNetworkInfo] = []
    if isinstance(raw_nets, Sequence) and not isinstance(raw_nets, (str, bytes)):
        for item in raw_nets:
            if not isinstance(item, Mapping):
                continue
            networks.append(
                CoinNetworkInfo(
                    network=str(item.get("network", "")),
                    deposit_enabled=bool(item.get("deposit_enabled", True)),
                    withdraw_enabled=bool(item.get("withdraw_enabled", True)),
                    withdraw_fee=Decimal(str(item.get("withdraw_fee", "0"))),
                    min_withdraw=Decimal(str(item.get("min_withdraw", "0"))),
                    min_confirm=int(str(item.get("min_confirm", 1))),
                )
            )
    return CoinTransferRules(
        exchange=ExchangeId.parse(str(payload["exchange"])),
        asset=str(payload["asset"]).upper(),
        deposit_enabled=bool(payload.get("deposit_enabled", True)),
        withdraw_enabled=bool(payload.get("withdraw_enabled", True)),
        withdraw_status_known=bool(payload.get("withdraw_status_known", True)),
        updated_at_ms=int(str(payload.get("updated_at_ms", 0))),
        networks=tuple(networks),
    )


def serialize_telemetry(telemetry: ExchangeTelemetry) -> dict[str, Any]:
    """Convert `ExchangeTelemetry` into a JSON-safe dict."""
    return {
        "exchange": telemetry.exchange.value,
        "network_rtt_ms": telemetry.network_rtt_ms,
        "feed_delay_ms": telemetry.feed_delay_ms,
        "rest_rtt_ms": telemetry.rest_rtt_ms,
        "rest_rtt_samples": list(telemetry.rest_rtt_samples),
        "clock_offset_ms": telemetry.clock_offset_ms,
        "healthy": telemetry.healthy,
        "unhealthy_reason": telemetry.unhealthy_reason,
        "updated_at_ms": telemetry.updated_at_ms,
        "rest_updated_at_ms": telemetry.rest_updated_at_ms,
    }


def deserialize_telemetry(payload: Mapping[str, Any]) -> ExchangeTelemetry:
    """Reconstruct `ExchangeTelemetry` from JSON-deserialized mapping."""
    raw_samples = payload.get("rest_rtt_samples")
    samples: tuple[int, ...] = ()
    if isinstance(raw_samples, list):
        samples = tuple(
            int(s)
            for s in raw_samples
            if not isinstance(s, bool) and isinstance(s, (int, str))
        )
    net_rtt = payload.get("network_rtt_ms")
    feed_delay = payload.get("feed_delay_ms")
    rest_rtt = payload.get("rest_rtt_ms")
    clock_off = payload.get("clock_offset_ms")
    updated_raw = payload.get("updated_at_ms")
    rest_updated_raw = payload.get("rest_updated_at_ms")
    healthy_raw = payload.get("healthy", True)
    unhealthy_reason = payload.get("unhealthy_reason")
    return ExchangeTelemetry(
        exchange=ExchangeId.parse(str(payload["exchange"])),
        network_rtt_ms=int(net_rtt) if net_rtt is not None and not isinstance(net_rtt, bool) else None,
        feed_delay_ms=int(feed_delay) if feed_delay is not None and not isinstance(feed_delay, bool) else None,
        rest_rtt_ms=int(rest_rtt) if rest_rtt is not None and not isinstance(rest_rtt, bool) else None,
        rest_rtt_samples=samples,
        clock_offset_ms=int(clock_off) if clock_off is not None and not isinstance(clock_off, bool) else None,
        healthy=bool(healthy_raw) if healthy_raw is not None else True,
        unhealthy_reason=str(unhealthy_reason) if unhealthy_reason is not None else None,
        updated_at_ms=int(updated_raw) if updated_raw is not None and not isinstance(updated_raw, bool) else 0,
        rest_updated_at_ms=(
            int(rest_updated_raw)
            if rest_updated_raw is not None and not isinstance(rest_updated_raw, bool)
            else None
        ),
    )


_PARSE_ERRORS = (json.JSONDecodeError, UnicodeDecodeError, ValueError, KeyError, TypeError, DomainError)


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

    @property
    def supports_live_telemetry(self) -> bool:
        return True

    @property
    def supports_live_wallet_metadata(self) -> bool:
        return True

    @staticmethod
    def serialize_quote(quote: Quote) -> str:
        """Serialize a Quote to JSON with Decimal fields encoded as strings."""
        payload: dict[str, Any] = {
            "exchange": quote.exchange.value,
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
        """Deserialize JSON payload back into a validated Quote."""
        if isinstance(raw_json, bytes):
            raw_json = raw_json.decode("utf-8")
        data = json.loads(raw_json)
        if not isinstance(data, dict):
            raise ValueError("Quote JSON payload must be an object.")
        return Quote(
            exchange=ExchangeId.parse(data["exchange"]),
            symbol=data["symbol"],
            bid_price=data["bid_price"],
            bid_volume=data["bid_volume"],
            ask_price=data["ask_price"],
            ask_volume=data["ask_volume"],
            timestamp_ms=data["timestamp_ms"],
        )

    @staticmethod
    def serialize_orderbook(orderbook: OrderBookSnapshot) -> str:
        """Serialize an OrderBookSnapshot to JSON with Decimal levels encoded as strings."""
        payload: dict[str, Any] = {
            "exchange": orderbook.exchange.value,
            "symbol": orderbook.symbol,
            "bids": [[str(p), str(v)] for p, v in orderbook.bids],
            "asks": [[str(p), str(v)] for p, v in orderbook.asks],
            "timestamp_ms": orderbook.timestamp_ms,
        }
        return json.dumps(payload)

    @staticmethod
    def deserialize_orderbook(raw_json: str | bytes) -> OrderBookSnapshot:
        """Deserialize JSON payload back into a validated OrderBookSnapshot."""
        if isinstance(raw_json, bytes):
            raw_json = raw_json.decode("utf-8")
        data = json.loads(raw_json)
        if not isinstance(data, dict):
            raise ValueError("OrderBookSnapshot JSON payload must be an object.")
        raw_bids = data.get("bids", [])
        raw_asks = data.get("asks", [])
        if not isinstance(raw_bids, list) or not isinstance(raw_asks, list):
            raise ValueError("OrderBookSnapshot bids/asks must be lists.")
        return OrderBookSnapshot(
            exchange=ExchangeId.parse(data["exchange"]),
            symbol=data["symbol"],
            bids=tuple((lvl[0], lvl[1]) for lvl in raw_bids),
            asks=tuple((lvl[0], lvl[1]) for lvl in raw_asks),
            timestamp_ms=data["timestamp_ms"],
        )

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
            except _PARSE_ERRORS as exc:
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

        latest_by_key: dict[tuple[str, ExchangeId], tuple[Quote, OrderBookSnapshot | None]] = {}
        for message_id, fields in entries:
            try:
                parsed = self._parse_stream_fields(fields)
            except _PARSE_ERRORS as exc:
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
                    except _PARSE_ERRORS as exc:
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

    async def publish_exchange_telemetry(self, telemetry: ExchangeTelemetry) -> None:
        """Publish typed exchange telemetry into Redis hash."""
        await self._client.hset(
            self._latency_hash,
            telemetry.exchange.value,
            json.dumps(serialize_telemetry(telemetry)),
        )

    async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
        """Fetch latest typed per-exchange telemetry from Redis hash."""
        raw_map = await self._client.hgetall(self._latency_hash)
        parsed: dict[ExchangeId, ExchangeTelemetry] = {}
        if not raw_map:
            return parsed
        for ex_raw, val_raw in raw_map.items():
            ex_str = ex_raw.decode("utf-8") if isinstance(ex_raw, bytes) else str(ex_raw)
            val_str = val_raw.decode("utf-8") if isinstance(val_raw, bytes) else str(val_raw)
            try:
                data = json.loads(val_str)
                if isinstance(data, dict):
                    data.setdefault("exchange", ex_str)
                    telem = deserialize_telemetry(data)
                    parsed[telem.exchange] = telem
            except _PARSE_ERRORS as exc:
                logger.debug("Skipping malformed latency telemetry for {}: {}", ex_str, exc)
                continue
        return parsed

    async def publish_exchange_rules(self, rules: Sequence[SymbolTradingRules]) -> None:
        """Publish per-(exchange, symbol) trading filters into Redis hash."""
        if not rules:
            return
        mapping = {
            f"{r.exchange.value}:{r.symbol.upper()}": json.dumps(serialize_symbol_rules(r))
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
            except _PARSE_ERRORS as exc:
                logger.debug("Skipping malformed exchange rule {}: {}", key_str, exc)
        return parsed

    async def publish_wallet_statuses(self, statuses: Sequence[CoinTransferRules]) -> None:
        """Publish per-(exchange, asset) deposit/withdrawal statuses into Redis hash."""
        if not statuses:
            return
        mapping = {
            f"{s.exchange.value}:{s.asset.upper()}": json.dumps(serialize_wallet_rules(s))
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
            except _PARSE_ERRORS as exc:
                logger.debug("Skipping malformed wallet status {}: {}", key_str, exc)
        return parsed

    async def clear_stream(self) -> int:
        """Delete the Redis stream to clear all queued market quote events."""
        deleted = await self._client.delete(self._stream)
        return int(deleted)

    async def close(self) -> None:
        """Close the underlying Redis client connection."""
        await self._client.aclose()
