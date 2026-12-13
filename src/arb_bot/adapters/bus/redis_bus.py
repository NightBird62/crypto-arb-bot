"""Redis Streams adapter for the MessageBus port with Pydantic v2 wire validation."""

import asyncio
import json
import random
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from decimal import Decimal
from typing import Annotated, Any, TypeVar

import redis.asyncio as aioredis
from loguru import logger
from pydantic import BaseModel, BeforeValidator, ConfigDict, ValidationError
from redis.exceptions import RedisError, ResponseError

from arb_bot.adapters.exchanges._http_common import loads_decimal
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.errors import BusError, DomainError
from arb_bot.core.exchange_rules import (
    DEFAULT_STEP_SIZE,
    DEFAULT_TICK_SIZE,
    CoinNetworkInfo,
    CoinTransferRules,
    SymbolTradingRules,
)
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.models import ExchangeTelemetry, OrderBookSnapshot, Quote
from arb_bot.core.types import ZERO, ExchangeId, to_strict_decimal, to_strict_int


def _decode_str(raw: object) -> str:
    return raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)


def _wire_decimal(v: object) -> Decimal:
    return to_strict_decimal(v, "wire.decimal", require_finite=True)


def _wire_int(v: object) -> int:
    return to_strict_int(v, "wire.int")


def _wire_exchange(v: object) -> ExchangeId:
    return ExchangeId.parse(v if isinstance(v, ExchangeId) else str(v))


_WireDecimal = Annotated[Decimal, BeforeValidator(_wire_decimal)]
_WireInt = Annotated[int, BeforeValidator(_wire_int)]
_WireExchange = Annotated[ExchangeId, BeforeValidator(_wire_exchange)]
_T = TypeVar("_T")


class _WireModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="ignore", arbitrary_types_allowed=True)


class _QuotePayload(_WireModel):
    exchange: _WireExchange
    symbol: str
    bid_price: _WireDecimal
    bid_volume: _WireDecimal
    ask_price: _WireDecimal
    ask_volume: _WireDecimal
    timestamp_ms: _WireInt


class _OrderBookPayload(_WireModel):
    exchange: _WireExchange
    symbol: str
    bids: list[tuple[_WireDecimal, _WireDecimal]] = []
    asks: list[tuple[_WireDecimal, _WireDecimal]] = []
    timestamp_ms: _WireInt


class _SymbolRulesPayload(_WireModel):
    exchange: _WireExchange
    symbol: str
    status: str = "TRADING"
    tick_size: _WireDecimal = DEFAULT_TICK_SIZE
    step_size: _WireDecimal = DEFAULT_STEP_SIZE
    quote_precision: _WireDecimal = DEFAULT_STEP_SIZE
    min_qty: _WireDecimal = ZERO
    max_qty: _WireDecimal | None = None
    min_notional: _WireDecimal = ZERO
    max_notional: _WireDecimal | None = None
    updated_at_ms: _WireInt = 0


class _CoinNetworkPayload(_WireModel):
    network: str = ""
    deposit_enabled: bool = True
    withdraw_enabled: bool = True
    withdraw_fee: _WireDecimal = ZERO
    min_withdraw: _WireDecimal = ZERO
    min_confirm: _WireInt = 1


class _WalletRulesPayload(_WireModel):
    exchange: _WireExchange
    asset: str
    deposit_enabled: bool = True
    withdraw_enabled: bool = True
    withdraw_status_known: bool = True
    updated_at_ms: _WireInt = 0
    networks: list[_CoinNetworkPayload] = []


class _TelemetryPayload(_WireModel):
    exchange: _WireExchange
    network_rtt_ms: _WireInt | None = None
    feed_delay_ms: _WireInt | None = None
    rest_rtt_ms: _WireInt | None = None
    rest_rtt_samples: tuple[_WireInt, ...] = ()
    clock_offset_ms: _WireInt | None = None
    healthy: bool = True
    unhealthy_reason: str | None = None
    updated_at_ms: _WireInt = 0
    rest_updated_at_ms: _WireInt | None = None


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
    """Reconstruct `SymbolTradingRules` from JSON-deserialized mapping via Pydantic."""
    parsed = _SymbolRulesPayload.model_validate(payload)
    return SymbolTradingRules(
        exchange=parsed.exchange,
        symbol=parsed.symbol.upper(),
        status=parsed.status,
        tick_size=parsed.tick_size,
        step_size=parsed.step_size,
        quote_precision=parsed.quote_precision,
        min_qty=parsed.min_qty,
        max_qty=parsed.max_qty,
        min_notional=parsed.min_notional,
        max_notional=parsed.max_notional,
        updated_at_ms=parsed.updated_at_ms,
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
    """Reconstruct `CoinTransferRules` from JSON-deserialized mapping via Pydantic."""
    parsed = _WalletRulesPayload.model_validate(payload)
    return CoinTransferRules(
        exchange=parsed.exchange,
        asset=parsed.asset.upper(),
        deposit_enabled=parsed.deposit_enabled,
        withdraw_enabled=parsed.withdraw_enabled,
        withdraw_status_known=parsed.withdraw_status_known,
        updated_at_ms=parsed.updated_at_ms,
        networks=tuple(
            CoinNetworkInfo(
                network=net.network,
                deposit_enabled=net.deposit_enabled,
                withdraw_enabled=net.withdraw_enabled,
                withdraw_fee=net.withdraw_fee,
                min_withdraw=net.min_withdraw,
                min_confirm=net.min_confirm,
            )
            for net in parsed.networks
        ),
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
    """Reconstruct `ExchangeTelemetry` from JSON-deserialized mapping via Pydantic."""
    parsed = _TelemetryPayload.model_validate(payload)
    return ExchangeTelemetry(
        exchange=parsed.exchange,
        network_rtt_ms=parsed.network_rtt_ms,
        feed_delay_ms=parsed.feed_delay_ms,
        rest_rtt_ms=parsed.rest_rtt_ms,
        rest_rtt_samples=parsed.rest_rtt_samples,
        clock_offset_ms=parsed.clock_offset_ms,
        healthy=parsed.healthy,
        unhealthy_reason=parsed.unhealthy_reason,
        updated_at_ms=parsed.updated_at_ms,
        rest_updated_at_ms=parsed.rest_updated_at_ms,
    )


_PARSE_ERRORS = (
    json.JSONDecodeError,
    UnicodeDecodeError,
    ValidationError,
    ValueError,
    KeyError,
    TypeError,
    DomainError,
)


class RedisBus(MessageBus):
    """Async Redis Streams implementation of MessageBus with consumer groups, XACK, and backlog coalescing."""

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
        *,
        consumer_group: str | None = None,
        consumer_name: str = "engine-0",
        read_count: int = 100,
        coalesce_backlog: bool = True,
        max_event_age_ms: int | None = None,
        now_ms_fn: Callable[[], int] = clock_now_ms,
    ) -> None:
        if read_count <= 0:
            raise ValueError("read_count must be strictly positive.")
        if max_event_age_ms is not None and max_event_age_ms < 0:
            raise ValueError("max_event_age_ms must be non-negative.")

        self._redis_url = redis_url
        self._stream = stream
        self._maxlen = maxlen
        self._block_ms = block_ms
        self._latency_hash = latency_hash
        self._rules_hash = rules_hash
        self._wallet_hash = wallet_hash
        self._consumer_group = consumer_group.strip() if consumer_group else None
        self._consumer_name = consumer_name.strip() or "engine-0"
        self._read_count = read_count
        self._coalesce_backlog = bool(coalesce_backlog)
        self._max_event_age_ms = max_event_age_ms
        self._now_ms_fn = now_ms_fn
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

    @property
    def consumer_group(self) -> str | None:
        """Configured Redis Streams consumer group name, or None for direct XREAD mode."""
        return self._consumer_group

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
        parsed = _QuotePayload.model_validate_json(_decode_str(raw_json))
        return Quote(
            exchange=parsed.exchange,
            symbol=parsed.symbol,
            bid_price=parsed.bid_price,
            bid_volume=parsed.bid_volume,
            ask_price=parsed.ask_price,
            ask_volume=parsed.ask_volume,
            timestamp_ms=parsed.timestamp_ms,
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
        parsed = _OrderBookPayload.model_validate_json(_decode_str(raw_json))
        return OrderBookSnapshot(
            exchange=parsed.exchange,
            symbol=parsed.symbol,
            bids=tuple(parsed.bids),
            asks=tuple(parsed.asks),
            timestamp_ms=parsed.timestamp_ms,
        )

    @contextmanager
    def _wrap_redis_error(self, operation: str) -> Iterator[None]:
        try:
            yield
        except RedisError as exc:
            raise BusError(f"Redis {operation} failed: {exc}") from exc

    async def publish_quote(
        self,
        quote: Quote,
        *,
        orderbook: OrderBookSnapshot | None = None,
    ) -> None:
        """Publish a normalized quote event (and optional L2 orderbook) onto Redis."""
        fields: dict[Any, Any] = {"quote": self.serialize_quote(quote)}
        if orderbook is not None:
            fields["orderbook"] = self.serialize_orderbook(orderbook)
        with self._wrap_redis_error("xadd(publish_quote)"):
            await self._client.xadd(
                name=self._stream,
                fields=fields,
                maxlen=self._maxlen,
                approximate=True,
            )

    def _parse_stream_fields(
        self,
        fields: Mapping[Any, Any] | None,
    ) -> tuple[Quote, OrderBookSnapshot | None] | None:
        if not fields:
            return None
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

        with self._wrap_redis_error("xrevrange(fetch_latest_market_events)"):
            entries = await self._client.xrevrange(self._stream, max="+", min="-", count=count)
        if not entries:
            return [], None

        latest_id = _decode_str(entries[0][0])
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

    async def _drain_stale_pending_entries(self, group_name: str) -> None:
        """Acknowledge any leftover PEL entries for this consumer from a previous crashed session."""
        while True:
            pending_entries: Any = await self._client.xreadgroup(
                groupname=group_name,
                consumername=self._consumer_name,
                streams={self._stream: "0"},
                count=500,
            )
            if not pending_entries:
                return
            pel_ids: list[str] = [
                _decode_str(msg_id)
                for _sname, messages in pending_entries
                for msg_id, _fields in messages
            ]
            if not pel_ids:
                return
            await self._client.xack(self._stream, group_name, *pel_ids)
            logger.info(
                "Drained and XACKed {} stale pending entries from Redis group '{}'",
                len(pel_ids),
                group_name,
            )

    async def _ensure_consumer_group(self, group_name: str, start_id: str) -> None:
        """Idempotently initialize Redis consumer group, drain stale PEL, and align cursor."""
        group_id = "$" if start_id in ("$", ">") else start_id
        try:
            await self._client.xgroup_create(
                name=self._stream,
                groupname=group_name,
                id=group_id,
                mkstream=True,
            )
            logger.info(
                "Created Redis consumer group '{}' on stream '{}' (start_id={})",
                group_name,
                self._stream,
                group_id,
            )
            return
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc).upper():
                raise

        await self._drain_stale_pending_entries(group_name)
        if start_id not in (">", "0", "0-0"):
            try:
                await self._client.xgroup_setid(
                    name=self._stream,
                    groupname=group_name,
                    id=group_id,
                )
            except ResponseError as exc:
                logger.debug("Redis XGROUP SETID skipped on '{}': {}", self._stream, exc)

    def _extract_and_coalesce_batch(
        self,
        entries: Sequence[tuple[Any, Sequence[tuple[Any, Mapping[Any, Any] | None]]]],
    ) -> tuple[list[tuple[Quote, OrderBookSnapshot | None]], list[str], str | None]:
        """Parse batch entries, collect all IDs for XACK, and coalesce superseded stale ticks."""
        ack_ids: list[str] = []
        last_id: str | None = None
        parsed_events: list[tuple[Quote, OrderBookSnapshot | None]] = []

        for _stream_name, messages in entries:
            for message_id, fields in messages:
                msg_id_str = _decode_str(message_id)
                ack_ids.append(msg_id_str)
                last_id = msg_id_str
                try:
                    parsed = self._parse_stream_fields(fields)
                except _PARSE_ERRORS as exc:
                    logger.warning(
                        "Skipping malformed Redis stream entry {}: {}",
                        msg_id_str,
                        exc,
                    )
                    continue
                if parsed is None:
                    logger.warning(
                        "Skipping Redis stream entry {} missing 'quote' field",
                        msg_id_str,
                    )
                    continue
                parsed_events.append(parsed)

        if self._coalesce_backlog and len(parsed_events) > 1:
            # Collapse superseded ticks for the same (symbol, exchange), keeping chronological order
            # of each pair's newest tick in the batch.
            dedup: dict[tuple[str, ExchangeId], tuple[Quote, OrderBookSnapshot | None]] = {}
            for quote, book in parsed_events:
                key = (quote.symbol, quote.exchange)
                dedup.pop(key, None)
                dedup[key] = (quote, book)
            dropped = len(parsed_events) - len(dedup)
            if dropped > 0:
                logger.debug(
                    "Coalesced {} superseded ticks in Redis read batch (kept {})",
                    dropped,
                    len(dedup),
                )
            parsed_events = list(dedup.values())

        if self._max_event_age_ms is not None and parsed_events:
            now_ms = self._now_ms_fn()
            max_age = self._max_event_age_ms
            fresh_events = [
                (q, b)
                for q, b in parsed_events
                if (now_ms - q.timestamp_ms) <= max_age
            ]
            expired = len(parsed_events) - len(fresh_events)
            if expired > 0:
                logger.warning(
                    "Dropped {} stale Redis market ticks exceeding max_event_age_ms={}",
                    expired,
                    max_age,
                )
            parsed_events = fresh_events

        return parsed_events, ack_ids, last_id

    async def subscribe_market_events(
        self,
        start_id: str = "$",
    ) -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
        """Yield (Quote, OrderBookSnapshot?) tuples via XREADGROUP + XACK or standalone XREAD."""
        group_name = self._consumer_group
        group_ready = False
        last_id = start_id
        backoff_s = 0.5

        while True:
            try:
                if group_name is not None:
                    if not group_ready:
                        await self._ensure_consumer_group(group_name, last_id)
                        group_ready = True
                    entries: Any = await self._client.xreadgroup(
                        groupname=group_name,
                        consumername=self._consumer_name,
                        streams={self._stream: ">"},
                        count=self._read_count,
                        block=self._block_ms,
                    )
                else:
                    entries = await self._client.xread(
                        streams={self._stream: last_id},
                        count=self._read_count,
                        block=self._block_ms,
                    )
                backoff_s = 0.5
            except asyncio.CancelledError:
                raise
            except ResponseError as exc:
                if group_name is not None and "NOGROUP" in str(exc).upper():
                    logger.warning(
                        "Redis group '{}' missing on '{}' (stream reset?); recreating group",
                        group_name,
                        self._stream,
                    )
                    group_ready = False
                    last_id = "0"
                    continue
                jitter_delay = min(10.0, backoff_s * random.uniform(0.75, 1.25))
                logger.warning(
                    "Redis stream response error on '{}': {}. Retrying in {:.2f}s...",
                    self._stream,
                    exc,
                    jitter_delay,
                )
                await asyncio.sleep(jitter_delay)
                backoff_s = min(backoff_s * 2, 10.0)
                continue
            except (RedisError, OSError, TimeoutError) as exc:
                jitter_delay = min(10.0, backoff_s * random.uniform(0.75, 1.25))
                logger.warning(
                    "Redis read error on stream '{}': {}. Retrying in {:.2f}s...",
                    self._stream,
                    exc,
                    jitter_delay,
                )
                await asyncio.sleep(jitter_delay)
                backoff_s = min(backoff_s * 2, 10.0)
                continue

            if not entries:
                continue

            events, ack_ids, batch_last_id = self._extract_and_coalesce_batch(entries)
            if batch_last_id is not None:
                last_id = batch_last_id

            if group_name is not None and ack_ids:
                try:
                    await self._client.xack(self._stream, group_name, *ack_ids)
                except (RedisError, OSError, TimeoutError) as exc:
                    logger.warning(
                        "Redis XACK failed for {} entries on '{}' (group='{}'): {}",
                        len(ack_ids),
                        self._stream,
                        group_name,
                        exc,
                    )

            for event in events:
                yield event

    async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
        """Yield Quote events asynchronously from the Redis stream."""
        async for quote, _ in self.subscribe_market_events(start_id=start_id):
            yield quote

    async def _fetch_hash_entries(
        self,
        hash_key: str,
        parser: Callable[[dict[str, Any]], _T],
        label: str,
        *,
        inject_exchange_key: bool = False,
    ) -> list[_T]:
        with self._wrap_redis_error(f"hgetall({hash_key})"):
            raw_map = await self._client.hgetall(hash_key)
        if not raw_map:
            return []
        parsed: list[_T] = []
        for key_raw, val_raw in raw_map.items():
            key_str = _decode_str(key_raw)
            val_str = _decode_str(val_raw)
            try:
                payload = loads_decimal(val_str)
                if isinstance(payload, dict):
                    if inject_exchange_key:
                        payload.setdefault("exchange", key_str)
                    parsed.append(parser(payload))
            except _PARSE_ERRORS as exc:
                logger.debug("Skipping malformed {} {}: {}", label, key_str, exc)
        return parsed

    async def publish_exchange_telemetry(self, telemetry: ExchangeTelemetry) -> None:
        """Publish typed exchange telemetry into Redis hash."""
        with self._wrap_redis_error("hset(publish_exchange_telemetry)"):
            await self._client.hset(
                self._latency_hash,
                telemetry.exchange.value,
                json.dumps(serialize_telemetry(telemetry)),
            )

    async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
        """Fetch latest typed per-exchange telemetry from Redis hash."""
        entries = await self._fetch_hash_entries(
            self._latency_hash,
            deserialize_telemetry,
            "latency telemetry",
            inject_exchange_key=True,
        )
        return {entry.exchange: entry for entry in entries}

    async def publish_exchange_rules(self, rules: Sequence[SymbolTradingRules]) -> None:
        """Publish per-(exchange, symbol) trading filters into Redis hash."""
        if not rules:
            return
        mapping: dict[Any, Any] = {
            f"{r.exchange.value}:{r.symbol.upper()}": json.dumps(serialize_symbol_rules(r))
            for r in rules
        }
        with self._wrap_redis_error("hset(publish_exchange_rules)"):
            await self._client.hset(self._rules_hash, mapping=mapping)

    async def fetch_exchange_rules(self) -> list[SymbolTradingRules]:
        """Fetch latest symbol trading filters from Redis hash."""
        return await self._fetch_hash_entries(
            self._rules_hash,
            deserialize_symbol_rules,
            "exchange rule",
        )

    async def publish_wallet_statuses(self, statuses: Sequence[CoinTransferRules]) -> None:
        """Publish per-(exchange, asset) deposit/withdrawal statuses into Redis hash."""
        if not statuses:
            return
        mapping: dict[Any, Any] = {
            f"{s.exchange.value}:{s.asset.upper()}": json.dumps(serialize_wallet_rules(s))
            for s in statuses
        }
        with self._wrap_redis_error("hset(publish_wallet_statuses)"):
            await self._client.hset(self._wallet_hash, mapping=mapping)

    async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
        """Fetch latest deposit/withdrawal statuses from Redis hash."""
        return await self._fetch_hash_entries(
            self._wallet_hash,
            deserialize_wallet_rules,
            "wallet status",
        )

    async def clear_stream(self) -> int:
        """Delete the Redis stream to clear all queued market quote events."""
        with self._wrap_redis_error("delete(clear_stream)"):
            deleted = await self._client.delete(self._stream)
        return int(deleted)

    async def close(self) -> None:
        """Close the underlying Redis client connection."""
        with self._wrap_redis_error("aclose"):
            await self._client.aclose()
