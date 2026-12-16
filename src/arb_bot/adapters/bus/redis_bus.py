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
    p = _SymbolRulesPayload.model_validate(payload)
    return SymbolTradingRules(
        exchange=p.exchange,
        symbol=p.symbol.upper(),
        status=p.status,
        tick_size=p.tick_size,
        step_size=p.step_size,
        quote_precision=p.quote_precision,
        min_qty=p.min_qty,
        max_qty=p.max_qty,
        min_notional=p.min_notional,
        max_notional=p.max_notional,
        updated_at_ms=p.updated_at_ms,
    )


def serialize_wallet_rules(rules: CoinTransferRules) -> dict[str, object]:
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
    p = _WalletRulesPayload.model_validate(payload)
    return CoinTransferRules(
        exchange=p.exchange,
        asset=p.asset.upper(),
        deposit_enabled=p.deposit_enabled,
        withdraw_enabled=p.withdraw_enabled,
        withdraw_status_known=p.withdraw_status_known,
        updated_at_ms=p.updated_at_ms,
        networks=tuple(
            CoinNetworkInfo(
                network=n.network,
                deposit_enabled=n.deposit_enabled,
                withdraw_enabled=n.withdraw_enabled,
                withdraw_fee=n.withdraw_fee,
                min_withdraw=n.min_withdraw,
                min_confirm=n.min_confirm,
            )
            for n in p.networks
        ),
    )


def serialize_telemetry(telemetry: ExchangeTelemetry) -> dict[str, Any]:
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
    p = _TelemetryPayload.model_validate(payload)
    return ExchangeTelemetry(
        exchange=p.exchange,
        network_rtt_ms=p.network_rtt_ms,
        feed_delay_ms=p.feed_delay_ms,
        rest_rtt_ms=p.rest_rtt_ms,
        rest_rtt_samples=p.rest_rtt_samples,
        clock_offset_ms=p.clock_offset_ms,
        healthy=p.healthy,
        unhealthy_reason=p.unhealthy_reason,
        updated_at_ms=p.updated_at_ms,
        rest_updated_at_ms=p.rest_updated_at_ms,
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
    """Async Redis Streams implementation of MessageBus with consumer groups, XACK, and coalescing."""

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
        clock_offset_provider: Callable[[ExchangeId], int | None] | None = None,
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
        self._clock_offset_provider = clock_offset_provider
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
        return self._consumer_group

    @staticmethod
    def serialize_quote(quote: Quote) -> str:
        return json.dumps(
            {
                "exchange": quote.exchange.value,
                "symbol": quote.symbol,
                "bid_price": str(quote.bid_price),
                "bid_volume": str(quote.bid_volume),
                "ask_price": str(quote.ask_price),
                "ask_volume": str(quote.ask_volume),
                "timestamp_ms": quote.timestamp_ms,
            }
        )

    @staticmethod
    def deserialize_quote(raw_json: str | bytes) -> Quote:
        p = _QuotePayload.model_validate_json(_decode_str(raw_json))
        return Quote(
            exchange=p.exchange,
            symbol=p.symbol,
            bid_price=p.bid_price,
            bid_volume=p.bid_volume,
            ask_price=p.ask_price,
            ask_volume=p.ask_volume,
            timestamp_ms=p.timestamp_ms,
        )

    @staticmethod
    def serialize_orderbook(orderbook: OrderBookSnapshot) -> str:
        return json.dumps(
            {
                "exchange": orderbook.exchange.value,
                "symbol": orderbook.symbol,
                "bids": [[str(px), str(vol)] for px, vol in orderbook.bids],
                "asks": [[str(px), str(vol)] for px, vol in orderbook.asks],
                "timestamp_ms": orderbook.timestamp_ms,
            }
        )

    @staticmethod
    def deserialize_orderbook(raw_json: str | bytes) -> OrderBookSnapshot:
        p = _OrderBookPayload.model_validate_json(_decode_str(raw_json))
        return OrderBookSnapshot(
            exchange=p.exchange,
            symbol=p.symbol,
            bids=tuple(p.bids),
            asks=tuple(p.asks),
            timestamp_ms=p.timestamp_ms,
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
            latest_by_key.setdefault((quote.symbol, quote.exchange), (quote, book))

        events = sorted(latest_by_key.values(), key=lambda item: item[0].timestamp_ms)
        return events, latest_id

    async def fetch_latest_quotes(self, count: int = 500) -> tuple[list[Quote], str | None]:
        events, latest_id = await self.fetch_latest_market_events(count=count)
        return [quote for quote, _ in events], latest_id

    async def _drain_stale_pending_entries(self, group_name: str) -> None:
        while True:
            pending_entries: Any = await self._client.xreadgroup(
                groupname=group_name,
                consumername=self._consumer_name,
                streams={self._stream: "0"},
                count=500,
            )
            if not pending_entries:
                return
            pel_ids = [
                _decode_str(msg_id)
                for _sname, messages in pending_entries
                for msg_id, _fields in messages
            ]
            if not pel_ids:
                return
            await self._client.xack(self._stream, group_name, *pel_ids)
            logger.info("Drained and XACKed {} stale pending entries from '{}'", len(pel_ids), group_name)

    async def _ensure_consumer_group(self, group_name: str, start_id: str) -> None:
        group_id = "$" if start_id in ("$", ">") else start_id
        try:
            await self._client.xgroup_create(
                name=self._stream, groupname=group_name, id=group_id, mkstream=True
            )
            logger.info(
                "Created Redis consumer group '{}' on '{}' (start_id={})",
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
                await self._client.xgroup_setid(name=self._stream, groupname=group_name, id=group_id)
            except ResponseError as exc:
                logger.debug("Redis XGROUP SETID skipped on '{}': {}", self._stream, exc)

    @staticmethod
    def _parse_stream_id_ts_ms(msg_id: str) -> int | None:
        head, _, _ = msg_id.partition("-")
        if head.isdigit():
            ts = int(head)
            if ts >= 1_000_000_000_000:
                return ts
        return None

    def _event_age_ms(self, now_ms: int, msg_id: str, quote: Quote) -> int:
        if self._clock_offset_provider is not None:
            offset = self._clock_offset_provider(quote.exchange)
            if offset is not None:
                return now_ms - (quote.timestamp_ms - offset)
        stream_ts_ms = self._parse_stream_id_ts_ms(msg_id)
        return (now_ms - stream_ts_ms) if stream_ts_ms is not None else (now_ms - quote.timestamp_ms)

    def _extract_and_coalesce_batch(
        self,
        entries: Sequence[tuple[Any, Sequence[tuple[Any, Mapping[Any, Any] | None]]]],
    ) -> tuple[list[tuple[str, Quote, OrderBookSnapshot | None]], list[str], str | None]:
        immediate_ack_ids: list[str] = []
        last_id: str | None = None
        parsed_events: list[tuple[str, Quote, OrderBookSnapshot | None]] = []

        for _stream_name, messages in entries:
            for message_id, fields in messages:
                msg_id_str = _decode_str(message_id)
                last_id = msg_id_str
                try:
                    parsed = self._parse_stream_fields(fields)
                except _PARSE_ERRORS as exc:
                    immediate_ack_ids.append(msg_id_str)
                    logger.warning("Skipping malformed Redis entry {}: {}", msg_id_str, exc)
                    continue
                if parsed is None:
                    immediate_ack_ids.append(msg_id_str)
                    logger.warning("Skipping Redis entry {} missing 'quote' field", msg_id_str)
                    continue
                parsed_events.append((msg_id_str, parsed[0], parsed[1]))

        if self._coalesce_backlog and len(parsed_events) > 1:
            # Collapse superseded ticks per (symbol, exchange) while keeping newest chronological order
            dedup: dict[tuple[str, ExchangeId], tuple[str, Quote, OrderBookSnapshot | None]] = {}
            for msg_id_str, quote, book in parsed_events:
                key = (quote.symbol, quote.exchange)
                prev = dedup.pop(key, None)
                if prev is not None:
                    immediate_ack_ids.append(prev[0])
                dedup[key] = (msg_id_str, quote, book)
            dropped = len(parsed_events) - len(dedup)
            if dropped > 0:
                logger.debug("Coalesced {} superseded ticks in Redis batch (kept {})", dropped, len(dedup))
            parsed_events = list(dedup.values())

        if self._max_event_age_ms is not None and parsed_events:
            now_ms = self._now_ms_fn()
            max_age = self._max_event_age_ms
            fresh_events: list[tuple[str, Quote, OrderBookSnapshot | None]] = []
            for msg_id_str, q, b in parsed_events:
                if self._event_age_ms(now_ms, msg_id_str, q) <= max_age:
                    fresh_events.append((msg_id_str, q, b))
                else:
                    immediate_ack_ids.append(msg_id_str)
            expired = len(parsed_events) - len(fresh_events)
            if expired > 0:
                logger.warning("Dropped {} stale Redis ticks exceeding max_event_age_ms={}", expired, max_age)
            parsed_events = fresh_events

        return parsed_events, immediate_ack_ids, last_id

    async def _ack_ids(self, group_name: str, *msg_ids: str) -> None:
        if not msg_ids:
            return
        try:
            await self._client.xack(self._stream, group_name, *msg_ids)
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "Redis XACK failed for {} entry(s) on '{}' (group='{}'): {}",
                len(msg_ids),
                self._stream,
                group_name,
                exc,
            )

    async def subscribe_market_events(
        self,
        start_id: str = "$",
    ) -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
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
            except (ResponseError, RedisError, OSError, TimeoutError) as exc:
                if isinstance(exc, ResponseError) and group_name is not None and "NOGROUP" in str(exc).upper():
                    logger.warning("Redis group '{}' missing on '{}'; recreating", group_name, self._stream)
                    group_ready = False
                    last_id = "0"
                    continue
                jitter_delay = min(10.0, backoff_s * random.uniform(0.75, 1.25))
                logger.warning("Redis read error on '{}': {}. Retrying in {:.2f}s...", self._stream, exc, jitter_delay)
                await asyncio.sleep(jitter_delay)
                backoff_s = min(backoff_s * 2, 10.0)
                continue

            if not entries:
                continue

            events, immediate_ack_ids, batch_last_id = self._extract_and_coalesce_batch(entries)
            if batch_last_id is not None:
                last_id = batch_last_id

            if group_name is not None and immediate_ack_ids:
                await self._ack_ids(group_name, *immediate_ack_ids)

            for msg_id_str, quote, book in events:
                if group_name is not None:
                    await self._ack_ids(group_name, msg_id_str)
                yield quote, book

    async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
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
            try:
                payload = loads_decimal(_decode_str(val_raw))
                if isinstance(payload, dict):
                    if inject_exchange_key:
                        payload.setdefault("exchange", key_str)
                    parsed.append(parser(payload))
            except _PARSE_ERRORS as exc:
                logger.debug("Skipping malformed {} {}: {}", label, key_str, exc)
        return parsed

    async def publish_exchange_telemetry(self, telemetry: ExchangeTelemetry) -> None:
        with self._wrap_redis_error("hset(publish_exchange_telemetry)"):
            await self._client.hset(
                self._latency_hash,
                telemetry.exchange.value,
                json.dumps(serialize_telemetry(telemetry)),
            )

    async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
        entries = await self._fetch_hash_entries(
            self._latency_hash, deserialize_telemetry, "latency telemetry", inject_exchange_key=True
        )
        return {entry.exchange: entry for entry in entries}

    async def publish_exchange_rules(self, rules: Sequence[SymbolTradingRules]) -> None:
        if not rules:
            return
        mapping: dict[Any, Any] = {
            f"{r.exchange.value}:{r.symbol.upper()}": json.dumps(serialize_symbol_rules(r))
            for r in rules
        }
        with self._wrap_redis_error("hset(publish_exchange_rules)"):
            await self._client.hset(self._rules_hash, mapping=mapping)

    async def fetch_exchange_rules(self) -> list[SymbolTradingRules]:
        return await self._fetch_hash_entries(
            self._rules_hash, deserialize_symbol_rules, "exchange rule"
        )

    async def publish_wallet_statuses(self, statuses: Sequence[CoinTransferRules]) -> None:
        if not statuses:
            return
        mapping: dict[Any, Any] = {
            f"{s.exchange.value}:{s.asset.upper()}": json.dumps(serialize_wallet_rules(s))
            for s in statuses
        }
        with self._wrap_redis_error("hset(publish_wallet_statuses)"):
            await self._client.hset(self._wallet_hash, mapping=mapping)

    async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
        return await self._fetch_hash_entries(
            self._wallet_hash, deserialize_wallet_rules, "wallet status"
        )

    async def clear_stream(self) -> int:
        with self._wrap_redis_error("delete(clear_stream)"):
            return int(await self._client.delete(self._stream))

    async def close(self) -> None:
        with self._wrap_redis_error("aclose"):
            await self._client.aclose()
