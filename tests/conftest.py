"""Shared fixtures and lightweight in-memory test doubles for crypto-arb-bot."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

from arb_bot.adapters.config_loader import load_app_config
from arb_bot.core.config import AppConfig
from arb_bot.core.exchange_rules import CoinTransferRules, SymbolTradingRules
from arb_bot.core.interfaces import MessageBus, TradeRepository
from arb_bot.core.models import (
    ExchangeTelemetry,
    ExecutionResult,
    OrderBookLevel,
    OrderBookSnapshot,
    PortfolioSnapshot,
    ProfitSummary,
    Quote,
    TradeSignal,
)
from arb_bot.core.portfolio import SettledRebalanceFee
from arb_bot.core.types import ExchangeId, ExecutionStatus

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"


def load_prod_config() -> AppConfig:
    return load_app_config(CONFIG_PATH)


def make_quote(
    exchange: ExchangeId | str = ExchangeId.BINANCE,
    symbol: str = "SOL/USDT",
    bid: str | Decimal = "100.0",
    ask: str | Decimal = "100.1",
    *,
    bid_vol: str | Decimal = "10.0",
    ask_vol: str | Decimal = "10.0",
    ts_ms: int = 1_000_000,
) -> Quote:
    return Quote(
        exchange=ExchangeId.parse(exchange),
        symbol=symbol,
        bid_price=Decimal(str(bid)),
        bid_volume=Decimal(str(bid_vol)),
        ask_price=Decimal(str(ask)),
        ask_volume=Decimal(str(ask_vol)),
        timestamp_ms=ts_ms,
    )


def make_book(
    exchange: ExchangeId | str = ExchangeId.BINANCE,
    symbol: str = "SOL/USDT",
    bids: Sequence[tuple[str | Decimal, str | Decimal]] = (("100.0", "10.0"),),
    asks: Sequence[tuple[str | Decimal, str | Decimal]] = (("100.1", "10.0"),),
    *,
    ts_ms: int = 1_000_000,
) -> OrderBookSnapshot:
    bid_levels: tuple[OrderBookLevel, ...] = tuple((Decimal(str(p)), Decimal(str(v))) for p, v in bids)
    ask_levels: tuple[OrderBookLevel, ...] = tuple((Decimal(str(p)), Decimal(str(v))) for p, v in asks)
    return OrderBookSnapshot(
        exchange=ExchangeId.parse(exchange),
        symbol=symbol,
        bids=bid_levels,
        asks=ask_levels,
        timestamp_ms=ts_ms,
    )


def make_signal(
    pair: str = "SOL/USDT",
    buy_exchange: ExchangeId | str = ExchangeId.BINANCE,
    sell_exchange: ExchangeId | str = ExchangeId.BYBIT,
    buy_price: str | Decimal = "100.0",
    sell_price: str | Decimal = "100.5",
    spread_net_pct: str | Decimal = "0.30",
    estimated_profit_usdt: str | Decimal = "0.15",
    *,
    ts_ms: int = 1_000_000,
) -> TradeSignal:
    return TradeSignal(
        pair=pair,
        buy_exchange=ExchangeId.parse(buy_exchange),
        sell_exchange=ExchangeId.parse(sell_exchange),
        buy_price=Decimal(str(buy_price)),
        sell_price=Decimal(str(sell_price)),
        spread_net_pct=Decimal(str(spread_net_pct)),
        estimated_profit_usdt=Decimal(str(estimated_profit_usdt)),
        timestamp_ms=ts_ms,
    )


class InMemoryBus(MessageBus):
    """Minimal async MessageBus double for service unit tests."""

    def __init__(self) -> None:
        self.events: list[tuple[Quote, OrderBookSnapshot | None]] = []
        self.quotes: list[Quote] = []
        self.orderbooks: list[OrderBookSnapshot] = []
        self.telemetry: dict[ExchangeId, ExchangeTelemetry] = {}
        self.symbol_rules: list[SymbolTradingRules] = []
        self.wallet_statuses: list[CoinTransferRules] = []
        self._queue: asyncio.Queue[tuple[Quote, OrderBookSnapshot | None]] = asyncio.Queue()
        self.closed = False

    def supports_live_telemetry(self) -> bool:
        return True

    def supports_live_wallet_metadata(self) -> bool:
        return True

    async def publish_quote(
        self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
    ) -> None:
        self.quotes.append(quote)
        if orderbook is not None:
            self.orderbooks.append(orderbook)
        self.events.append((quote, orderbook))
        await self._queue.put((quote, orderbook))

    async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
        _ = start_id
        while True:
            quote, _ = await self._queue.get()
            yield quote

    async def subscribe_market_events(
        self, start_id: str = "$"
    ) -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
        _ = start_id
        while True:
            yield await self._queue.get()

    async def fetch_latest_market_events(
        self, count: int = 500
    ) -> tuple[list[tuple[Quote, OrderBookSnapshot | None]], str | None]:
        return list(self.events[-count:]) if count > 0 else [], None

    async def fetch_latest_quotes(self, count: int = 500) -> tuple[list[Quote], str | None]:
        return list(self.quotes[-count:]) if count > 0 else [], None

    async def publish_exchange_telemetry(self, telemetry: ExchangeTelemetry) -> None:
        self.telemetry[telemetry.exchange] = telemetry

    async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
        return dict(self.telemetry)

    async def publish_exchange_rules(self, rules: Sequence[SymbolTradingRules]) -> None:
        self.symbol_rules = list(rules)

    async def fetch_exchange_rules(self) -> list[SymbolTradingRules]:
        return list(self.symbol_rules)

    async def publish_wallet_statuses(self, statuses: Sequence[CoinTransferRules]) -> None:
        self.wallet_statuses = list(statuses)

    async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
        return list(self.wallet_statuses)

    async def clear_stream(self) -> int:
        cleared = len(self.events)
        self.events.clear()
        self.quotes.clear()
        return cleared

    async def close(self) -> None:
        self.closed = True


class InMemoryRepo(TradeRepository):
    """Minimal async TradeRepository double for service unit tests."""

    def __init__(self) -> None:
        self.trades: list[ExecutionResult] = []
        self.rebalance_fees: list[SettledRebalanceFee] = []
        self.snapshots: list[PortfolioSnapshot] = []
        self.closed = False

    async def initialize(self) -> None:
        return None

    async def close(self) -> None:
        self.closed = True

    async def save_trade(self, result: ExecutionResult) -> None:
        self.trades.append(result)

    async def get_recent_trades(
        self, limit: int, *, status: ExecutionStatus | None = None
    ) -> list[ExecutionResult]:
        items = self.trades
        if status is not None:
            items = [item for item in items if item.status is status]
        return list(reversed(items[-limit:])) if limit > 0 else []

    async def save_rebalance_fee(self, fee: SettledRebalanceFee) -> None:
        self.rebalance_fees.append(fee)

    async def save_portfolio_snapshot(self, snapshot: PortfolioSnapshot) -> None:
        self.snapshots.append(snapshot)

    async def get_latest_portfolio_snapshot(self) -> PortfolioSnapshot | None:
        return self.snapshots[-1] if self.snapshots else None

    async def get_profit_summary(self) -> ProfitSummary:
        executed = [t for t in self.trades if t.status.is_executed]
        successful = [t for t in self.trades if t.success]
        trade_fees = sum((t.fees_total_usdt for t in executed), Decimal("0"))
        rebal_fees = sum((f.fee_usdt for f in self.rebalance_fees), Decimal("0"))
        total_fees = trade_fees + rebal_fees
        realized = sum((t.net_pnl_usdt for t in executed), Decimal("0"))
        gross = realized + trade_fees
        return ProfitSummary(
            total_trades=len(self.trades),
            successful_trades=len(successful),
            failed_trades=len(self.trades) - len(successful),
            total_net_pnl_usdt=realized - rebal_fees,
            total_fees_usdt=total_fees,
            total_gross_pnl_usdt=gross,
            pnl_by_pair={},
            realized_arb_pnl_usdt=realized,
            rebalance_fees_usdt=rebal_fees,
            latest_snapshot=self.snapshots[-1] if self.snapshots else None,
        )

    async def reset_trades(self) -> int:
        count = len(self.trades)
        self.trades.clear()
        self.rebalance_fees.clear()
        self.snapshots.clear()
        return count


@dataclass
class FakeHttpResponse:
    status: int = 200
    body: str = "{}"
    headers: dict[str, str] = field(default_factory=dict)

    async def __aenter__(self) -> FakeHttpResponse:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def text(self) -> str:
        return self.body

    async def read(self) -> bytes:
        return self.body.encode("utf-8")


class FakeHttpSession:
    """Queued / callable aiohttp.ClientSession double."""

    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.calls: list[tuple[str, dict[str, Any] | None]] = []
        self.closed = False

    def get(self, url: str, params: dict[str, Any] | None = None, **kwargs: Any) -> FakeHttpResponse:
        self.calls.append((url, params))
        if callable(self._handler):
            return self._handler(url, params, **kwargs)
        return self._handler

    async def close(self) -> None:
        self.closed = True


class InMemoryRedisStreamsClient:
    """In-memory subset of redis.asyncio client supporting Streams & Hashes."""

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.groups: dict[tuple[str, str], dict[str, Any]] = {}
        self._seq: dict[str, int] = {}
        self.closed = False

    async def xadd(self, name: str, fields: Mapping[str, Any], **_kwargs: Any) -> str:
        seq = self._seq.get(name, 0) + 1
        self._seq[name] = seq
        msg_id = f"{1_000_000 + seq}-0"
        self.streams.setdefault(name, []).append((msg_id, {k: str(v) for k, v in fields.items()}))
        return msg_id

    async def xrevrange(self, name: str, count: int | None = None) -> list[tuple[str, dict[str, str]]]:
        entries = list(reversed(self.streams.get(name, [])))
        return entries[:count] if count is not None else entries

    async def xgroup_create(
        self, name: str, groupname: str, id: str = "0", mkstream: bool = False
    ) -> None:
        if mkstream:
            self.streams.setdefault(name, [])
        key = (name, groupname)
        if key in self.groups:
            raise Exception("BUSYGROUP Consumer Group name already exists")
        entries = self.streams.get(name, [])
        offset = 0 if id == "0" else len(entries)
        self.groups[key] = {"offset": offset, "pending": []}

    async def xgroup_setid(self, name: str, groupname: str, id: str = "$") -> None:
        key = (name, groupname)
        entries = self.streams.get(name, [])
        self.groups[key]["offset"] = 0 if id == "0" else len(entries)

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[str, str],
        count: int = 1,
        block: int | None = None,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        _ = (consumername, block)
        out: list[tuple[str, list[tuple[str, dict[str, str]]]]] = []
        for stream_name, cursor in streams.items():
            key = (stream_name, groupname)
            if key not in self.groups:
                raise Exception(f"NOGROUP No such key '{stream_name}' or consumer group '{groupname}'")
            group = self.groups[key]
            entries = self.streams.get(stream_name, [])
            if cursor == ">":
                start = group["offset"]
                batch = entries[start : start + count]
                if batch:
                    group["offset"] = start + len(batch)
                    group["pending"].extend(batch)
                    out.append((stream_name, batch))
            else:
                batch = list(group["pending"][:count])
                if batch:
                    out.append((stream_name, batch))
        return out

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        group = self.groups.get((name, groupname))
        if group is None:
            return 0
        acked_ids = set(ids)
        before = len(group["pending"])
        group["pending"] = [(eid, fields) for eid, fields in group["pending"] if eid not in acked_ids]
        return before - len(group["pending"])

    async def hset(
        self,
        name: str,
        key: str | None = None,
        value: str | None = None,
        mapping: Mapping[str, Any] | None = None,
    ) -> int:
        target = self.hashes.setdefault(name, {})
        added = 0
        if key is not None and value is not None:
            added += int(key not in target)
            target[str(key)] = str(value)
        if mapping is not None:
            for m_key, m_val in mapping.items():
                added += int(str(m_key) not in target)
                target[str(m_key)] = str(m_val)
        return added

    async def hgetall(self, name: str) -> dict[str, str]:
        return dict(self.hashes.get(name, {}))

    async def delete(self, *names: str) -> int:
        removed = 0
        for name in names:
            if name in self.streams:
                del self.streams[name]
                removed += 1
            if name in self.hashes:
                del self.hashes[name]
                removed += 1
        return removed

    async def aclose(self) -> None:
        self.closed = True
