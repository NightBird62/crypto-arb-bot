"""Unit tests verifying Phase 1 core domain models, interfaces, and configuration."""

from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from arb_bot.core.errors import ModelValidationError
from arb_bot.core.interfaces import (
    ExchangeFeed,
    ExecutionEngine,
    MessageBus,
    TradeRepository,
)
from arb_bot.core.models import (
    ExecutionResult,
    OrderBookSnapshot,
    Quote,
    TradeSignal,
)
from arb_bot.core.types import ExecutionStatus


def test_quote_accepts_decimal_and_str_but_rejects_float() -> None:
    quote = Quote(
        exchange="binance",
        symbol="SOL/USDT",
        bid_price=Decimal("145.10"),
        bid_volume="12.5",
        ask_price=Decimal("145.15"),
        ask_volume="8.25",
        timestamp_ms=1700000000000,
    )
    assert isinstance(quote.bid_price, Decimal)
    assert isinstance(quote.bid_volume, Decimal)
    assert quote.bid_volume == Decimal("12.5")

    with pytest.raises(ModelValidationError):
        Quote(
            exchange="binance",
            symbol="SOL/USDT",
            bid_price=145.10,  # type: ignore[arg-type]
            bid_volume=Decimal("12.5"),
            ask_price=Decimal("145.15"),
            ask_volume=Decimal("8.25"),
            timestamp_ms=1700000000000,
        )


def test_trade_signal_and_execution_result_reject_float() -> None:
    signal = TradeSignal(
        pair="ARB/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("1.0500"),
        sell_price=Decimal("1.0535"),
        spread_net_pct=Decimal("0.13"),
        estimated_profit_usdt=Decimal("0.065"),
        timestamp_ms=1700000000100,
    )
    assert signal.spread_net_pct == Decimal("0.13")

    result = ExecutionResult(
        signal_id="sig-001",
        pair="ARB/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        executed_buy_price=Decimal("1.0500"),
        executed_sell_price=Decimal("1.0535"),
        volume=Decimal("47.61904762"),
        net_pnl_usdt=Decimal("0.0666"),
        fees_total_usdt=Decimal("0.1000"),
        status=ExecutionStatus.FULL_ARBITRAGE,
        error_message=None,
        timestamp_ms=1700000000150,
    )
    assert result.success is True
    assert result.error_message is None

    with pytest.raises(ModelValidationError):
        ExecutionResult(
            signal_id="sig-002",
            pair="ARB/USDT",
            buy_exchange="binance",
            sell_exchange="bybit",
            executed_buy_price=Decimal("1.0500"),
            executed_sell_price=Decimal("1.0535"),
            volume=Decimal("47.6"),
            net_pnl_usdt=0.0666,  # type: ignore[arg-type]
            fees_total_usdt=Decimal("0.1000"),
            status=ExecutionStatus.FULL_ARBITRAGE,
            error_message=None,
            timestamp_ms=1700000000150,
        )


def test_order_book_snapshot_levels() -> None:
    snapshot = OrderBookSnapshot(
        exchange="bybit",
        symbol="LINK/USDT",
        bids=[(Decimal("18.20"), Decimal("100.0")), ("18.19", "250.5")],  # type: ignore[list-item]
        asks=[(Decimal("18.21"), Decimal("80.0"))],
        timestamp_ms=1700000000200,
    )
    assert snapshot.bids[1] == (Decimal("18.19"), Decimal("250.5"))

    with pytest.raises(ModelValidationError):
        OrderBookSnapshot(
            exchange="bybit",
            symbol="LINK/USDT",
            bids=[(18.20, 100.0)],  # type: ignore[list-item]
            asks=[],
            timestamp_ms=1700000000200,
        )


async def test_port_interfaces_contract() -> None:
    for abstract_cls in (ExchangeFeed, MessageBus, ExecutionEngine, TradeRepository):
        with pytest.raises(TypeError):
            abstract_cls()  # type: ignore[abstract]

    class DummyBus(MessageBus):
        def __init__(self) -> None:
            self.items: list[Quote] = []

        async def publish_quote(
            self,
            quote: Quote,
            *,
            orderbook: OrderBookSnapshot | None = None,
        ) -> None:
            self.items.append(quote)

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            for item in self.items:
                yield item

    bus = DummyBus()
    sample = Quote(
        exchange="binance",
        symbol="SOL/USDT",
        bid_price=Decimal("150.00"),
        bid_volume=Decimal("5.0"),
        ask_price=Decimal("150.05"),
        ask_volume=Decimal("4.0"),
        timestamp_ms=1700000000300,
    )
    await bus.publish_quote(sample)
    received = [q async for q in bus.subscribe_quotes()]
    assert received == [sample]


def test_config_yaml_structure() -> None:
    config_path = Path(__file__).resolve().parents[1] / "config" / "config.yaml"
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))

    assert {"SOL/USDT", "LINK/USDT", "ARB/USDT"}.issubset(set(raw["pairs"]))
    assert all(isinstance(p, str) and "/" in p for p in raw["pairs"])
    assert Decimal(raw["risk"]["min_spread_pct"]) > Decimal("0")
    assert raw["risk"]["max_quote_age_ms"] == 2000
    assert raw["risk"]["max_trades_per_min"] == 10
    assert Decimal(raw["risk"]["default_trade_size_usdt"]) == Decimal("25.0")
    assert raw["storage"]["db_path"] == "data/trades.db"
    assert raw["redis"]["url"] == "redis://redis:6379/0"
