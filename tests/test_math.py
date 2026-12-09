"""Math and Decimal precision tests for ArbitrageStrategy (Phase 3)."""

import time
from dataclasses import asdict
from decimal import Decimal

import pytest

from arb_bot.core.market_state import MarketState
from arb_bot.core.models import Quote, TradeSignal
from arb_bot.core.strategy import ArbitrageStrategy


def test_gross_and_net_spread_decimal_calculation() -> None:
    """Verify exact gross and net spread formulas using Decimal."""
    ask_a = Decimal("100.00")
    bid_b = Decimal("100.35")
    fee_a = Decimal("0.001")
    fee_b = Decimal("0.001")

    gross = ArbitrageStrategy.calculate_gross_spread(ask_a=ask_a, bid_b=bid_b)
    net = ArbitrageStrategy.calculate_net_spread(
        ask_a=ask_a,
        bid_b=bid_b,
        taker_fee_a=fee_a,
        taker_fee_b=fee_b,
    )

    assert gross == Decimal("0.0035")
    assert net == Decimal("0.0015")
    assert isinstance(gross, Decimal) and not isinstance(gross, float)
    assert isinstance(net, Decimal) and not isinstance(net, float)


def test_spread_asymmetric_taker_fees_and_negative_net_spread() -> None:
    """Verify net spread with different fees per exchange, including negative net spread."""
    ask_a = Decimal("200.00")
    bid_b = Decimal("200.20")  # gross = 0.001 (0.10%)
    fee_a = Decimal("0.001")   # 0.10%
    fee_b = Decimal("0.0005")  # 0.05%

    gross = ArbitrageStrategy.calculate_gross_spread(ask_a=ask_a, bid_b=bid_b)
    net = ArbitrageStrategy.calculate_net_spread(
        ask_a=ask_a,
        bid_b=bid_b,
        taker_fee_a=fee_a,
        taker_fee_b=fee_b,
    )

    assert gross == Decimal("0.001")
    assert net == Decimal("-0.0005")
    assert isinstance(net, Decimal)


def test_decimal_precision_at_least_8_decimal_places_without_float_artifacts() -> None:
    """Verify >= 8 decimal places of exactness without binary floating-point drift."""
    # Classic binary float failure: 0.1 + 0.2 != 0.3 in IEEE 754, and small deltas drift.
    # Here: ask = 1.00000000, bid = 1.00300001 -> gross = 0.00300001 (exact to 8th place)
    # fees = 0.00100000 + 0.00100000 = 0.00200000 -> net = 0.00100001 (exact to 8th place)
    ask_a = Decimal("1.00000000")
    bid_b = Decimal("1.00300001")
    fee_a = Decimal("0.00100000")
    fee_b = Decimal("0.00100000")

    gross = ArbitrageStrategy.calculate_gross_spread(ask_a=ask_a, bid_b=bid_b)
    net = ArbitrageStrategy.calculate_net_spread(
        ask_a=ask_a,
        bid_b=bid_b,
        taker_fee_a=fee_a,
        taker_fee_b=fee_b,
    )

    assert gross == Decimal("0.00300001")
    assert net == Decimal("0.00100001")

    # Sub-satoshi / 8+ decimal places micro-cap asset pricing
    micro_ask = Decimal("0.00010000")
    micro_bid = Decimal("0.00010035")
    micro_gross = ArbitrageStrategy.calculate_gross_spread(ask_a=micro_ask, bid_b=micro_bid)
    micro_net = ArbitrageStrategy.calculate_net_spread(
        ask_a=micro_ask,
        bid_b=micro_bid,
        taker_fee_a=Decimal("0.00075000"),
        taker_fee_b=Decimal("0.00075000"),
    )

    assert micro_gross == Decimal("0.0035")
    assert micro_net == Decimal("0.00200000")

    # Verify IEEE-754 problematic values (0.1, 0.2, 0.3) remain exact in Decimal
    fee_01 = Decimal("0.00010000")
    fee_02 = Decimal("0.00020000")
    net_exact = ArbitrageStrategy.calculate_net_spread(
        ask_a=Decimal("10.00000000"),
        bid_b=Decimal("10.00300000"),  # gross = 0.00030000
        taker_fee_a=fee_01,
        taker_fee_b=fee_02,
    )
    assert net_exact == Decimal("0.00000000")


def test_strategy_calculations_never_return_float(monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert that no calculation result returned by ArbitrageStrategy is of type float."""
    fixed_now_s = 1_730_000_000.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_000_000

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50.0"),
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
    )

    # Check direct calculation helpers
    fee_binance = strategy.get_taker_fee("binance")
    fee_bybit = strategy.get_taker_fee("bybit")
    gross = strategy.calculate_gross_spread(Decimal("142.12345678"), Decimal("142.87654321"))
    net = strategy.calculate_net_spread(
        Decimal("142.12345678"),
        Decimal("142.87654321"),
        fee_binance,
        fee_bybit,
    )

    for value in (fee_binance, fee_bybit, gross, net):
        assert isinstance(value, Decimal)
        assert not isinstance(value, float)

    # Check end-to-end evaluate() signal fields
    state = MarketState()
    state.update_quote(
        Quote(
            exchange="binance",
            symbol="SOL/USDT",
            bid_price=Decimal("142.10000000"),
            bid_volume=Decimal("12.34567890"),
            ask_price=Decimal("142.12345678"),
            ask_volume=Decimal("10.00000000"),
            timestamp_ms=now_ms,
        )
    )
    state.update_quote(
        Quote(
            exchange="bybit",
            symbol="SOL/USDT",
            bid_price=Decimal("142.87654321"),
            bid_volume=Decimal("15.00000000"),
            ask_price=Decimal("142.90000000"),
            ask_volume=Decimal("15.00000000"),
            timestamp_ms=now_ms,
        )
    )

    signal = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert isinstance(signal, TradeSignal)

    numeric_fields = (
        signal.buy_price,
        signal.sell_price,
        signal.spread_net_pct,
        signal.estimated_profit_usdt,
    )
    for field_value in numeric_fields:
        assert isinstance(field_value, Decimal)
        assert not isinstance(field_value, float)

    # Ensure every dumped field has no float anywhere
    for value in asdict(signal).values():
        assert not isinstance(value, float)


def test_calculate_gross_spread_rejects_non_positive_ask() -> None:
    """Guard against division by zero or negative ask prices."""
    with pytest.raises(ValueError, match="strictly positive"):
        ArbitrageStrategy.calculate_gross_spread(Decimal("0"), Decimal("100"))

    with pytest.raises(ValueError, match="strictly positive"):
        ArbitrageStrategy.calculate_gross_spread(Decimal("-1"), Decimal("100"))
