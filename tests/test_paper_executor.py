"""Paper trading portfolio simulation tests for PaperExecutor (Phase 3)."""

from dataclasses import asdict
from decimal import Decimal
import time

import pytest

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.core.models import TradeSignal


def _make_signal(
    pair: str = "SOL/USDT",
    buy_exchange: str = "binance",
    sell_exchange: str = "bybit",
    buy_price: str = "100.00",
    sell_price: str = "100.50",
    spread_net_pct: str = "0.30",
    estimated_profit_usdt: str = "0.15",
) -> TradeSignal:
    return TradeSignal(
        pair=pair,
        buy_exchange=buy_exchange,
        sell_exchange=sell_exchange,
        buy_price=Decimal(buy_price),
        sell_price=Decimal(sell_price),
        spread_net_pct=Decimal(spread_net_pct),
        estimated_profit_usdt=Decimal(estimated_profit_usdt),
        timestamp_ms=int(time.time() * 1000),
    )


@pytest.mark.asyncio
async def test_virtual_arbitrage_execution_and_usdt_balance_with_taker_fees() -> None:
    """Verify virtual arbitrage execution and exact USDT balance updates after both taker fees."""
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_usdt_balance=Decimal("1000.0"),
        initial_crypto_balance=Decimal("10.0"),
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
    )

    signal = _make_signal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price="100.00",
        sell_price="100.50",
        spread_net_pct="0.30",
        estimated_profit_usdt="0.15",
    )

    result = await executor.execute_arbitrage(signal)

    # Volume = 50.0 / 100.00 = 0.50000000 SOL
    expected_volume = Decimal("0.50000000")
    # Buy leg (binance): notional = 50.00, taker fee (0.1%) = 0.05000 -> total debit = 50.05000
    expected_buy_notional = expected_volume * Decimal("100.00")
    expected_buy_fee = expected_buy_notional * Decimal("0.001")
    # Sell leg (bybit): notional = 50.25, taker fee (0.1%) = 0.05025 -> net credit = 50.19975
    expected_sell_notional = expected_volume * Decimal("100.50")
    expected_sell_fee = expected_sell_notional * Decimal("0.001")

    expected_fees_total = expected_buy_fee + expected_sell_fee
    expected_net_pnl = (expected_sell_notional - expected_buy_notional) - expected_fees_total

    assert result.success is True
    assert result.error_message is None
    assert result.buy_exchange == "binance"
    assert result.sell_exchange == "bybit"
    assert result.executed_buy_price == Decimal("100.00")
    assert result.executed_sell_price == Decimal("100.50")
    assert result.volume == expected_volume
    assert result.fees_total_usdt == expected_fees_total
    assert result.net_pnl_usdt == expected_net_pnl

    # Verify per-exchange USDT balances include taker fees on both legs
    assert executor.get_balance("binance", "USDT") == (
        Decimal("1000.0") - (expected_buy_notional + expected_buy_fee)
    )
    assert executor.get_balance("bybit", "USDT") == (
        Decimal("1000.0") + (expected_sell_notional - expected_sell_fee)
    )

    # Verify aggregate USDT delta equals exact net PnL
    total_usdt_after = (
        executor.get_balance("binance", "USDT") + executor.get_balance("bybit", "USDT")
    )
    assert total_usdt_after == Decimal("2000.0") + expected_net_pnl

    # Verify base asset (SOL) shifted between exchanges with zero net inventory drift
    assert executor.get_balance("binance", "SOL") == Decimal("10.50000000")
    assert executor.get_balance("bybit", "SOL") == Decimal("9.50000000")

    # Verify no float types leak into ExecutionResult
    for val in asdict(result).values():
        assert not isinstance(val, float)


@pytest.mark.asyncio
async def test_paper_executor_asymmetric_taker_fees() -> None:
    """Verify exact USDT accounting when buy and sell exchanges have different taker fees."""
    executor = PaperExecutor(
        trade_size_usdt=Decimal("100.0"),
        initial_usdt_balance=Decimal("500.0"),
        initial_crypto_balance=Decimal("20.0"),
        taker_fees={"binance": Decimal("0.00075"), "bybit": Decimal("0.00100")},
    )

    signal = _make_signal(
        pair="LINK/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price="20.00",
        sell_price="20.10",
        spread_net_pct="0.325",
        estimated_profit_usdt="0.325",
    )

    result = await executor.execute_arbitrage(signal)

    # Volume = 100.0 / 20.00 = 5.00000000 LINK
    # Buy notional = 100.00, fee = 0.07500 -> debit = 100.07500
    # Sell notional = 100.50, fee = 0.10050 -> credit = 100.39950
    # Total fees = 0.17550, Gross PnL = 0.50, Net PnL = 0.32450
    assert result.success is True
    assert result.volume == Decimal("5.00000000")
    assert result.fees_total_usdt == Decimal("0.1755000000000")
    assert result.net_pnl_usdt == Decimal("0.3245000000000")
    assert executor.get_balance("binance", "USDT") == Decimal("399.9250000000000")
    assert executor.get_balance("bybit", "USDT") == Decimal("600.3995000000000")


@pytest.mark.asyncio
async def test_paper_executor_rejects_insufficient_usdt_or_base_reserve() -> None:
    """Ensure failed executions do not mutate virtual balances."""
    signal = _make_signal(buy_price="100.00", sell_price="100.50")

    # Insufficient USDT on buy exchange (need 50.05 USDT, have 50.00 USDT)
    low_usdt_exec = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("50.00"), "SOL": Decimal("10.0")},
            "bybit": {"USDT": Decimal("1000.0"), "SOL": Decimal("10.0")},
        },
    )
    res_usdt = await low_usdt_exec.execute_arbitrage(signal)
    assert res_usdt.success is False
    assert res_usdt.error_message is not None
    assert "Insufficient USDT" in res_usdt.error_message
    assert low_usdt_exec.get_balance("binance", "USDT") == Decimal("50.00")
    assert low_usdt_exec.get_balance("bybit", "USDT") == Decimal("1000.0")

    # Insufficient base asset reserve on sell exchange (need 0.5 SOL, have 0.25 SOL)
    low_sol_exec = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000.0"), "SOL": Decimal("10.0")},
            "bybit": {"USDT": Decimal("1000.0"), "SOL": Decimal("0.25")},
        },
    )
    res_sol = await low_sol_exec.execute_arbitrage(signal)
    assert res_sol.success is False
    assert res_sol.error_message is not None
    assert "Insufficient SOL" in res_sol.error_message
    assert low_sol_exec.get_balance("binance", "USDT") == Decimal("1000.0")
    assert low_sol_exec.get_balance("bybit", "SOL") == Decimal("0.25")


@pytest.mark.asyncio
async def test_paper_executor_auto_rebalance_conserves_total_portfolio() -> None:
    """Verify auto_rebalance shifts surplus across exchanges while conserving total balances."""
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("120.0"), "RUNE": Decimal("0")},
            "bybit": {"USDT": Decimal("200.0"), "RUNE": Decimal("300.0")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        auto_rebalance=True,
    )

    signal = _make_signal(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price="0.50",
        sell_price="0.51",
        spread_net_pct="1.80",
        estimated_profit_usdt="0.90",
    )

    total_usdt_start = executor.get_balance("binance", "USDT") + executor.get_balance("bybit", "USDT")
    total_rune_start = executor.get_balance("binance", "RUNE") + executor.get_balance("bybit", "RUNE")
    total_net_pnl = Decimal("0")

    # Trades 1-5 each need 100 RUNE (exceeds Bybit's initial 300 RUNE) and $50.05 USDT
    # (exceeds Binance's initial $120 USDT); auto_rebalance shifts surplus back and forth
    # while conserving total portfolio RUNE and exact total USDT + net PnL.
    results = []
    for _ in range(5):
        res = await executor.execute_arbitrage(signal)
        results.append(res)
        if res.success:
            total_net_pnl += res.net_pnl_usdt

    assert all(r.success for r in results)

    total_usdt_end = executor.get_balance("binance", "USDT") + executor.get_balance("bybit", "USDT")
    total_rune_end = executor.get_balance("binance", "RUNE") + executor.get_balance("bybit", "RUNE")

    assert total_rune_end == total_rune_start
    assert total_usdt_end == total_usdt_start + total_net_pnl

    # When total aggregate reserve across all exchanges is insufficient, trade still fails cleanly.
    depleted = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("200.0"), "RUNE": Decimal("40.0")},
            "bybit": {"USDT": Decimal("200.0"), "RUNE": Decimal("40.0")},
        },
        auto_rebalance=True,
    )
    failed = await depleted.execute_arbitrage(signal)
    assert failed.success is False
    assert failed.error_message is not None
    assert "Insufficient RUNE reserve" in failed.error_message
    assert depleted.get_balance("binance", "RUNE") == Decimal("40.0")
    assert depleted.get_balance("bybit", "RUNE") == Decimal("40.0")
