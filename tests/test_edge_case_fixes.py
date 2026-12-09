"""Regression tests for Step 2 P0 arithmetic and edge-case fixes."""

from decimal import Decimal

from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    ExchangeRulesRegistry,
)
from arb_bot.core.execution_pipeline import ExecutionScheduler
from arb_bot.core.latency import SyntheticLatencyModel
from arb_bot.core.market_impact import DepthAwareSlippageFillModel
from arb_bot.core.models import Quote
from arb_bot.core.portfolio import PortfolioLedger
from arb_bot.core.types import ZERO, ExchangeId, Side


def test_execution_scheduler_arrival_metrics_guards_zero_prices() -> None:
    """_compute_arrival_metrics must not raise ZeroDivisionError on zero prices."""
    scheduler = ExecutionScheduler(
        latency_model=SyntheticLatencyModel(),
        trade_size_usdt=Decimal("50"),
    )
    net_spread, est_profit = scheduler._compute_arrival_metrics(
        buy_price=ZERO,
        sell_price=Decimal("100"),
        buy_fee_rate=Decimal("0.001"),
        sell_fee_rate=Decimal("0.001"),
    )
    assert net_spread == Decimal("-0.002")
    assert est_profit == ZERO

    net_spread_sell_zero, est_profit_sell_zero = scheduler._compute_arrival_metrics(
        buy_price=Decimal("100"),
        sell_price=ZERO,
        buy_fee_rate=Decimal("0.001"),
        sell_fee_rate=Decimal("0.001"),
    )
    assert net_spread_sell_zero == Decimal("-0.002")
    assert est_profit_sell_zero == ZERO


def test_depth_aware_slippage_model_enforces_limit_price() -> None:
    """DepthAwareSlippageFillModel must reject missed BBO limits and cap multi-level walks."""
    quote = Quote(
        exchange=ExchangeId.BINANCE,
        symbol="SOL/USDT",
        bid_price=Decimal("100.00"),
        bid_volume=Decimal("2"),
        ask_price=Decimal("100.10"),
        ask_volume=Decimal("2"),
        timestamp_ms=1_730_000_000_000,
    )
    model = DepthAwareSlippageFillModel(
        level_step_bps=Decimal("100"),  # 1% step per synthetic level
        partial_fill_only=False,
        max_depth_multiplier=Decimal("10"),
    )

    # Buy limit below best ask -> rejected immediately at BBO
    missed_buy = model.simulate_fill(
        Side.BUY,
        quote,
        Decimal("1"),
        limit_price=Decimal("100.05"),
    )
    assert missed_buy.filled_volume == ZERO
    assert missed_buy.fully_filled is False
    assert "missed buy BBO" in (missed_buy.reason or "")

    # Sell limit above best bid -> rejected immediately at BBO
    missed_sell = model.simulate_fill(
        Side.SELL,
        quote,
        Decimal("1"),
        limit_price=Decimal("100.05"),
    )
    assert missed_sell.filled_volume == ZERO
    assert missed_sell.fully_filled is False
    assert "missed sell BBO" in (missed_sell.reason or "")

    # Multi-level buy walk: lvl 0 = 100.10 (2 units), lvl 1 = 101.101 (2 units), lvl 2 = 102.102 (> 101.50 limit)
    capped_buy = model.simulate_fill(
        Side.BUY,
        quote,
        Decimal("6"),
        limit_price=Decimal("101.50"),
    )
    assert capped_buy.filled_volume == Decimal("4")
    assert capped_buy.fully_filled is False
    assert "Limit price 101.50 reached" in (capped_buy.reason or "")

    # Multi-level sell walk: lvl 0 = 100.00 (2 units), lvl 1 = 99.00 (2 units), lvl 2 = 98.00 (< 98.50 limit)
    capped_sell = model.simulate_fill(
        Side.SELL,
        quote,
        Decimal("6"),
        limit_price=Decimal("98.50"),
    )
    assert capped_sell.filled_volume == Decimal("4")
    assert capped_sell.fully_filled is False
    assert "Limit price 98.50 reached" in (capped_sell.reason or "")


def test_portfolio_multi_donor_rebalance_charges_flat_fee_for_all_donors() -> None:
    """Every donor transfer in a multi-donor rebalance must incur its flat withdrawal fee."""
    registry = ExchangeRulesRegistry(default_exchange_withdraw_processing_ms=0)
    for ex in (ExchangeId.BINANCE, ExchangeId.BYBIT, ExchangeId.OKX):
        registry.update_wallet_rules(
            CoinTransferRules(
                exchange=ex,
                asset="USDT",
                deposit_enabled=True,
                withdraw_enabled=True,
                networks=(
                    CoinNetworkInfo(
                        network="TRC20",
                        deposit_enabled=True,
                        withdraw_enabled=True,
                        withdraw_fee=Decimal("2"),
                        min_confirm=1,
                    ),
                ),
            )
        )

    ledger = PortfolioLedger(
        exchanges=(ExchangeId.BINANCE, ExchangeId.BYBIT, ExchangeId.OKX),
        pairs=("SOL/USDT",),
        initial_balances={
            ExchangeId.BINANCE: {"USDT": Decimal("0"), "SOL": Decimal("10")},
            ExchangeId.BYBIT: {"USDT": Decimal("60"), "SOL": Decimal("10")},
            ExchangeId.OKX: {"USDT": Decimal("60"), "SOL": Decimal("10")},
        },
        auto_rebalance=True,
        rebalance_delay_ms=0,
        rebalance_fee_pct=ZERO,
        rules_registry=registry,
    )

    res = ledger.ensure_funds_or_rebalance(
        buy_exchange=ExchangeId.BINANCE,
        sell_exchange=ExchangeId.BYBIT,
        base_asset="SOL",
        quote_asset="USDT",
        required_quote_on_buy=Decimal("90"),
        required_base_on_sell=Decimal("1"),
        now_ms=1_730_000_000_000,
    )
    assert len(res.events) == 2
    assert all(ev.fee_amount == Decimal("2") for ev in res.events)
    assert res.events[0].receive_amount + res.events[1].receive_amount == Decimal("90")

    settled = ledger.process_pending_transfers(1_730_000_000_000 + 3000)
    assert len(settled) == 2
    assert ledger.get_balance(ExchangeId.BINANCE, "USDT") == Decimal("90")
    # Total sent from BYBIT + OKX minus 2*2=4 flat fees equals BINANCE USDT
    total_remaining = (
        ledger.get_balance(ExchangeId.BINANCE, "USDT")
        + ledger.get_balance(ExchangeId.BYBIT, "USDT")
        + ledger.get_balance(ExchangeId.OKX, "USDT")
    )
    assert total_remaining == Decimal("116")
    settled_fees = ledger.pop_settled_rebalance_fees()
    assert len(settled_fees) == 2
    assert sum((f.fee_usdt for f in settled_fees), ZERO) == Decimal("4")
