"""Unit and integration tests for arbitrage profitability gating, PnL arithmetic, and zero-spread protection."""

import asyncio
import time
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import pytest

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.exchange_rules import ExchangeRulesRegistry, SymbolTradingRules
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ExecutionStatus
from arb_bot.services.engine import load_config, run_engine


def _quote(
    exchange: str,
    symbol: str,
    bid: str,
    ask: str,
    *,
    vol: str = "1000",
    ts_ms: int,
) -> Quote:
    return Quote(
        exchange=exchange,
        symbol=symbol,
        bid_price=Decimal(bid),
        bid_volume=Decimal(vol),
        ask_price=Decimal(ask),
        ask_volume=Decimal(vol),
        timestamp_ms=ts_ms,
    )


def _book(
    exchange: str,
    symbol: str,
    bids: list[tuple[str, str]],
    asks: list[tuple[str, str]],
    *,
    ts_ms: int,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=exchange,
        symbol=symbol,
        bids=[(Decimal(p), Decimal(v)) for p, v in bids],
        asks=[(Decimal(p), Decimal(v)) for p, v in asks],
        timestamp_ms=ts_ms,
    )


@pytest.mark.asyncio
async def test_positive_spread_with_fees_yields_exact_expected_pnl_both_directions(
    tmp_path: Path,
) -> None:
    """Verify APT/USDT positive gross spread minus fees yields exact positive net_pnl_usdt and persists cleanly."""
    buy_px = Decimal("0.358639027956")
    sell_px = Decimal("0.360100000000")
    vol = Decimal("69.68")
    fee_rate = Decimal("0.001")
    now_ms = 1_733_500_000_000

    gross_pnl, total_fees, expected_net = ArbitrageStrategy.calculate_expected_net_pnl(
        buy_price=buy_px,
        sell_price=sell_px,
        volume=vol,
        buy_fee_rate=fee_rate,
        sell_fee_rate=fee_rate,
    )
    assert gross_pnl == (sell_px - buy_px) * vol
    assert total_fees == (buy_px * vol * fee_rate) + (sell_px * vol * fee_rate)
    assert expected_net == gross_pnl - total_fees
    assert expected_net > Decimal("0.05")

    registry = ExchangeRulesRegistry()
    for ex in ("binance", "bybit"):
        registry.update_symbol_rules(
            SymbolTradingRules(
                exchange=ex,
                symbol="APT/USDT",
                tick_size=Decimal("0.0001"),
                step_size=Decimal("0.01"),
                min_qty=Decimal("0.01"),
                min_notional=Decimal("5"),
            )
        )

    for direction, (buy_ex, sell_ex) in enumerate(
        (("binance", "bybit"), ("bybit", "binance"))
    ):
        for fee_mode in ("quote_always", "base_on_buy"):
            executor = PaperExecutor(
                trade_size_usdt=Decimal("24.9900"),
                initial_balances={
                    "binance": {"USDT": Decimal("1000"), "APT": Decimal("500")},
                    "bybit": {"USDT": Decimal("1000"), "APT": Decimal("500")},
                },
                taker_fees={"binance": fee_rate, "bybit": fee_rate},
                fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
                rules_registry=registry,
                order_type="market",
                fee_currency_mode=fee_mode,
            )
            buy_q = _quote(buy_ex, "APT/USDT", "0.3580", str(buy_px), ts_ms=now_ms)
            sell_q = _quote(sell_ex, "APT/USDT", str(sell_px), "0.3605", ts_ms=now_ms)
            buy_b = _book(buy_ex, "APT/USDT", [("0.3580", "1000")], [(str(buy_px), "1000")], ts_ms=now_ms)
            sell_b = _book(sell_ex, "APT/USDT", [(str(sell_px), "1000")], [("0.3605", "1000")], ts_ms=now_ms)
            sig = TradeSignal(
                pair="APT/USDT",
                buy_exchange=buy_ex,
                sell_exchange=sell_ex,
                buy_price=buy_px,
                sell_price=sell_px,
                spread_net_pct=Decimal("0.20"),
                estimated_profit_usdt=expected_net,
                timestamp_ms=now_ms,
            )
            res = await executor.execute_arbitrage(
                sig,
                buy_quote=buy_q,
                sell_quote=sell_q,
                buy_book=buy_b,
                sell_book=sell_b,
                now_ms=now_ms,
            )
            assert res.success is True
            assert res.volume == vol
            assert res.executed_buy_price == buy_px
            assert res.executed_sell_price == sell_px
            assert res.net_pnl_usdt > Decimal("0")
            # Reconcile exact PnL equation: (sell - buy) * vol - fees == net_pnl
            assert (
                (res.executed_sell_price - res.executed_buy_price) * res.volume - res.fees_total_usdt
                == res.net_pnl_usdt
            )

            if fee_mode == "quote_always":
                assert res.fees_total_usdt == total_fees
                assert res.net_pnl_usdt == expected_net

        # Verify SQLite persistence and summary arithmetic match identically
        db_file = tmp_path / f"apt_pnl_{direction}.db"
        async with SqliteRepository(db_path=db_file) as repo:
            await repo.save_trade(res)
            recent = await repo.get_recent_trades(limit=5)
            summary = await repo.get_profit_summary()
        assert len(recent) == 1
        assert recent[0].net_pnl_usdt == res.net_pnl_usdt
        assert recent[0].fees_total_usdt == res.fees_total_usdt
        assert summary.total_net_pnl_usdt == res.net_pnl_usdt
        assert summary.total_gross_pnl_usdt == res.net_pnl_usdt + res.fees_total_usdt


def test_pre_trade_net_profitability_gate_and_slippage_buffer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject opportunities when Expected Net PnL <= min_profit_threshold_usdt (including slippage buffer)."""
    now_ms = 1_733_500_100_000
    monkeypatch.setattr(time, "time", lambda: now_ms / 1000)

    # Buy @ 100.00, sell @ 100.25, trade_size = 25.00 (vol = 0.25), fees = 0.1% + 0.1%
    # Gross = 0.0625; buy_fee = 0.025, sell_fee = 0.0250625 -> fees = 0.0500625
    # Exact Expected Net PnL = 0.0124375 USDT
    state = MarketState()
    state.update_quote(_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms))
    state.update_quote(_quote("bybit", "SOL/USDT", "100.25", "100.35", ts_ms=now_ms))

    # 1. Threshold 0.01 USDT -> accepted (0.0124375 > 0.01)
    strat_pass = ArbitrageStrategy(
        min_spread_pct=Decimal("0.01"),
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
        min_profit_threshold_usdt=Decimal("0.01"),
    )
    sig = strat_pass.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert sig is not None
    assert sig.estimated_profit_usdt == Decimal("0.0124375")

    # 2. Exact boundary == min_profit_threshold_usdt -> rejected (rule: <= threshold)
    strat_boundary = ArbitrageStrategy(
        min_spread_pct=Decimal("0.01"),
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
        min_profit_threshold_usdt=Decimal("0.0124375"),
    )
    assert strat_boundary.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # 3. Slippage buffer of 5 bps (= 0.0125 USDT on 25 USDT notional) pushes net PnL negative -> rejected
    strat_slip = ArbitrageStrategy(
        min_spread_pct=Decimal("0.01"),
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
        min_profit_threshold_usdt=Decimal("0.0"),
        slippage_buffer_bps=Decimal("5"),
    )
    assert strat_slip.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # 4. RiskManager enforces min_profit_threshold_usdt directly (<= rejected, > accepted)
    risk = RiskManager(
        min_spread_pct=Decimal("0.01"),
        trade_size_usdt=Decimal("25.0"),
        min_profit_threshold_usdt=Decimal("0.0124375"),
    )
    assert bool(risk.check(sig, now_ms=now_ms)) is False

    risk_lower = RiskManager(
        min_spread_pct=Decimal("0.01"),
        trade_size_usdt=Decimal("25.0"),
        min_profit_threshold_usdt=Decimal("0.01"),
    )
    assert bool(risk_lower.check(sig, now_ms=now_ms)) is True


@pytest.mark.asyncio
async def test_zero_spread_and_subcent_pepe_ioc_clamping_prevention() -> None:
    """Reject buy==sell zero spread everywhere and prevent IOC tick rounding from wiping out sub-cent spread."""
    now_ms = 1_733_500_200_000
    state = MarketState()
    state.update_quote(_quote("binance", "PEPE/USDT", "0.00000289", "0.00000290", ts_ms=now_ms))
    state.update_quote(_quote("bybit", "PEPE/USDT", "0.00000290", "0.00000291", ts_ms=now_ms))

    # Even with min_spread_pct=0, zero spread (buy == sell) must never trigger
    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0"),
        max_quote_age_ms=5000,
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
        min_profit_threshold_usdt=Decimal("0"),
    )
    assert strategy.evaluate(state, "PEPE/USDT", now_ms=now_ms) is None

    zero_spread_sig = TradeSignal(
        pair="PEPE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("0.0000029"),
        sell_price=Decimal("0.0000029"),
        spread_net_pct=Decimal("0"),
        estimated_profit_usdt=Decimal("0"),
        timestamp_ms=now_ms,
    )
    risk = RiskManager(
        min_spread_pct=Decimal("0"),
        trade_size_usdt=Decimal("25.0"),
        min_profit_threshold_usdt=Decimal("0"),
    )
    assert bool(risk.check(zero_spread_sig, now_ms=now_ms)) is False

    # PaperExecutor also rejects zero-spread signals directly
    executor = PaperExecutor(
        trade_size_usdt=Decimal("25.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "PEPE": Decimal("100000000")},
            "bybit": {"USDT": Decimal("1000"), "PEPE": Decimal("100000000")},
        },
        pairs=["PEPE/USDT"],
    )
    zero_res = await executor.execute_arbitrage(zero_spread_sig, now_ms=now_ms)
    assert zero_res.success is False
    assert "Zero or negative spread" in (zero_res.error_message or "")

    # Sub-cent PEPE/USDT tick rounding test:
    # Signal submitted at buy=0.00000290, sell=0.00000291 (1 tick = 34.48 bps).
    # With ioc_slippage_bps=15 and tick_size=0.00000001, naive round_down gives 0.000002905635 -> 0.00000290!
    # Clamping must prevent sell_limit_price from dropping to 0.00000290, so 0.00000290 misses IOC cleanly.
    registry = ExchangeRulesRegistry()
    for ex in ("binance", "bybit"):
        registry.update_symbol_rules(
            SymbolTradingRules(
                exchange=ex,
                symbol="PEPE/USDT",
                tick_size=Decimal("0.00000001"),
                step_size=Decimal("1"),
                min_qty=Decimal("1"),
                min_notional=Decimal("1"),
            )
        )
    ioc_executor = PaperExecutor(
        trade_size_usdt=Decimal("25.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "PEPE": Decimal("100000000")},
            "bybit": {"USDT": Decimal("1000"), "PEPE": Decimal("100000000")},
        },
        pairs=["PEPE/USDT"],
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        rules_registry=registry,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("15"),
        unwind_one_leg=False,
    )
    pepe_sig = TradeSignal(
        pair="PEPE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("0.00000290"),
        sell_price=Decimal("0.00000291"),
        spread_net_pct=Decimal("0.14"),
        estimated_profit_usdt=Decimal("0.03"),
        timestamp_ms=now_ms,
    )
    # Arrival book collapsed to zero spread (0.00000290 / 0.00000290):
    # Sell leg must NOT fill at 0.00000290!
    arrival_buy_b = _book(
        "binance",
        "PEPE/USDT",
        [("0.00000289", "50000000")],
        [("0.00000290", "50000000")],
        ts_ms=now_ms,
    )
    arrival_sell_b = _book(
        "bybit",
        "PEPE/USDT",
        [("0.00000290", "50000000")],
        [("0.00000291", "50000000")],
        ts_ms=now_ms,
    )
    clamped_res = await ioc_executor.execute_arbitrage(
        pepe_sig,
        buy_book=arrival_buy_b,
        sell_book=arrival_sell_b,
        submitted_buy_price=Decimal("0.00000290"),
        submitted_sell_price=Decimal("0.00000291"),
        now_ms=now_ms,
    )
    assert clamped_res.success is False
    assert "IOC limit price" in (clamped_res.error_message or "")


@pytest.mark.asyncio
async def test_one_leg_unwind_records_real_unwind_prices_not_phantom_signal_prices(
    tmp_path: Path,
) -> None:
    """Verify APT/USDT and PEPE/USDT unwind results record actual executed/unwind prices and reconcile PnL."""
    now_ms = 1_733_500_300_000
    registry = ExchangeRulesRegistry()
    for ex in ("binance", "bybit"):
        registry.update_symbol_rules(
            SymbolTradingRules(
                exchange=ex,
                symbol="APT/USDT",
                tick_size=Decimal("0.0001"),
                step_size=Decimal("0.01"),
                min_qty=Decimal("0.01"),
                min_notional=Decimal("1"),
            )
        )

    # Scenario A: Sell leg misses IOC (buy_vol > 0, sell_vol == 0) -> unwind sell on buy_exchange
    executor_sell_miss = PaperExecutor(
        trade_size_usdt=Decimal("25.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "APT": Decimal("500")},
            "bybit": {"USDT": Decimal("1000"), "APT": Decimal("500")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        rules_registry=registry,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("5"),
        unwind_one_leg=True,
        fee_currency_mode="quote_always",
    )
    apt_signal = TradeSignal(
        pair="APT/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("0.3586"),
        sell_price=Decimal("0.3601"),
        spread_net_pct=Decimal("0.21"),
        estimated_profit_usdt=Decimal("0.05"),
        timestamp_ms=now_ms,
    )
    # Bybit bid dropped to 0.3580 (misses IOC limit ~0.3599) while Binance ask is 0.3586 and bid is 0.3575
    apt_buy_b = _book("binance", "APT/USDT", [("0.3575", "1000")], [("0.3586", "1000")], ts_ms=now_ms)
    apt_sell_b = _book("bybit", "APT/USDT", [("0.3580", "1000")], [("0.3582", "1000")], ts_ms=now_ms)
    res_a = await executor_sell_miss.execute_arbitrage(
        apt_signal,
        buy_book=apt_buy_b,
        sell_book=apt_sell_b,
        submitted_buy_price=Decimal("0.3586"),
        submitted_sell_price=Decimal("0.3601"),
        now_ms=now_ms,
    )
    assert res_a.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert res_a.success is False
    assert res_a.is_executed is True
    assert res_a.executed_buy_price == Decimal("0.3586")
    # Must record real unwind sell price 0.3575, NOT phantom signal.sell_price 0.3601!
    assert res_a.executed_sell_price == Decimal("0.3575")
    assert res_a.error_message is not None and "One-leg market unwind" in res_a.error_message
    assert (
        (res_a.executed_sell_price - res_a.executed_buy_price) * res_a.volume - res_a.fees_total_usdt
        == res_a.net_pnl_usdt
    )

    # Scenario B: Buy leg misses IOC (sell_vol > 0, buy_vol == 0) -> unwind buy on sell_exchange
    executor_buy_miss = PaperExecutor(
        trade_size_usdt=Decimal("25.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "PEPE": Decimal("100000000")},
            "bybit": {"USDT": Decimal("1000"), "PEPE": Decimal("100000000")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        unwind_one_leg=True,
        fee_currency_mode="quote_always",
    )
    pepe_sig = TradeSignal(
        pair="PEPE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("0.00000289"),
        sell_price=Decimal("0.00000290"),
        spread_net_pct=Decimal("0.14"),
        estimated_profit_usdt=Decimal("0.03"),
        timestamp_ms=now_ms,
    )
    # Binance ask jumped to 0.00000291 (misses IOC buy limit 0.00000289); Bybit bid is 0.00000290, ask is 0.00000291
    pepe_buy_b = _book("binance", "PEPE/USDT", [("0.00000290", "50000000")], [("0.00000291", "50000000")], ts_ms=now_ms)
    pepe_sell_b = _book("bybit", "PEPE/USDT", [("0.00000290", "50000000")], [("0.00000291", "50000000")], ts_ms=now_ms)
    res_b = await executor_buy_miss.execute_arbitrage(
        pepe_sig,
        buy_book=pepe_buy_b,
        sell_book=pepe_sell_b,
        submitted_buy_price=Decimal("0.00000289"),
        submitted_sell_price=Decimal("0.00000290"),
        now_ms=now_ms,
    )
    assert res_b.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert res_b.success is False
    assert res_b.is_executed is True
    # Must record real unwind buy price 0.00000291, NOT phantom 0.00000289 or 0.00000290!
    assert res_b.executed_buy_price == Decimal("0.00000291")
    assert res_b.executed_sell_price == Decimal("0.00000290")
    assert res_b.error_message is not None and "One-leg market unwind" in res_b.error_message
    assert (
        (res_b.executed_sell_price - res_b.executed_buy_price) * res_b.volume - res_b.fees_total_usdt
        == res_b.net_pnl_usdt
    )

    # Scenario C: Partial fill unwind (buy_vol=50, sell_vol=20, unwind_sell=30 @ 0.99) -> weighted avg sell price
    executor_partial = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("50")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("50")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        order_type="market",
        unwind_one_leg=True,
        fee_currency_mode="quote_always",
    )
    sol_sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("1.00"),
        sell_price=Decimal("1.01"),
        spread_net_pct=Decimal("0.80"),
        estimated_profit_usdt=Decimal("0.40"),
        timestamp_ms=now_ms,
    )
    sol_buy_b = _book("binance", "SOL/USDT", [("0.99", "100")], [("1.00", "50")], ts_ms=now_ms)
    sol_sell_b = _book("bybit", "SOL/USDT", [("1.01", "20")], [("1.02", "20")], ts_ms=now_ms)
    res_c = await executor_partial.execute_arbitrage(
        sol_sig,
        buy_book=sol_buy_b,
        sell_book=sol_sell_b,
        now_ms=now_ms,
    )
    assert res_c.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert res_c.success is False
    assert res_c.is_executed is True
    assert res_c.volume == Decimal("50")
    assert res_c.executed_buy_price == Decimal("1.00")
    # Weighted sell price: (20*1.01 + 30*0.99) / 50 = 49.90 / 50 = 0.998
    assert res_c.executed_sell_price == Decimal("0.998")
    assert (
        (res_c.executed_sell_price - res_c.executed_buy_price) * res_c.volume - res_c.fees_total_usdt
        == res_c.net_pnl_usdt
    )

    # Verify SQLite persistence preserves exact unwind records
    async with SqliteRepository(db_path=tmp_path / "unwinds.db") as repo:
        await repo.save_trade(res_a)
        await repo.save_trade(res_b)
        await repo.save_trade(res_c)
        saved = await repo.get_recent_trades(limit=10)
    assert len(saved) == 3
    for row in saved:
        assert (row.executed_sell_price - row.executed_buy_price) * row.volume - row.fees_total_usdt == row.net_pnl_usdt


@pytest.mark.asyncio
async def test_engine_abort_if_unprofitable_on_arrival_blocks_zero_spread_and_below_threshold(
    tmp_path: Path,
) -> None:
    """When abort_if_unprofitable_on_arrival=True, engine aborts orders whose arrival profit <= threshold."""
    cfg = load_config("config/config.yaml")
    db_file = tmp_path / "arrival_gate.db"
    cfg["storage"] = {"db_path": str(db_file)}
    cfg["pairs"] = ["SOL/USDT"]
    cfg["risk"]["min_spread_pct"] = "0.05"
    cfg["risk"]["min_profit_threshold_usdt"] = "0.01"
    cfg["risk"]["slippage_buffer_bps"] = "0"
    cfg["risk"]["enforce_wallet_transfer_checks"] = False
    cfg["simulation"]["latency_mode"] = "static"
    cfg["simulation"]["abort_if_unprofitable_on_arrival"] = True
    cfg["simulation"]["require_healthy_feeds"] = False
    cfg["simulation"]["rest_metadata_sync"] = False
    cfg["simulation"]["exchanges"]["binance"]["base_network_rtt_ms"] = 20
    cfg["simulation"]["exchanges"]["binance"]["order_processing_ms"] = 10
    cfg["simulation"]["exchanges"]["binance"]["fallback_jitter_ms"] = 0
    cfg["simulation"]["exchanges"]["bybit"]["base_network_rtt_ms"] = 20
    cfg["simulation"]["exchanges"]["bybit"]["order_processing_ms"] = 10
    cfg["simulation"]["exchanges"]["bybit"]["fallback_jitter_ms"] = 0

    class ArrivalCollapseBus(MessageBus):
        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            return
            yield  # pragma: no cover

        async def subscribe_market_events(
            self, start_id: str = "$"
        ) -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
            ts = int(time.time() * 1000)
            yield (
                _quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=ts),
                _book("binance", "SOL/USDT", [("99.90", "50")], [("100.00", "50")], ts_ms=ts),
            )
            yield (
                _quote("bybit", "SOL/USDT", "100.40", "100.50", ts_ms=ts),
                _book("bybit", "SOL/USDT", [("100.40", "50")], [("100.50", "50")], ts_ms=ts),
            )
            # Before arrival (20ms), spread collapses to zero (100.00 == 100.00)
            await asyncio.sleep(0.005)
            ts2 = int(time.time() * 1000)
            yield (
                _quote("bybit", "SOL/USDT", "100.00", "100.10", ts_ms=ts2),
                _book("bybit", "SOL/USDT", [("100.00", "50")], [("100.10", "50")], ts_ms=ts2),
            )
            await asyncio.sleep(0.04)

    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()
    await run_engine(cfg, redis_bus=ArrivalCollapseBus(), repository=repo, stop_event=asyncio.Event())
    saved = await repo.get_recent_trades(limit=10)
    await repo.close()

    assert len(saved) == 1
    assert saved[0].success is False
    assert saved[0].volume == Decimal("0")
    assert saved[0].net_pnl_usdt == Decimal("0")
    assert "Spread evaporated on arrival" in (saved[0].error_message or "")
