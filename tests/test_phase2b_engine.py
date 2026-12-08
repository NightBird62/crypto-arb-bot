"""Unit and integration tests for Phase 2B: MarketState, Strategy, Risk, SQLite, PaperExecutor, Engine."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import time

import aiosqlite
import pytest

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.services.engine import (
    TradeCooldownTracker,
    load_config,
    process_quote,
    run_engine,
)


def _now_ms() -> int:
    return int(time.time() * 1000)


def _make_quote(
    exchange: str,
    symbol: str,
    bid: str,
    ask: str,
    ts_ms: int | None = None,
) -> Quote:
    return Quote(
        exchange=exchange,
        symbol=symbol,
        bid_price=Decimal(bid),
        bid_volume=Decimal("25.0"),
        ask_price=Decimal(ask),
        ask_volume=Decimal("25.0"),
        timestamp_ms=ts_ms if ts_ms is not None else _now_ms(),
    )


def test_market_state_update_and_freshness(monkeypatch: pytest.MonkeyPatch) -> None:
    fixed_now_s = 1_730_000_000.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_000_000

    state = MarketState()
    fresh_quote = _make_quote("binance", "SOL/USDT", "150.00", "150.10", ts_ms=now_ms - 500)
    boundary_quote = _make_quote("bybit", "SOL/USDT", "150.20", "150.30", ts_ms=now_ms - 2000)
    stale_quote = _make_quote("bybit", "LINK/USDT", "18.00", "18.05", ts_ms=now_ms - 2001)

    state.update_quote(fresh_quote)
    state.update_quote(boundary_quote)
    state.update_quote(stale_quote)

    assert state.quotes["SOL/USDT"]["binance"] == fresh_quote
    assert state.quotes["SOL/USDT"]["bybit"] == boundary_quote
    assert state.is_quote_fresh(fresh_quote, max_age_ms=2000, now_ms=now_ms) is True
    assert state.is_quote_fresh(boundary_quote, max_age_ms=2000, now_ms=now_ms) is True
    assert state.is_quote_fresh(stale_quote, max_age_ms=2000, now_ms=now_ms) is False


def test_arbitrage_strategy_both_directions_and_stale_or_low_spread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fixed_now_s = 1_730_000_010.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_010_000

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50.0"),
        default_taker_fee=Decimal("0.001"),
    )
    state = MarketState()

    # Only single exchange quote -> no signal
    state.update_quote(_make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms))
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # Gross spread = (100.30 - 100.00) / 100.00 = 0.0030 (0.30%)
    # Net spread = 0.0030 - (0.001 + 0.001) = 0.0010 (0.10% >= 0.05%)
    state.update_quote(_make_quote("bybit", "SOL/USDT", "100.30", "100.40", ts_ms=now_ms))
    sig1 = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert sig1 is not None
    assert sig1.buy_exchange == "binance"
    assert sig1.sell_exchange == "bybit"
    assert sig1.buy_price == Decimal("100.00")
    assert sig1.sell_price == Decimal("100.30")
    assert sig1.spread_net_pct == Decimal("0.10")
    assert sig1.estimated_profit_usdt == Decimal("0.049850")

    # Reverse direction: Bybit ask 100.00 -> Binance bid 100.35 (net 0.15%)
    state.update_quote(_make_quote("bybit", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms))
    state.update_quote(_make_quote("binance", "SOL/USDT", "100.35", "100.45", ts_ms=now_ms))
    sig2 = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert sig2 is not None
    assert sig2.buy_exchange == "bybit"
    assert sig2.sell_exchange == "binance"
    assert sig2.spread_net_pct == Decimal("0.15")

    # Spread below threshold: gross 0.24% - 0.20% fees = 0.04% < 0.05%
    state.update_quote(_make_quote("binance", "SOL/USDT", "100.24", "100.30", ts_ms=now_ms))
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # Stale quote on one exchange -> no signal even with large spread
    state.update_quote(
        _make_quote("binance", "SOL/USDT", "101.00", "101.10", ts_ms=now_ms - 2500)
    )
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # Float rejection in constructor
    with pytest.raises(ValueError):
        ArbitrageStrategy(min_spread_pct=0.05)  # type: ignore[arg-type]


def test_risk_manager_spread_size_and_sliding_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    current_s = 1_730_000_100.0
    monkeypatch.setattr(time, "time", lambda: current_s)

    risk = RiskManager(
        min_spread_pct=Decimal("0.05"),
        max_trades_per_min=2,
        trade_size_usdt=Decimal("50.0"),
        max_trade_size_usdt=Decimal("100.0"),
    )

    valid_signal = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.30"),
        spread_net_pct=Decimal("0.10"),
        estimated_profit_usdt=Decimal("0.05"),
        timestamp_ms=1_730_000_100_000,
    )
    low_spread_signal = replace(valid_signal, spread_net_pct=Decimal("0.04"))

    # Rejected signal must NOT consume rate limit quota
    assert bool(risk.check(low_spread_signal, now_ms=int(current_s * 1000))) is False
    assert (
        bool(
            risk.check(
                valid_signal,
                now_ms=int(current_s * 1000),
                trade_size_usdt=Decimal("150.0"),
            )
        )
        is False
    )

    # 2 valid signals within 60s succeed; 3rd is blocked by rate limiter
    assert bool(risk.check(valid_signal, now_ms=int(current_s * 1000))) is True
    risk.commit(int(current_s * 1000))
    current_s += 10.0
    assert bool(risk.check(valid_signal, now_ms=int(current_s * 1000))) is True
    risk.commit(int(current_s * 1000))
    current_s += 10.0
    assert bool(risk.check(valid_signal, now_ms=int(current_s * 1000))) is False

    # Advance past 60s from first trade -> 1 slot opens up
    current_s += 41.0  # 61s after first trade, 51s after second
    assert bool(risk.check(valid_signal, now_ms=int(current_s * 1000))) is True
    risk.commit(int(current_s * 1000))
    assert bool(risk.check(valid_signal, now_ms=int(current_s * 1000))) is False


@pytest.mark.asyncio
async def test_sqlite_repository_schema_and_decimal_text_precision(tmp_path: Path) -> None:
    db_file = tmp_path / "data" / "trades.db"
    executor = PaperExecutor(trade_size_usdt=Decimal("50.0"))
    signal = TradeSignal(
        pair="ARB/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("1.05000000"),
        sell_price=Decimal("1.05350000"),
        spread_net_pct=Decimal("0.13333333"),
        estimated_profit_usdt=Decimal("0.06666667"),
        timestamp_ms=1_730_000_200_000,
    )
    exec_result = await executor.execute_arbitrage(signal)

    async with SqliteRepository(db_path=db_file) as repo:
        await repo.save_trade(exec_result)
        recent = await repo.get_recent_trades(limit=5)

    assert len(recent) == 1
    restored = recent[0]
    assert restored == exec_result
    assert isinstance(restored.executed_buy_price, Decimal)
    assert isinstance(restored.net_pnl_usdt, Decimal)

    # Directly inspect SQLite column types and values
    async with aiosqlite.connect(db_file) as raw_conn:
        async with raw_conn.execute(
            "SELECT pair, typeof(buy_price), typeof(sell_price), typeof(volume), "
            "typeof(net_pnl_usdt), typeof(fees_total_usdt), success FROM trades"
        ) as cur:
            row = await cur.fetchone()

    assert row is not None
    assert row[0] == "ARB/USDT"
    assert row[1:6] == ("text", "text", "text", "text", "text")
    assert row[6] == 1


@pytest.mark.asyncio
async def test_paper_executor_accounting_and_insufficient_balance() -> None:
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_usdt_balance=Decimal("1000"),
        initial_crypto_balance=Decimal("1000"),
        default_taker_fee=Decimal("0.001"),
    )

    signal = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.30"),
        spread_net_pct=Decimal("0.10"),
        estimated_profit_usdt=Decimal("0.05"),
        timestamp_ms=_now_ms(),
    )

    usdt_before = executor.get_balance("binance", "USDT") + executor.get_balance("bybit", "USDT")
    sol_before = executor.get_balance("binance", "SOL") + executor.get_balance("bybit", "SOL")

    result = await executor.execute_arbitrage(signal)
    assert result.success is True
    assert result.volume == Decimal("0.50000000")
    assert result.fees_total_usdt == Decimal("0.1001500000000")
    assert result.net_pnl_usdt == Decimal("0.0498500000000")

    usdt_after = executor.get_balance("binance", "USDT") + executor.get_balance("bybit", "USDT")
    sol_after = executor.get_balance("binance", "SOL") + executor.get_balance("bybit", "SOL")

    assert usdt_after - usdt_before == result.net_pnl_usdt
    assert sol_after == sol_before

    # Insufficient USDT balance case leaves wallets untouched
    low_executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={"binance": {"USDT": Decimal("10"), "SOL": Decimal("5")}},
    )
    failed = await low_executor.execute_arbitrage(signal)
    assert failed.success is False
    assert failed.error_message is not None
    assert low_executor.get_balance("binance", "USDT") == Decimal("10")


@pytest.mark.asyncio
async def test_engine_pipeline_and_graceful_shutdown(tmp_path: Path) -> None:
    now_ms = _now_ms()
    quotes = [
        _make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms),
        _make_quote("bybit", "SOL/USDT", "100.35", "100.45", ts_ms=now_ms),
    ]

    class InMemoryBus(MessageBus):
        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            quotes.append(quote)

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            for item in quotes:
                yield item

    config = load_config("config/config.yaml")
    db_file = tmp_path / "engine_trades.db"
    config["storage"] = {"db_path": str(db_file)}
    config["risk"]["min_spread_pct"] = "0.05"
    config["simulation"]["latency_mode"] = "hybrid"

    bus = InMemoryBus()
    executor = PaperExecutor(trade_size_usdt=Decimal("50.0"))
    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    stop_event = asyncio.Event()
    await run_engine(
        config,
        redis_bus=bus,
        executor=executor,
        repository=repo,
        stop_event=stop_event,
    )

    saved = await repo.get_recent_trades(limit=10)
    await repo.close()

    assert len(saved) == 1
    assert saved[0].success is True
    assert saved[0].buy_exchange == "binance"
    assert saved[0].sell_exchange == "bybit"
    assert saved[0].net_pnl_usdt > Decimal("0")

    # Verify process_quote helper directly as well
    state = MarketState()
    strat = ArbitrageStrategy()
    risk = RiskManager()
    async with SqliteRepository(db_path=":memory:") as mem_repo:
        res1 = await process_quote(quotes[0], state, strat, risk, executor, mem_repo)
        res2 = await process_quote(quotes[1], state, strat, risk, executor, mem_repo)
        assert res1 is None
        assert res2 is not None and res2.success is True


@pytest.mark.asyncio
async def test_engine_bootstraps_market_state_and_resumes_stream_id(tmp_path: Path) -> None:
    now_ms = _now_ms()
    cached_bybit = _make_quote("bybit", "ARB/USDT", "1.0040", "1.0050", ts_ms=now_ms - 500)
    live_binance = _make_quote("binance", "ARB/USDT", "0.9990", "1.0000", ts_ms=now_ms)

    class BootstrappableBus(MessageBus):
        def __init__(self) -> None:
            self.resumed_start_id: str | None = None

        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def fetch_latest_quotes(self, count: int = 500) -> tuple[list[Quote], str | None]:
            return [cached_bybit], "1730000000000-42"

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            self.resumed_start_id = start_id
            yield live_binance

    config = load_config("config/config.yaml")
    db_file = tmp_path / "bootstrap_trades.db"
    config["storage"] = {"db_path": str(db_file)}
    config["risk"]["min_spread_pct"] = "0.20"
    config["risk"]["max_quote_skew_ms"] = 600
    config["simulation"]["latency_mode"] = "hybrid"

    bus = BootstrappableBus()
    executor = PaperExecutor(trade_size_usdt=Decimal("50.0"))
    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    await run_engine(
        config,
        redis_bus=bus,
        executor=executor,
        repository=repo,
        stop_event=asyncio.Event(),
    )

    saved = await repo.get_recent_trades(limit=10)
    await repo.close()

    assert bus.resumed_start_id == "1730000000000-42"
    assert len(saved) == 1
    assert saved[0].buy_exchange == "binance"
    assert saved[0].sell_exchange == "bybit"
    assert saved[0].success is True


@pytest.mark.asyncio
async def test_failed_execution_does_not_starve_other_pairs_and_cooldown_dedups(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    current_s = 1_730_000_500.0
    monkeypatch.setattr(time, "time", lambda: current_s)
    now_ms = int(current_s * 1000)

    state = MarketState()
    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50.0"),
        default_taker_fee=Decimal("0.001"),
    )
    # Tight rate limit of 1 trade/min to prove failed RUNE execution does not consume the slot
    risk = RiskManager(
        min_spread_pct=Decimal("0.05"),
        max_trades_per_min=1,
        trade_size_usdt=Decimal("50.0"),
    )
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "RUNE": Decimal("100"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "RUNE": Decimal("1"), "SOL": Decimal("10")},
        },
        auto_rebalance=False,
    )
    tracker = TradeCooldownTracker(
        pair_cooldown_ms=5000,
        same_quote_cooldown_ms=30_000,
        failure_cooldown_ms=30_000,
    )

    async with SqliteRepository(db_path=":memory:") as repo:
        # RUNE/USDT signal fails due to insufficient RUNE on bybit
        await process_quote(
            _make_quote("bybit", "RUNE/USDT", "0.5860", "0.5870", ts_ms=now_ms),
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=tracker,
            now_ms=now_ms,
        )
        res_rune_fail = await process_quote(
            _make_quote("binance", "RUNE/USDT", "0.5790", "0.5800", ts_ms=now_ms),
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=tracker,
            now_ms=now_ms,
        )
        assert res_rune_fail is not None
        assert res_rune_fail.success is False

        # Subsequent RUNE quote within failure_cooldown_ms is suppressed without hitting DB
        res_rune_suppressed = await process_quote(
            _make_quote("binance", "RUNE/USDT", "0.5790", "0.5800", ts_ms=now_ms + 500),
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=tracker,
            now_ms=now_ms + 500,
        )
        assert res_rune_suppressed is None

        # SOL/USDT must STILL succeed because failed RUNE trade did NOT consume the 1/min slot
        await process_quote(
            _make_quote("bybit", "SOL/USDT", "100.40", "100.50", ts_ms=now_ms),
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=tracker,
            now_ms=now_ms,
        )
        res_sol = await process_quote(
            _make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms),
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=tracker,
            now_ms=now_ms,
        )
        assert res_sol is not None
        assert res_sol.success is True

        # Unchanged SOL refresh quote within same_quote_cooldown_ms is suppressed
        current_s += 6.0
        now_ms = int(current_s * 1000)
        res_sol_dup = await process_quote(
            _make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms),
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=tracker,
            now_ms=now_ms,
        )
        assert res_sol_dup is None

        recent = await repo.get_recent_trades(limit=10)
        assert len(recent) == 2
        assert sum(1 for r in recent if r.success) == 1
