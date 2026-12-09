"""Comprehensive regression tests for all 12 code-audit runtime and logic fixes."""

import asyncio
import json
import sqlite3
import time
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import aiosqlite
import pytest

from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository, _ProfitSummaryCache
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import BusError, DomainError, ExecutionErrorCode, RepositoryError
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    ExchangeRulesRegistry,
    SymbolTradingRules,
)
from arb_bot.core.execution_pipeline import ExecutionScheduler
from arb_bot.core.interfaces import ExecutionEngine, MessageBus, TradeRepository
from arb_bot.core.latency import SyntheticLatencyModel
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import (
    ExchangeTelemetry,
    ExecutionResult,
    OrderBookSnapshot,
    PortfolioSnapshot,
    Quote,
    TradeSignal,
)
from arb_bot.core.portfolio import PortfolioLedger
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ZERO, ExchangeId, ExecutionStatus
from arb_bot.services.admin import _fetch_cached_from_redis, reset_program
from arb_bot.services.engine import EngineRuntime, process_quote
from arb_bot.services.ingestor import run_ingestor


def _quote(exchange: str, symbol: str, bid: str, ask: str, vol: str, ts_ms: int) -> Quote:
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
    ts_ms: int,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=exchange,
        symbol=symbol,
        bids=[(Decimal(p), Decimal(v)) for p, v in bids],
        asks=[(Decimal(p), Decimal(v)) for p, v in asks],
        timestamp_ms=ts_ms,
    )


# ---------------------------------------------------------------------------
# Item 1: Single clock_offset_ms normalization across WS feeds -> MarketState
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_e2e_feeds_to_market_state_single_clock_offset_normalization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_ms = time.time_ns() // 1_000_000
    binance_offset_ms = 1200
    # Use -2000ms (> max_ws_rtt_ms=1500) to prove feed_delay subtraction avoids false trip.
    bybit_offset_ms = -2000
    bybit_true_delay_ms = 25
    bybit_server_ts = now_ms + bybit_offset_ms - bybit_true_delay_ms

    binance_depth = json.dumps(
        {
            "stream": "solusdt@depth20@100ms",
            "data": {
                "lastUpdateId": 1,
                "bids": [["99.90", "10.0"]],
                "asks": [["100.00", "10.0"]],
            },
        }
    )
    binance_bbo = json.dumps(
        {
            "stream": "solusdt@bookTicker",
            "data": {"s": "SOLUSDT", "b": "99.90", "B": "10.0", "a": "100.00", "A": "10.0"},
        }
    )
    bybit_depth = json.dumps(
        {
            "topic": "orderbook.50.SOLUSDT",
            "type": "snapshot",
            "ts": bybit_server_ts,
            "data": {
                "s": "SOLUSDT",
                "u": 1,
                "b": [["100.60", "10.0"]],
                "a": [["100.70", "10.0"]],
            },
        }
    )

    class _SingleShotWs:
        def __init__(self, payloads: list[str]) -> None:
            self._payloads = list(payloads)

        async def send(self, _msg: str) -> None:
            return None

        async def close(self) -> None:
            return None

        async def recv(self) -> str:
            if self._payloads:
                return self._payloads.pop(0)
            await asyncio.sleep(0.05)
            raise TimeoutError()

    ws_iter = iter(
        [
            _SingleShotWs([binance_depth, binance_bbo]),
            _SingleShotWs([bybit_depth]),
        ]
    )
    monkeypatch.setattr(
        "arb_bot.adapters.exchanges.base_ws.websockets.connect",
        AsyncMock(side_effect=lambda *_args, **_kwargs: next(ws_iter)),
    )

    binance_feed = BinanceFeed(
        pairs=["SOL/USDT"],
        stream_type="depth20",
        enable_realtime_bbo=True,
        max_ws_rtt_ms=1500,
        clock_offset_provider=lambda _ex: binance_offset_ms,
    )
    bybit_feed = BybitFeed(
        pairs=["SOL/USDT"],
        topic_type="orderbook.50",
        max_ws_rtt_ms=1500,
        clock_offset_provider=lambda _ex: bybit_offset_ms,
    )

    b_stream = binance_feed.stream_quotes()
    _ = await anext(b_stream)
    b_quote = await anext(b_stream)
    b_book = binance_feed.get_latest_orderbook("SOL/USDT")
    await binance_feed.disconnect()
    await b_stream.aclose()

    y_stream = bybit_feed.stream_quotes()
    y_quote = await anext(y_stream)
    y_book = bybit_feed.get_latest_orderbook("SOL/USDT")
    y_metrics = bybit_feed.get_latency_metrics()
    await bybit_feed.disconnect()
    await y_stream.aclose()

    assert b_book is not None and y_book is not None
    assert y_quote.timestamp_ms == bybit_server_ts
    assert y_book.timestamp_ms == bybit_server_ts
    assert b_quote.timestamp_ms >= now_ms + binance_offset_ms
    assert y_metrics is not None
    assert y_metrics.feed_delay_ms is not None
    assert 0 <= y_metrics.feed_delay_ms <= 500

    state = MarketState()
    state.set_clock_offset("binance", binance_offset_ms)
    state.set_clock_offset("bybit", bybit_offset_ms)
    state.update_quote(b_quote)
    state.update_orderbook(b_book)
    state.update_quote(y_quote)
    state.update_orderbook(y_book)

    check_now_ms = (time.time_ns() // 1_000_000) + 20
    assert abs(b_quote.timestamp_ms - y_quote.timestamp_ms) > 3000
    assert state.quote_skew_ms(b_quote, y_quote) < 150
    assert state.is_quote_fresh(b_quote, max_age_ms=500, now_ms=check_now_ms)
    assert state.is_quote_fresh(y_quote, max_age_ms=500, now_ms=check_now_ms)

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=500,
        max_quote_skew_ms=150,
        trade_size_usdt=Decimal("25"),
    )
    signal = strategy.evaluate(state, "SOL/USDT", now_ms=check_now_ms)
    assert signal is not None
    assert signal.buy_exchange == ExchangeId.BINANCE
    assert signal.sell_exchange == ExchangeId.BYBIT


# ---------------------------------------------------------------------------
# Item 2: Graceful shutdown awaits in-flight trade persistence before repo.close()
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_engine_graceful_shutdown_waits_for_in_flight_trade_persistence() -> None:
    save_started = asyncio.Event()
    allow_save_finish = asyncio.Event()
    stop_event = asyncio.Event()

    class _SlowRepo(TradeRepository):
        def __init__(self) -> None:
            self.closed = False
            self.saved: list[ExecutionResult] = []
            self.closed_before_save_finished = False

        async def save_trade(self, result: ExecutionResult) -> None:
            save_started.set()
            await allow_save_finish.wait()
            if self.closed:
                self.closed_before_save_finished = True
            self.saved.append(result)

        async def get_recent_trades(
            self, limit: int, *, status: ExecutionStatus | None = None
        ) -> list[ExecutionResult]:
            return list(self.saved)[:limit]

        async def close(self) -> None:
            self.closed = True

    class _TwoQuoteBus(MessageBus):
        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            now_ms = time.time_ns() // 1_000_000
            yield _quote("binance", "SOL/USDT", "99.90", "100.00", "10", now_ms)
            yield _quote("bybit", "SOL/USDT", "100.60", "100.70", "10", now_ms)
            await stop_event.wait()

    repo = _SlowRepo()
    cfg = AppConfig.from_mapping(
        {
            "pairs": ["SOL/USDT"],
            "risk": {
                "min_spread_pct": "0.05",
                "enforce_wallet_transfer_checks": False,
            },
            "simulation": {"enabled": False},
        }
    )

    runtime = EngineRuntime(
        cfg,
        config_path=None,
        bus=_TwoQuoteBus(),
        owns_bus=False,
        executor=PaperExecutor.from_config(cfg),
        repository=repo,
        owns_repo=True,
        stop_event=stop_event,
        latency_model=None,
        fill_model=RealOrderBookFillModel(),
        simulation_enabled=False,
        rules_registry=None,
        rest_client=None,
        rest_rate_limiter=None,
    )
    engine_task = asyncio.create_task(runtime.run(register_signals=False))
    await asyncio.wait_for(save_started.wait(), timeout=2.0)

    # Trigger graceful shutdown while save_trade is mid-flight
    stop_event.set()
    await asyncio.sleep(0.05)
    assert repo.closed is False

    allow_save_finish.set()
    await asyncio.wait_for(engine_task, timeout=2.0)

    assert repo.closed is True
    assert repo.closed_before_save_finished is False
    assert len(repo.saved) == 1


# ---------------------------------------------------------------------------
# Item 3: Full ExecutionScheduler rejects/skips instead of zero-latency fallback
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_process_quote_skips_instead_of_bypassing_when_scheduler_full() -> None:
    now_ms = 1_730_000_000_000
    state = MarketState()
    state.update_quote(_quote("binance", "SOL/USDT", "99.90", "100.00", "10", now_ms))
    state.update_quote(_quote("bybit", "SOL/USDT", "100.60", "100.70", "10", now_ms))
    state.update_quote(_quote("binance", "ARB/USDT", "0.999", "1.000", "500", now_ms))

    strategy = ArbitrageStrategy(min_spread_pct=Decimal("0.05"), trade_size_usdt=Decimal("25"))
    risk = RiskManager(min_spread_pct=Decimal("0.05"), trade_size_usdt=Decimal("25"))
    scheduler = ExecutionScheduler(
        latency_model=SyntheticLatencyModel(),
        max_pending_orders=1,
        trade_size_usdt=Decimal("25"),
    )

    class _SpyExecutor(ExecutionEngine):
        def __init__(self) -> None:
            self.calls = 0

        async def execute_arbitrage(self, signal: TradeSignal, **_kwargs: object) -> ExecutionResult:
            self.calls += 1
            raise AssertionError("execute_arbitrage must not be called when scheduler is full")

    class _SpyRepo(TradeRepository):
        def __init__(self) -> None:
            self.saved: list[ExecutionResult] = []

        async def save_trade(self, result: ExecutionResult) -> None:
            self.saved.append(result)

        async def get_recent_trades(
            self, limit: int, *, status: ExecutionStatus | None = None
        ) -> list[ExecutionResult]:
            return []

    spy_exec = _SpyExecutor()
    spy_repo = _SpyRepo()

    # Fill the single scheduler slot with SOL/USDT
    res1 = await process_quote(
        _quote("bybit", "SOL/USDT", "100.60", "100.70", "10", now_ms),
        market_state=state,
        strategy=strategy,
        risk_manager=risk,
        executor=spy_exec,
        repository=spy_repo,
        scheduler=scheduler,
        now_ms=now_ms,
    )
    assert res1 is None
    assert scheduler.pending_count == 1

    # Second profitable pair hits full scheduler -> must skip without immediate execution
    res2 = await process_quote(
        _quote("bybit", "ARB/USDT", "1.008", "1.009", "500", now_ms),
        market_state=state,
        strategy=strategy,
        risk_manager=risk,
        executor=spy_exec,
        repository=spy_repo,
        scheduler=scheduler,
        now_ms=now_ms,
    )
    assert res2 is None
    assert scheduler.pending_count == 1
    assert spy_exec.calls == 0
    assert spy_repo.saved == []


# ---------------------------------------------------------------------------
# Item 4: SqliteRepository error wrapping, concurrency lock, incremental cache
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_sqlite_repository_error_wrapping_concurrency_and_incremental_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_file = tmp_path / "hardened.db"

    # 1. Incremental cache + PRAGMA data_version external invalidation + concurrency
    async with SqliteRepository(db_path=db_file) as repo:
        rebuild_calls = 0
        orig_rebuild = repo._rebuild_summary_cache

        async def _counting_rebuild(conn: aiosqlite.Connection) -> _ProfitSummaryCache:
            nonlocal rebuild_calls
            rebuild_calls += 1
            return await orig_rebuild(conn)

        monkeypatch.setattr(repo, "_rebuild_summary_cache", _counting_rebuild)

        initial_summary = await repo.get_profit_summary()
        assert initial_summary.total_trades == 0
        assert rebuild_calls == 1

        async def _save_one(idx: int) -> None:
            await repo.save_trade(
                ExecutionResult(
                    signal_id=f"sig-{idx}",
                    pair="SOL/USDT" if idx % 2 == 0 else "ARB/USDT",
                    buy_exchange="binance",
                    sell_exchange="bybit",
                    executed_buy_price=Decimal("100"),
                    executed_sell_price=Decimal("101"),
                    volume=Decimal("0.25"),
                    net_pnl_usdt=Decimal("0.20"),
                    fees_total_usdt=Decimal("0.05"),
                    status=ExecutionStatus.FULL_ARBITRAGE,
                    timestamp_ms=1_730_000_000_000 + idx,
                )
            )

        await asyncio.gather(*(_save_one(i) for i in range(12)), repo.get_profit_summary())
        await repo.save_portfolio_snapshot(
            PortfolioSnapshot(
                timestamp_ms=1_730_000_001_000,
                total_equity_usdt=Decimal("2002.40"),
                initial_equity_usdt=Decimal("2000.00"),
                realized_arb_pnl_usdt=Decimal("2.40"),
                rebalance_fees_usdt=Decimal("0"),
                unrealized_inventory_pnl_usdt=Decimal("0"),
            )
        )

        cached_summary = await repo.get_profit_summary()
        assert rebuild_calls == 1  # Zero full-table scans after writes!
        assert cached_summary.total_trades == 12
        assert cached_summary.realized_arb_pnl_usdt == Decimal("2.40")
        assert cached_summary.total_fees_usdt == Decimal("0.60")
        assert cached_summary.latest_snapshot is not None

        # External SQLite connection mutates DB -> PRAGMA data_version invalidates cache
        with sqlite3.connect(db_file) as ext_conn:
            ext_conn.execute("DELETE FROM trades WHERE id = 'sig-0';")
            ext_conn.commit()

        refreshed_summary = await repo.get_profit_summary()
        assert rebuild_calls == 2
        assert refreshed_summary.total_trades == 11
        assert refreshed_summary.realized_arb_pnl_usdt == Decimal("2.20")

    # 2. Wrapping aiosqlite.Error as RepositoryError(DomainError) & Engine survival
    assert issubclass(RepositoryError, DomainError)
    repo_err_target = SqliteRepository(db_path=tmp_path / "err.db")
    await repo_err_target.initialize()
    assert repo_err_target._conn is not None

    def _raise_locked(*_args: object, **_kwargs: object) -> object:
        raise aiosqlite.OperationalError("database is locked")

    monkeypatch.setattr(repo_err_target._conn, "execute", _raise_locked)
    with pytest.raises(RepositoryError, match="database is locked"):
        await repo_err_target.get_profit_summary()

    # EngineRuntime.persist_mtm_snapshot must catch RepositoryError cleanly
    class _NoopBus(MessageBus):
        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            if False:
                yield  # pragma: no cover

    runtime = EngineRuntime(
        AppConfig(),
        config_path=None,
        bus=_NoopBus(),
        owns_bus=False,
        executor=PaperExecutor(),
        repository=repo_err_target,
        owns_repo=False,
        stop_event=asyncio.Event(),
        latency_model=None,
        fill_model=RealOrderBookFillModel(),
        simulation_enabled=False,
        rules_registry=None,
        rest_client=None,
        rest_rate_limiter=None,
    )
    await runtime.persist_mtm_snapshot(1_730_000_000_000)


# ---------------------------------------------------------------------------
# Item 5: Periodic tasks in quote_loop run on silent Redis stream
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_engine_quote_loop_runs_periodic_tasks_on_silent_stream(
    tmp_path: Path,
) -> None:
    stop_event = asyncio.Event()
    telem_fetches = 0

    class _SilentBus(MessageBus):
        supports_live_telemetry = True

        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            await stop_event.wait()
            if False:
                yield  # pragma: no cover

        async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
            nonlocal telem_fetches
            telem_fetches += 1
            if telem_fetches >= 4:
                stop_event.set()
            return {}

    cfg_file = tmp_path / "silent_cfg.yaml"
    cfg_file.write_text(
        "mode: shadow\npairs:\n  - SOL/USDT\nrisk:\n  min_spread_pct: '0.35'\n"
        "simulation:\n  telemetry_sync_interval_ms: 25\n",
        encoding="utf-8",
    )

    class _SpyExecutor(ExecutionEngine):
        def __init__(self) -> None:
            self.transfer_ticks = 0

        async def execute_arbitrage(self, signal: TradeSignal, **_kwargs: object) -> ExecutionResult:
            raise AssertionError("not called")

        def process_pending_transfers(self, now_ms: int) -> int:
            self.transfer_ticks += 1
            return 0

    class _EmptyRepo(TradeRepository):
        async def save_trade(self, result: ExecutionResult) -> None:
            return None

        async def get_recent_trades(
            self, limit: int, *, status: ExecutionStatus | None = None
        ) -> list[ExecutionResult]:
            return []

    spy_exec = _SpyExecutor()
    cfg = AppConfig.from_mapping(
        {
            "pairs": ["SOL/USDT"],
            "simulation": {"telemetry_sync_interval_ms": 25},
        }
    )
    runtime = EngineRuntime(
        cfg,
        config_path=cfg_file,
        bus=_SilentBus(),
        owns_bus=False,
        executor=spy_exec,
        repository=_EmptyRepo(),
        owns_repo=False,
        stop_event=stop_event,
        latency_model=None,
        fill_model=RealOrderBookFillModel(),
        simulation_enabled=False,
        rules_registry=None,
        rest_client=None,
        rest_rate_limiter=None,
    )
    # Trigger pending reload on silent stream as well
    cfg_file.write_text(
        "mode: shadow\npairs:\n  - SOL/USDT\nrisk:\n  min_spread_pct: '0.45'\n"
        "simulation:\n  telemetry_sync_interval_ms: 25\n",
        encoding="utf-8",
    )
    runtime._pending_config_reload = True

    await asyncio.wait_for(runtime.run(register_signals=False), timeout=2.0)
    assert telem_fetches >= 4
    assert spy_exec.transfer_ticks >= 3
    assert runtime._config.risk.min_spread_pct == Decimal("0.45")


# ---------------------------------------------------------------------------
# Item 6: PaperExecutor propagates update_rate to matched-fill & unwind sims
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_paper_executor_preserves_update_rate_in_matched_and_immediate_unwind() -> None:
    now_ms = 1_730_000_000_000
    fill_model = RealOrderBookFillModel(
        top_of_book_liquidity_ratio=Decimal("1.0"),
        min_top_of_book_liquidity_ratio=Decimal("0.10"),
        queue_haircut_rate_scale=Decimal("0.09"),
    )
    # With update_rate=10 -> effective_top_of_book_ratio = 0.10
    sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("101.00"),
        spread_net_pct=Decimal("0.80"),
        estimated_profit_usdt=Decimal("0.40"),
        timestamp_ms=now_ms,
    )

    # (a) Matched-volume re-simulation with unwind_one_leg=False
    exec_matched = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        fill_model=fill_model,
        unwind_one_leg=False,
        order_type="market",
    )
    res_matched = await exec_matched.execute_arbitrage(
        sig,
        # Buy L0=1.0 (haircut to 0.1 @ 100.00), L1=10.0 @ 100.20; sell L0=2.0 (haircut to 0.2)
        buy_book=_book("binance", "SOL/USDT", [("99.90", "10")], [("100.00", "1.0"), ("100.20", "10.0")], now_ms),
        sell_book=_book("bybit", "SOL/USDT", [("101.00", "2.0")], [("101.10", "10.0")], now_ms),
        now_ms=now_ms,
        update_rate=Decimal("10"),
    )
    assert res_matched.volume == Decimal("0.2")
    # 0.1 @ 100.00 + 0.1 @ 100.20 => VWAP 100.10 (would be 100.00 if update_rate were lost!)
    assert res_matched.executed_buy_price == Decimal("100.10")

    # (b) Immediate unwind (defer_one_leg_unwind=False)
    exec_unwind = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        fill_model=fill_model,
        unwind_one_leg=True,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        fee_currency_mode="quote_always",
    )
    res_unwind = await exec_unwind.execute_arbitrage(
        sig,
        # Buy fills 0.5 @ 100.00; Bybit sell misses IOC; unwind sells 0.5 into Binance bids:
        # L0=1.0 @ 99.90 (haircut to 0.1), L1=2.0 @ 99.50 -> unwind VWAP = (0.1*99.90 + 0.4*99.50)/0.5 = 99.58
        buy_book=_book(
            "binance",
            "SOL/USDT",
            [("99.90", "1.0"), ("99.50", "2.0")],
            [("100.00", "10.0")],
            now_ms,
        ),
        sell_book=_book("bybit", "SOL/USDT", [("100.80", "10.0")], [("101.10", "10.0")], now_ms),
        submitted_buy_price=Decimal("100.00"),
        submitted_sell_price=Decimal("101.00"),
        now_ms=now_ms,
        update_rate=Decimal("10"),
    )
    assert res_unwind.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert res_unwind.executed_sell_price == Decimal("99.58")


# ---------------------------------------------------------------------------
# Item 7: Zero / dust unwind residual is NOT misclassified as ONE_LEG_FAILED
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_paper_executor_zero_unwind_target_not_marked_one_leg_failed() -> None:
    now_ms = 1_730_000_000_000
    sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("101.00"),
        spread_net_pct=Decimal("0.80"),
        estimated_profit_usdt=Decimal("0.40"),
        timestamp_ms=now_ms,
    )

    # (a) buy_vol=0.50, fee=0.02 BASE_ON_BUY -> buy_received=0.49 == sell_vol -> excess=0
    exec_fee_balanced = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        taker_fees={"binance": Decimal("0.02"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        unwind_one_leg=True,
        order_type="market",
        fee_currency_mode="base_on_buy",
    )
    # Buy fills 0.50 (after 2% base fee -> 0.49 SOL received); Bybit sells 0.49 -> excess == 0!
    res_balanced = await exec_fee_balanced.execute_arbitrage(
        sig,
        buy_book=_book("binance", "SOL/USDT", [("99.90", "10")], [("100.00", "0.50")], now_ms),
        sell_book=_book("bybit", "SOL/USDT", [("101.00", "0.49")], [("101.10", "10")], now_ms),
        now_ms=now_ms,
    )
    assert res_balanced.status is ExecutionStatus.FULL_ARBITRAGE
    assert res_balanced.error_code is None

    # (b) One-leg residual rounds below step_size (0.01) to zero
    rules_reg = ExchangeRulesRegistry()
    rules_reg.update_symbol_rules(
        SymbolTradingRules(
            exchange="binance",
            symbol="SOL/USDT",
            tick_size=Decimal("0.01"),
            step_size=Decimal("0.01"),
        )
    )
    rules_reg.update_symbol_rules(
        SymbolTradingRules(
            exchange="bybit",
            symbol="SOL/USDT",
            tick_size=Decimal("0.01"),
            step_size=Decimal("0.01"),
        )
    )
    exec_dust = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        taker_fees={"binance": Decimal("0.02"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        rules_registry=rules_reg,
        unwind_one_leg=True,
        order_type="market",
        fee_currency_mode="base_on_buy",
    )
    # Buy fills 0.01 SOL -> after 2% base fee receives 0.0098 SOL (< step_size 0.01) -> unwind_target=0!
    res_dust = await exec_dust.execute_arbitrage(
        sig,
        buy_book=_book("binance", "SOL/USDT", [("99.90", "10")], [("100.00", "0.01")], now_ms),
        sell_book=_book("bybit", "SOL/USDT", [], [("101.10", "10")], now_ms),
        now_ms=now_ms + 10,
    )
    assert res_dust.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert res_dust.error_code is ExecutionErrorCode.ONE_LEG_MARKET_UNWIND


# ---------------------------------------------------------------------------
# Item 8: Buy-unwind affordability in BASE_ON_BUY vs QUOTE_ALWAYS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_paper_executor_buy_unwind_affordability_base_on_buy_vs_quote_always() -> None:
    now_ms = 1_730_000_000_000
    sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.20"),
        spread_net_pct=Decimal("0.10"),
        estimated_profit_usdt=Decimal("0.05"),
        timestamp_ms=now_ms,
    )
    # Bybit sells 0.5 SOL @ 100.20 -> proceeds 50.10 - 0.0501 = 50.0499 USDT (+ 0.0751 = 50.1250 USDT).
    # Unwind buy-back on Bybit ask = 100.25:
    # - BASE_ON_BUY needs exact 50.1250 USDT -> FULL unwind (0 USDT left)!
    # - QUOTE_ALWAYS needs 50.1250 * 1.001 = 50.175125 USDT -> partial -> ONE_LEG_FAILED!
    buy_book = _book("binance", "SOL/USDT", [("99.90", "10")], [("100.10", "10")], now_ms)
    sell_book = _book("bybit", "SOL/USDT", [("100.20", "10")], [("100.25", "10")], now_ms)

    exec_base_fee = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("0.0751"), "SOL": Decimal("10")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        unwind_one_leg=True,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        fee_currency_mode="base_on_buy",
    )
    res_base = await exec_base_fee.execute_arbitrage(
        sig,
        buy_book=buy_book,
        sell_book=sell_book,
        submitted_buy_price=Decimal("100.00"),
        submitted_sell_price=Decimal("100.20"),
        now_ms=now_ms,
    )
    assert res_base.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert exec_base_fee.get_balance("bybit", "USDT") == ZERO

    exec_quote_fee = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("0.0751"), "SOL": Decimal("10")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        unwind_one_leg=True,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        fee_currency_mode="quote_always",
    )
    res_quote = await exec_quote_fee.execute_arbitrage(
        sig,
        buy_book=buy_book,
        sell_book=sell_book,
        submitted_buy_price=Decimal("100.00"),
        submitted_sell_price=Decimal("100.20"),
        now_ms=now_ms,
    )
    assert res_quote.status is ExecutionStatus.ONE_LEG_FAILED


# ---------------------------------------------------------------------------
# Item 9: PortfolioLedger counts in-transit funds & blocks dupes when delay==0
# ---------------------------------------------------------------------------


def test_portfolio_ledger_in_transit_coverage_and_zero_delay_dedup() -> None:
    now_ms = 1_730_000_000_000
    ledger = PortfolioLedger(
        exchanges=(ExchangeId.BINANCE, ExchangeId.BYBIT),
        pairs=("SOL/USDT",),
        initial_balances={
            ExchangeId.BINANCE: {"USDT": Decimal("0"), "SOL": Decimal("10")},
            ExchangeId.BYBIT: {"USDT": Decimal("100"), "SOL": Decimal("10")},
        },
        auto_rebalance=True,
        rebalance_delay_ms=5000,
    )
    first = ledger.ensure_funds_or_rebalance(
        buy_exchange=ExchangeId.BINANCE,
        sell_exchange=ExchangeId.BYBIT,
        base_asset="SOL",
        quote_asset="USDT",
        required_quote_on_buy=Decimal("60"),
        required_base_on_sell=Decimal("1"),
        now_ms=now_ms,
    )
    assert first.ok is False
    assert first.error_code is ExecutionErrorCode.REBALANCE_IN_TRANSIT
    assert ledger.pending_transfers_count == 1
    # Total wallet balance on exchanges is 40 (< 60), plus 60 in transit = 100.
    second = ledger.ensure_funds_or_rebalance(
        buy_exchange=ExchangeId.BINANCE,
        sell_exchange=ExchangeId.BYBIT,
        base_asset="SOL",
        quote_asset="USDT",
        required_quote_on_buy=Decimal("60"),
        required_base_on_sell=Decimal("1"),
        now_ms=now_ms + 100,
    )
    assert second.ok is False
    assert second.error_code is ExecutionErrorCode.REBALANCE_IN_TRANSIT
    assert ledger.pending_transfers_count == 1

    # With rebalance_delay_ms=0 but rules_registry chain delay > 0, no duplicate transfer is allowed
    registry = ExchangeRulesRegistry(default_exchange_withdraw_processing_ms=10_000)
    for ex in (ExchangeId.BINANCE, ExchangeId.BYBIT):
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
                        withdraw_fee=Decimal("0"),
                    ),
                ),
            )
        )
    ledger_zero_cfg = PortfolioLedger(
        exchanges=(ExchangeId.BINANCE, ExchangeId.BYBIT),
        pairs=("SOL/USDT",),
        initial_balances={
            ExchangeId.BINANCE: {"USDT": Decimal("0"), "SOL": Decimal("10")},
            ExchangeId.BYBIT: {"USDT": Decimal("100"), "SOL": Decimal("10")},
        },
        auto_rebalance=True,
        rebalance_delay_ms=0,
        rules_registry=registry,
    )
    r1 = ledger_zero_cfg.ensure_funds_or_rebalance(
        buy_exchange=ExchangeId.BINANCE,
        sell_exchange=ExchangeId.BYBIT,
        base_asset="SOL",
        quote_asset="USDT",
        required_quote_on_buy=Decimal("40"),
        required_base_on_sell=Decimal("1"),
        now_ms=now_ms,
    )
    assert r1.error_code is ExecutionErrorCode.REBALANCE_IN_TRANSIT
    assert ledger_zero_cfg.pending_transfers_count == 1
    r2 = ledger_zero_cfg.ensure_funds_or_rebalance(
        buy_exchange=ExchangeId.BINANCE,
        sell_exchange=ExchangeId.BYBIT,
        base_asset="SOL",
        quote_asset="USDT",
        required_quote_on_buy=Decimal("40"),
        required_base_on_sell=Decimal("1"),
        now_ms=now_ms + 100,
    )
    assert r2.error_code is ExecutionErrorCode.REBALANCE_IN_TRANSIT
    assert ledger_zero_cfg.pending_transfers_count == 1


# ---------------------------------------------------------------------------
# Item 10: Immediate unwind consumes MarketState liquidity
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_finalize_execution_result_consumes_liquidity_for_immediate_unwind() -> None:
    now_ms = 1_730_000_000_000

    class _NoopRepo(TradeRepository):
        async def save_trade(self, result: ExecutionResult) -> None:
            return None

        async def get_recent_trades(
            self, limit: int, *, status: ExecutionStatus | None = None
        ) -> list[ExecutionResult]:
            return []

    # Case 1: ONE_LEG_UNWOUND consumes buy ask AND unwind sell bid on buy_exchange
    state_unwound = MarketState()
    state_unwound.update_quote(_quote("binance", "SOL/USDT", "99.80", "100.00", "2.0", now_ms))
    state_unwound.update_book_res = None
    state_unwound.update_orderbook(
        _book("binance", "SOL/USDT", [("99.80", "2.0")], [("100.00", "2.0")], now_ms)
    )
    state_unwound.update_quote(_quote("bybit", "SOL/USDT", "101.00", "101.10", "2.0", now_ms))
    state_unwound.update_orderbook(
        _book("bybit", "SOL/USDT", [("100.50", "2.0")], [("101.10", "2.0")], now_ms)
    )
    # Trigger immediate unwind via mismatched quote vs book on Bybit:
    # strategy sees quote bid 101.00? Put quote bid 101.00 on state, book bid 100.50 -> sell IOC @ 101.00 misses 100.50!
    exec_unwound = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        unwind_one_leg=True,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
    )
    # Use a stale Bybit L2 book (skipped by strategy, read by PaperExecutor) to force an IOC miss.
    state_unwound.update_orderbook(
        _book("bybit", "SOL/USDT", [("100.50", "2.0")], [("101.10", "2.0")], now_ms - 5_000)
    )
    res = await process_quote(
        _quote("bybit", "SOL/USDT", "101.00", "101.10", "2.0", now_ms),
        market_state=state_unwound,
        strategy=ArbitrageStrategy(min_spread_pct=Decimal("0.05"), trade_size_usdt=Decimal("50")),
        risk_manager=RiskManager(min_spread_pct=Decimal("0.05"), trade_size_usdt=Decimal("50")),
        executor=exec_unwound,
        repository=_NoopRepo(),
        now_ms=now_ms,
    )
    assert res is not None
    assert res.status is ExecutionStatus.ONE_LEG_UNWOUND
    b_book_after = state_unwound.get_orderbook("SOL/USDT", "binance")
    assert b_book_after is not None
    assert b_book_after.asks[0] == (Decimal("100.00"), Decimal("1.5"))
    assert b_book_after.bids[0] == (Decimal("99.80"), Decimal("1.5"))

    # Case 2: ONE_LEG_FAILED (empty unwind bids) still consumes executed buy ask on buy_exchange
    state_failed = MarketState()
    state_failed.update_quote(_quote("binance", "SOL/USDT", "99.80", "100.00", "2.0", now_ms))
    state_failed.update_orderbook(
        OrderBookSnapshot(
            exchange="binance",
            symbol="SOL/USDT",
            bids=(),
            asks=((Decimal("100.00"), Decimal("2.0")),),
            timestamp_ms=now_ms,
        )
    )
    state_failed.update_quote(_quote("bybit", "SOL/USDT", "101.00", "101.10", "2.0", now_ms))
    state_failed.update_orderbook(
        _book("bybit", "SOL/USDT", [("100.50", "2.0")], [("101.10", "2.0")], now_ms - 5_000)
    )
    exec_failed = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        unwind_one_leg=True,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
    )
    res_fail = await process_quote(
        _quote("bybit", "SOL/USDT", "101.00", "101.10", "2.0", now_ms),
        market_state=state_failed,
        strategy=ArbitrageStrategy(min_spread_pct=Decimal("0.05"), trade_size_usdt=Decimal("50")),
        risk_manager=RiskManager(min_spread_pct=Decimal("0.05"), trade_size_usdt=Decimal("50")),
        executor=exec_failed,
        repository=_NoopRepo(),
        now_ms=now_ms,
    )
    assert res_fail is not None
    assert res_fail.status is ExecutionStatus.ONE_LEG_FAILED
    b_fail_after = state_failed.get_orderbook("SOL/USDT", "binance")
    assert b_fail_after is not None
    assert b_fail_after.asks[0] == (Decimal("100.00"), Decimal("1.5"))


# ---------------------------------------------------------------------------
# Item 11: bus.close() errors in finally blocks do not escape or mask failures
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bus_close_errors_are_caught_in_cleanup_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _CloseFailBus(MessageBus):
        def __init__(self, **_kwargs: object) -> None:
            self.close_calls = 0

        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            if False:
                yield  # pragma: no cover

        async def fetch_latest_market_events(
            self, count: int = 500
        ) -> tuple[list[tuple[Quote, OrderBookSnapshot | None]], str | None]:
            return [], None

        async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
            return []

        async def clear_stream(self) -> int:
            return 0

        async def close(self) -> None:
            self.close_calls += 1
            raise BusError("simulated close failure")

    # 1. EngineRuntime.run (with owns_bus=True)
    bus_eng = _CloseFailBus()
    runtime = EngineRuntime(
        AppConfig(pairs=("SOL/USDT",)),
        config_path=None,
        bus=bus_eng,
        owns_bus=True,
        executor=PaperExecutor(),
        repository=SqliteRepository(db_path=tmp_path / "bus_close.db"),
        owns_repo=True,
        stop_event=asyncio.Event(),
        latency_model=None,
        fill_model=RealOrderBookFillModel(),
        simulation_enabled=False,
        rules_registry=None,
        rest_client=None,
        rest_rate_limiter=None,
    )
    await runtime.run(register_signals=False)
    assert bus_eng.close_calls == 1

    # 2. run_ingestor
    bus_ing = _CloseFailBus()
    ing_stop = asyncio.Event()

    class _NoopFeed(BinanceFeed):
        async def connect(self) -> None:
            return None

        async def disconnect(self) -> None:
            return None

        async def stream_quotes(self) -> AsyncIterator[Quote]:
            ing_stop.set()
            if False:
                yield  # pragma: no cover

    monkeypatch.setattr("arb_bot.services.ingestor.RedisBus", lambda **_kw: bus_ing)
    monkeypatch.setattr("arb_bot.services.ingestor.build_feeds", lambda _cfg: [_NoopFeed(["SOL/USDT"])])
    await asyncio.wait_for(
        run_ingestor(
            {
                "exchanges": ["binance"],
                "pairs": ["SOL/USDT"],
                "simulation": {"rest_metadata_sync": False},
            },
            stop_event=ing_stop,
        ),
        timeout=2.0,
    )
    assert bus_ing.close_calls == 1

    # 3. admin.reset_program & _fetch_cached_from_redis
    bus_adm = _CloseFailBus()
    monkeypatch.setattr("arb_bot.services.admin.RedisBus", lambda **_kw: bus_adm)
    res = await reset_program(
        db_path=tmp_path / "adm_reset.db",
        clear_redis=True,
        notify_engine=False,
    )
    assert res["redis_cleared"] is True

    src, has_wallets = await _fetch_cached_from_redis(
        norm_pair="SOL/USDT",
        base_asset="SOL",
        quote_asset="USDT",
        resolved_redis_url="redis://localhost:6379/0",
        stream_name="market:quotes",
        quotes={},
        wallets={},
        quote_wallets={},
    )
    assert src == "RedisBus (stream)"
    assert has_wallets is False
    assert bus_adm.close_calls == 2


# ---------------------------------------------------------------------------
# Item 12: Binance BBO overlay skips zero-volume quotes without crashing
# ---------------------------------------------------------------------------


def test_binance_bbo_overlay_skips_zero_volume_without_raising() -> None:
    feed = BinanceFeed(
        pairs=["SOL/USDT"],
        stream_type="depth20",
        enable_realtime_bbo=True,
    )
    depth_msg = json.dumps(
        {
            "stream": "solusdt@depth20@100ms",
            "data": {
                "lastUpdateId": 10,
                "bids": [["99.90", "5.0"]],
                "asks": [["100.10", "5.0"]],
            },
        }
    )
    initial_quote = feed.parse_message(depth_msg)
    assert initial_quote is not None
    cached_before = feed.get_latest_orderbook("SOL/USDT")
    assert cached_before is not None

    zero_bid_vol_bbo = json.dumps(
        {
            "stream": "solusdt@bookTicker",
            "data": {"s": "SOLUSDT", "b": "99.95", "B": "0", "a": "100.05", "A": "4.0"},
        }
    )
    parsed_zero_bid = feed.parse_message(zero_bid_vol_bbo)
    assert parsed_zero_bid is not None
    assert parsed_zero_bid.bid_volume == ZERO

    zero_ask_vol_bbo = json.dumps(
        {
            "stream": "solusdt@bookTicker",
            "data": {"s": "SOLUSDT", "b": "99.95", "B": "4.0", "a": "100.05", "A": "0"},
        }
    )
    parsed_zero_ask = feed.parse_message(zero_ask_vol_bbo)
    assert parsed_zero_ask is not None
    assert parsed_zero_ask.ask_volume == ZERO

    # Cached L2 book remains intact and valid
    assert feed.get_latest_orderbook("SOL/USDT") == cached_before
