"""Comprehensive tests for explicit ExecutionStatus classification, SQLite migration, and CLI reports."""

import asyncio
import sqlite3
import time
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import pytest

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.execution.rest_simulator import (
    ExchangeRestLimitConfig,
    RestRateLimiter,
    SimulatedRestOrderClient,
)
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.errors import ExecutionErrorCode
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.models import ExecutionResult, OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.types import ExecutionStatus
from arb_bot.services.admin import main as admin_main
from arb_bot.services.admin import print_profits, print_trades
from arb_bot.services.engine import load_config, run_engine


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


def test_execution_status_enum_contract() -> None:
    assert ExecutionStatus.FULL_ARBITRAGE == "full_arbitrage"
    assert ExecutionStatus.ONE_LEG_UNWOUND == "one_leg_unwound"
    assert ExecutionStatus.ONE_LEG_FAILED == "one_leg_failed"
    assert ExecutionStatus.REJECTED_PRE_TRADE == "rejected_pre_trade"

    assert ExecutionStatus.FULL_ARBITRAGE.is_full_success is True
    assert ExecutionStatus.ONE_LEG_UNWOUND.is_full_success is False
    assert ExecutionStatus.ONE_LEG_FAILED.is_full_success is False
    assert ExecutionStatus.REJECTED_PRE_TRADE.is_full_success is False

    assert ExecutionStatus.FULL_ARBITRAGE.is_executed is True
    assert ExecutionStatus.ONE_LEG_UNWOUND.is_executed is True
    assert ExecutionStatus.ONE_LEG_FAILED.is_executed is True
    assert ExecutionStatus.REJECTED_PRE_TRADE.is_executed is False

    assert ExecutionStatus.parse("ONE_LEG_FAILED") is ExecutionStatus.ONE_LEG_FAILED
    with pytest.raises(ValueError, match="Unsupported execution status"):
        ExecutionStatus.parse("filled")


@pytest.mark.asyncio
async def test_paper_executor_classifies_all_four_execution_statuses() -> None:
    now_ms = 1_735_000_000_000
    sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.15"),
        timestamp_ms=now_ms,
    )

    # 1. FULL_ARBITRAGE
    exec_full = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        unwind_one_leg=True,
    )
    res_full = await exec_full.execute_arbitrage(
        sig,
        buy_book=_book("binance", "SOL/USDT", [("99.90", "10")], [("100.00", "10")], now_ms),
        sell_book=_book("bybit", "SOL/USDT", [("100.50", "10")], [("100.60", "10")], now_ms),
        now_ms=now_ms,
    )
    assert res_full.status is ExecutionStatus.FULL_ARBITRAGE
    assert res_full.success is True
    assert res_full.is_executed is True
    assert res_full.error_code is None

    # 2. ONE_LEG_UNWOUND (sell leg misses IOC; buy leg unwound on Binance bid 99.80)
    res_unwound = await exec_full.execute_arbitrage(
        sig,
        buy_book=_book("binance", "SOL/USDT", [("99.80", "10")], [("100.00", "10")], now_ms),
        sell_book=_book("bybit", "SOL/USDT", [("100.40", "10")], [("100.60", "10")], now_ms),
        submitted_buy_price=Decimal("100.00"),
        submitted_sell_price=Decimal("100.50"),
        now_ms=now_ms + 10,
    )
    assert res_unwound.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert res_unwound.success is False
    assert res_unwound.is_executed is True
    assert res_unwound.error_code is ExecutionErrorCode.ONE_LEG_MARKET_UNWIND
    assert res_unwound.net_pnl_usdt < Decimal("0")

    # 3a. ONE_LEG_FAILED (empty bid side on unwind book -> 0 unwound, open exposure!)
    exec_empty_unwind = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        unwind_one_leg=True,
    )
    res_failed_empty = await exec_empty_unwind.execute_arbitrage(
        sig,
        buy_book=_book("binance", "SOL/USDT", [], [("100.00", "10")], now_ms),
        sell_book=_book("bybit", "SOL/USDT", [("100.40", "10")], [("100.60", "10")], now_ms),
        submitted_buy_price=Decimal("100.00"),
        submitted_sell_price=Decimal("100.50"),
        now_ms=now_ms + 20,
    )
    assert res_failed_empty.status is ExecutionStatus.ONE_LEG_FAILED
    assert res_failed_empty.success is False
    assert res_failed_empty.is_executed is True
    assert res_failed_empty.error_code is ExecutionErrorCode.ONE_LEG_UNWIND_FAILED
    assert "One-leg unwind FAILED" in (res_failed_empty.error_message or "")
    assert "open_exposure=0.5" in (res_failed_empty.error_message or "")

    # 3b. ONE_LEG_FAILED via REST rate-limit rejection on emergency unwind
    limiter = RestRateLimiter(
        limits={
            "binance": ExchangeRestLimitConfig(max_orders=1, window_ms=10_000),
            "bybit": ExchangeRestLimitConfig(max_orders=10, window_ms=10_000),
        }
    )
    rest_client = SimulatedRestOrderClient(rate_limiter=limiter, order_type="limit_ioc")
    exec_rest_fail = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        rest_client=rest_client,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        unwind_one_leg=True,
    )
    res_failed_rest = await exec_rest_fail.execute_arbitrage(
        sig,
        buy_book=_book("binance", "SOL/USDT", [("99.80", "10")], [("100.00", "10")], now_ms),
        sell_book=_book("bybit", "SOL/USDT", [("100.40", "10")], [("100.60", "10")], now_ms),
        submitted_buy_price=Decimal("100.00"),
        submitted_sell_price=Decimal("100.50"),
        now_ms=now_ms + 30,
    )
    assert res_failed_rest.status is ExecutionStatus.ONE_LEG_FAILED
    assert res_failed_rest.success is False
    assert res_failed_rest.error_code is ExecutionErrorCode.ONE_LEG_UNWIND_FAILED
    assert "429" in (res_failed_rest.error_message or "")

    # 3c. ONE_LEG_FAILED on buy-unwind when sell wallet lacks enough USDT to buy back
    exec_low_quote_unwind = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("0"), "SOL": Decimal("10")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        unwind_one_leg=True,
    )
    # Bybit sells 0.5 SOL @ 100.50 (credits ~50.19975 USDT), Binance ask spiked to 105.00
    # -> Bybit cannot afford full 0.5 SOL @ 105.00 (needs 52.5525 USDT) -> partial unwind -> ONE_LEG_FAILED!
    res_failed_buy_unwind = await exec_low_quote_unwind.execute_arbitrage(
        sig,
        buy_book=_book("binance", "SOL/USDT", [("104.90", "10")], [("105.00", "10")], now_ms),
        sell_book=_book("bybit", "SOL/USDT", [("100.50", "10")], [("105.00", "10")], now_ms),
        submitted_buy_price=Decimal("100.00"),
        submitted_sell_price=Decimal("100.50"),
        now_ms=now_ms + 40,
    )
    assert res_failed_buy_unwind.status is ExecutionStatus.ONE_LEG_FAILED
    assert res_failed_buy_unwind.success is False
    assert res_failed_buy_unwind.is_executed is True
    assert res_failed_buy_unwind.error_code is ExecutionErrorCode.ONE_LEG_UNWIND_FAILED

    # 4. REJECTED_PRE_TRADE (both insufficient balance AND rebalance in transit)
    exec_rebal = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("10"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        auto_rebalance=True,
        rebalance_delay_ms=5000,
    )
    res_deferred = await exec_rebal.execute_arbitrage(sig, now_ms=now_ms + 50)
    assert res_deferred.status is ExecutionStatus.REJECTED_PRE_TRADE
    assert res_deferred.success is False
    assert res_deferred.is_executed is False
    assert res_deferred.error_code is ExecutionErrorCode.REBALANCE_IN_TRANSIT


@pytest.mark.asyncio
async def test_sqlite_legacy_schema_migration_and_status_aggregation(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_file = tmp_path / "legacy_trades.db"

    # Build a legacy 12-column database matching the pre-status schema
    with sqlite3.connect(db_file) as conn:
        conn.execute(
            """
            CREATE TABLE trades (
                id TEXT PRIMARY KEY,
                timestamp_ms INTEGER NOT NULL,
                pair TEXT NOT NULL,
                buy_exchange TEXT NOT NULL,
                sell_exchange TEXT NOT NULL,
                buy_price TEXT NOT NULL,
                sell_price TEXT NOT NULL,
                volume TEXT NOT NULL,
                net_pnl_usdt TEXT NOT NULL,
                fees_total_usdt TEXT NOT NULL,
                success INTEGER NOT NULL,
                error_message TEXT
            );
            """
        )
        conn.executemany(
            """
            INSERT INTO trades (
                id, timestamp_ms, pair, buy_exchange, sell_exchange,
                buy_price, sell_price, volume, net_pnl_usdt, fees_total_usdt,
                success, error_message
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
            """,
            [
                (
                    "SOL/USDT:1",
                    1000,
                    "SOL/USDT",
                    "binance",
                    "bybit",
                    "100.00",
                    "100.50",
                    "0.5",
                    "0.15",
                    "0.10",
                    1,
                    None,
                ),
                (
                    "RUNE/USDT:2",
                    2000,
                    "RUNE/USDT",
                    "binance",
                    "bybit",
                    "1.00",
                    "0.99",
                    "50",
                    "-0.60",
                    "0.10",
                    1,
                    "One-leg market unwind (sell 50 @ 0.99)",
                ),
                (
                    "ARB/USDT:3",
                    3000,
                    "ARB/USDT",
                    "binance",
                    "bybit",
                    "1.00",
                    "1.01",
                    "0",
                    "0",
                    "0",
                    0,
                    "Insufficient USDT",
                ),
            ],
        )
        conn.commit()

    async with SqliteRepository(db_path=db_file) as repo:
        # Also save a modern ONE_LEG_FAILED row
        await repo.save_trade(
            ExecutionResult(
                signal_id="LINK/USDT:4",
                pair="LINK/USDT",
                buy_exchange="binance",
                sell_exchange="bybit",
                executed_buy_price=Decimal("20.00"),
                executed_sell_price=Decimal("0"),
                volume=Decimal("1.25"),
                net_pnl_usdt=Decimal("-0.025"),
                fees_total_usdt=Decimal("0.025"),
                status=ExecutionStatus.ONE_LEG_FAILED,
                error_code=ExecutionErrorCode.ONE_LEG_UNWIND_FAILED,
                error_message="One-leg unwind FAILED (sell 0/1.25, open_exposure=1.25 LINK: Empty L2 book)",
                timestamp_ms=4000,
            )
        )

        recent = await repo.get_recent_trades(limit=10)
        by_id = {t.signal_id: t for t in recent}
        assert by_id["SOL/USDT:1"].status is ExecutionStatus.FULL_ARBITRAGE
        assert by_id["SOL/USDT:1"].success is True
        assert by_id["RUNE/USDT:2"].status is ExecutionStatus.ONE_LEG_UNWOUND
        assert by_id["RUNE/USDT:2"].success is False
        assert by_id["RUNE/USDT:2"].error_code is ExecutionErrorCode.ONE_LEG_MARKET_UNWIND
        assert by_id["ARB/USDT:3"].status is ExecutionStatus.REJECTED_PRE_TRADE
        assert by_id["ARB/USDT:3"].success is False
        assert by_id["LINK/USDT:4"].status is ExecutionStatus.ONE_LEG_FAILED
        assert by_id["LINK/USDT:4"].success is False

        summary = await repo.get_profit_summary()
        assert summary.total_trades == 4
        assert summary.successful_trades == 1
        assert summary.failed_trades == 3
        assert summary.full_arbitrage_trades == 1
        assert summary.one_leg_unwound_trades == 1
        assert summary.one_leg_failed_trades == 1
        assert summary.rejected_pre_trade_trades == 1
        # Realized net PnL includes FULL_ARBITRAGE (+0.15), ONE_LEG_UNWOUND (-0.60), and ONE_LEG_FAILED (-0.025)
        assert summary.total_net_pnl_usdt == Decimal("-0.475")
        assert summary.total_fees_usdt == Decimal("0.225")
        assert summary.pnl_by_status[ExecutionStatus.FULL_ARBITRAGE] == Decimal("0.15")
        assert summary.pnl_by_status[ExecutionStatus.ONE_LEG_UNWOUND] == Decimal("-0.60")
        assert summary.pnl_by_status[ExecutionStatus.ONE_LEG_FAILED] == Decimal("-0.025")
        assert summary.pnl_by_status[ExecutionStatus.REJECTED_PRE_TRADE] == Decimal("0")

    # Verify DB schema columns, backfilled `success`, and index directly in SQLite
    with sqlite3.connect(db_file) as conn:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(trades);")}
        assert {"status", "error_code"}.issubset(cols)
        indexes = {row[1] for row in conn.execute("PRAGMA index_list(trades);")}
        assert "idx_trades_status" in indexes
        row_rune = conn.execute(
            "SELECT status, success, error_code FROM trades WHERE id = 'RUNE/USDT:2';"
        ).fetchone()
        assert row_rune == ("one_leg_unwound", 0, "one_leg_market_unwind")

    # Re-opening repository must be idempotent
    async with SqliteRepository(db_path=db_file) as repo_again:
        summary_again = await repo_again.get_profit_summary()
        assert summary_again.total_net_pnl_usdt == Decimal("-0.475")

    # Verify CLI `profits` and `trades` commands (async helpers + sync CLI entry point)
    await print_profits(db_path=db_file)
    profits_out = capsys.readouterr().out
    assert "full_arbitrage     : 1 (PnL: 0.15 USDT)" in profits_out
    assert "one_leg_unwound    : 1 (PnL: -0.60 USDT)" in profits_out
    assert "one_leg_failed     : 1 (PnL: -0.025 USDT) [OPEN EXPOSURE]" in profits_out
    assert "rejected_pre_trade : 1 (PnL: 0 USDT)" in profits_out

    await print_trades(db_path=db_file, limit=10)
    trades_out = capsys.readouterr().out
    assert "SOL/USDT" in trades_out
    assert "full_arbitrage" in trades_out
    assert "one_leg_unwound" in trades_out
    assert "one_leg_failed" in trades_out
    assert "rejected_pre_trade" in trades_out

    await print_trades(db_path=db_file, limit=10, status="one_leg_failed")
    filtered_out = capsys.readouterr().out
    assert "LINK/USDT" in filtered_out
    assert "SOL/USDT" not in filtered_out


def test_admin_cli_trades_subcommand(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_file = tmp_path / "cli_status_trades.db"

    async def _seed() -> None:
        async with SqliteRepository(db_path=db_file) as repo:
            await repo.save_trade(
                ExecutionResult(
                    signal_id="SOL/USDT:cli-1",
                    pair="SOL/USDT",
                    buy_exchange="binance",
                    sell_exchange="bybit",
                    executed_buy_price=Decimal("100.00"),
                    executed_sell_price=Decimal("100.50"),
                    volume=Decimal("0.25"),
                    net_pnl_usdt=Decimal("0.075"),
                    fees_total_usdt=Decimal("0.050"),
                    status=ExecutionStatus.FULL_ARBITRAGE,
                    timestamp_ms=1_735_000_000_100,
                )
            )
            await repo.save_trade(
                ExecutionResult(
                    signal_id="ARB/USDT:cli-2",
                    pair="ARB/USDT",
                    buy_exchange="binance",
                    sell_exchange="bybit",
                    executed_buy_price=Decimal("1.00"),
                    executed_sell_price=Decimal("0.98"),
                    volume=Decimal("25"),
                    net_pnl_usdt=Decimal("-0.55"),
                    fees_total_usdt=Decimal("0.05"),
                    status=ExecutionStatus.ONE_LEG_UNWOUND,
                    error_code=ExecutionErrorCode.ONE_LEG_MARKET_UNWIND,
                    error_message="One-leg market unwind (sell 25 @ 0.98)",
                    timestamp_ms=1_735_000_000_200,
                )
            )

    asyncio.run(_seed())

    assert admin_main(["--db-path", str(db_file), "trades", "--limit", "10"]) == 0
    all_out = capsys.readouterr().out
    assert "SOL/USDT" in all_out
    assert "ARB/USDT" in all_out
    assert "full_arbitrage" in all_out
    assert "one_leg_unwound" in all_out

    assert (
        admin_main(["--db-path", str(db_file), "trades", "--status", "one_leg_unwound"])
        == 0
    )
    filtered_out = capsys.readouterr().out
    assert "ARB/USDT" in filtered_out
    assert "SOL/USDT" not in filtered_out


@pytest.mark.asyncio
async def test_engine_accounts_all_executed_statuses_in_cumulative_pnl(tmp_path: Path) -> None:
    cfg = load_config("config/config.yaml")
    db_file = tmp_path / "engine_statuses.db"
    cfg["storage"] = {"db_path": str(db_file)}
    cfg["pairs"] = ["SOL/USDT", "ARB/USDT"]
    cfg["risk"]["min_spread_pct"] = "0.05"
    cfg["risk"]["default_trade_size_usdt"] = "50.0"
    cfg["risk"]["enforce_wallet_transfer_checks"] = False
    cfg["risk"]["pair_cooldown_ms"] = 0
    cfg["risk"]["same_quote_cooldown_ms"] = 0
    cfg["risk"]["failure_cooldown_ms"] = 0
    cfg["simulation"]["latency_mode"] = "static"
    cfg["simulation"]["delayed_one_leg_unwind"] = False
    cfg["simulation"]["unwind_one_leg"] = True
    cfg["simulation"]["top_of_book_liquidity_ratio"] = "1.0"
    cfg["simulation"]["order_type"] = "limit_ioc"
    cfg["simulation"]["ioc_slippage_bps"] = "0"
    cfg["simulation"]["fee_currency_mode"] = "quote_always"
    cfg["simulation"]["rest_simulation_enabled"] = False
    cfg["simulation"]["require_healthy_feeds"] = False
    cfg["simulation"]["exchanges"]["binance"]["base_network_rtt_ms"] = 20
    cfg["simulation"]["exchanges"]["binance"]["order_processing_ms"] = 10
    cfg["simulation"]["exchanges"]["binance"]["fallback_jitter_ms"] = 0
    cfg["simulation"]["exchanges"]["bybit"]["base_network_rtt_ms"] = 20
    cfg["simulation"]["exchanges"]["bybit"]["order_processing_ms"] = 10
    cfg["simulation"]["exchanges"]["bybit"]["fallback_jitter_ms"] = 0

    class MixedStatusBus(MessageBus):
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
            # 1. SOL/USDT -> FULL_ARBITRAGE
            yield (
                _quote("binance", "SOL/USDT", "99.90", "100.00", "20", ts),
                _book("binance", "SOL/USDT", [("99.90", "20")], [("100.00", "20")], ts),
            )
            yield (
                _quote("bybit", "SOL/USDT", "100.60", "100.70", "20", ts),
                _book("bybit", "SOL/USDT", [("100.60", "20")], [("100.70", "20")], ts),
            )
            await asyncio.sleep(0.05)

            # 2. ARB/USDT -> triggers signal, then Bybit bid drops before arrival -> ONE_LEG_UNWOUND
            ts2 = int(time.time() * 1000)
            yield (
                _quote("binance", "ARB/USDT", "0.99", "1.00", "500", ts2),
                _book("binance", "ARB/USDT", [("0.99", "500")], [("1.00", "500")], ts2),
            )
            yield (
                _quote("bybit", "ARB/USDT", "1.01", "1.02", "500", ts2),
                _book("bybit", "ARB/USDT", [("1.01", "500")], [("1.02", "500")], ts2),
            )
            await asyncio.sleep(0.01)
            ts3 = int(time.time() * 1000)
            yield (
                _quote("bybit", "ARB/USDT", "1.002", "1.02", "500", ts3),
                _book("bybit", "ARB/USDT", [("1.002", "500")], [("1.02", "500")], ts3),
            )
            await asyncio.sleep(0.05)

    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()
    await run_engine(cfg, redis_bus=MixedStatusBus(), repository=repo, stop_event=asyncio.Event())

    recent = await repo.get_recent_trades(limit=10)
    summary = await repo.get_profit_summary()
    await repo.close()

    statuses = {t.pair: t.status for t in recent}
    assert statuses["SOL/USDT"] is ExecutionStatus.FULL_ARBITRAGE
    assert statuses["ARB/USDT"] is ExecutionStatus.ONE_LEG_UNWOUND
    assert summary.full_arbitrage_trades == 1
    assert summary.one_leg_unwound_trades == 1
    assert summary.successful_trades == 1
    assert summary.failed_trades == 1
    assert summary.total_net_pnl_usdt == sum((t.net_pnl_usdt for t in recent), Decimal("0"))
