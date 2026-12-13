"""Unit and integration tests for Phase 3 realism upgrades:
- Explicit Bybit flat withdrawal fee overrides + SIGHUP hot reload
- Exact-Decimal Mark-to-Market (MTM) portfolio valuation
- SQLite `portfolio_snapshots` persistence (TEXT columns)
- Admin CLI `profits` MTM breakdown and `reset` cleanup
"""

import asyncio
import os
import signal as sig_mod
import sqlite3
import time
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.config import AppConfig
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
)
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExecutionResult, OrderBookSnapshot, PortfolioSnapshot, Quote
from arb_bot.core.portfolio import SettledRebalanceFee
from arb_bot.core.types import ExchangeId, ExecutionStatus
from arb_bot.services.admin import main as admin_main
from arb_bot.services.engine import (
    _build_rules_registry,
    load_config,
    run_engine,
)


def _quote(exchange: str, symbol: str, bid: str, ask: str, ts_ms: int) -> Quote:
    return Quote(
        exchange=exchange,
        symbol=symbol,
        bid_price=Decimal(bid),
        bid_volume=Decimal("100"),
        ask_price=Decimal(ask),
        ask_volume=Decimal("100"),
        timestamp_ms=ts_ms,
    )


def test_bybit_withdrawal_fee_overrides_resolution_and_config_coverage() -> None:
    cfg = load_config("config/config.yaml")
    app_cfg = AppConfig.from_mapping(cfg)
    overrides = app_cfg.simulation.withdrawal_fee_overrides

    # Every configured pair's base asset + USDT must have a Bybit flat withdrawal fee override
    configured_assets = {"USDT"} | {p.split("/", 1)[0].upper() for p in cfg["pairs"]}
    bybit_assets = {asset for ex, asset, _net in overrides if ex == ExchangeId.BYBIT}
    assert configured_assets.issubset(bybit_assets)
    assert all(isinstance(v, Decimal) and not isinstance(v, float) for v in overrides.values())

    registry = _build_rules_registry(app_cfg)
    assert registry is not None

    # Bybit public deposit API reports withdraw_fee=0 on ETH and ARBI; override must pick ARBITRUM (0.3) over ETH (4.0)
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="USDT",
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_status_known=False,
            networks=(
                CoinNetworkInfo(
                    network="ETH",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("0"),
                    min_confirm=6,
                ),
                CoinNetworkInfo(
                    network="ARBI",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("0"),
                    min_confirm=120,
                ),
            ),
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="binance",
            asset="USDT",
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_status_known=True,
            networks=(
                CoinNetworkInfo(
                    network="ETH",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("4.0"),
                    min_confirm=6,
                ),
                CoinNetworkInfo(
                    network="ARBITRUM",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("0.3"),
                    min_confirm=30,
                ),
            ),
        )
    )

    # Without override, fallback_fee_pct=0.001 on 5000 USDT would charge 5.0 USDT;
    # with override, flat fee 0.3 USDT on ARBITRUM wins!
    check = registry.check_transfer(
        asset="USDT",
        from_exchange="bybit",
        to_exchange="binance",
        amount=Decimal("5000"),
        fallback_fee_pct=Decimal("0.001"),
    )
    assert check.allowed is True
    assert check.network == "ARBITRUM"
    assert check.withdraw_fee_asset == Decimal("0.3")

    # Replacing overrides (e.g. on SIGHUP reload) immediately takes effect
    registry.replace_withdrawal_fee_overrides({("bybit", "USDT", "ARBITRUM"): Decimal("0.5")})
    updated_check = registry.check_transfer(
        asset="USDT",
        from_exchange="bybit",
        to_exchange="binance",
        amount=Decimal("5000"),
        fallback_fee_pct=Decimal("0.001"),
    )
    assert updated_check.withdraw_fee_asset == Decimal("0.5")


def test_mtm_portfolio_valuation_exact_decimal_on_price_drop_and_rise() -> None:
    now_ms = 1_730_000_000_000
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50"),
        pairs=("SOL/USDT", "ARB/USDT"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("5"), "ARB": Decimal("100")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("5"), "ARB": Decimal("100")},
        },
    )
    state = MarketState()
    # Initial mid prices: SOL = 100.00, ARB = 1.00
    state.update_quote(_quote("binance", "SOL/USDT", "99.90", "100.10", now_ms))
    state.update_quote(_quote("bybit", "SOL/USDT", "99.90", "100.10", now_ms))
    state.update_quote(_quote("binance", "ARB/USDT", "0.99", "1.01", now_ms))

    # Baseline valuation: 2000 USDT + 10 SOL * 100 + 200 ARB * 1 = 3200 USDT
    v0 = executor.compute_portfolio_valuation(state, max_quote_age_ms=2000, now_ms=now_ms)
    assert v0.initial_equity_usdt == Decimal("3200.00000000")
    assert v0.total_equity_usdt == Decimal("3200.00000000")
    assert v0.unpriced_assets == ()
    assert not isinstance(v0.total_equity_usdt, float)

    # Spot price move: SOL drops to 90.00 (-100 USDT), ARB rises to 1.10 (+20 USDT) -> net MTM = -80 USDT
    t1 = now_ms + 500
    state.update_quote(_quote("binance", "SOL/USDT", "89.90", "90.10", t1))
    state.update_quote(_quote("bybit", "SOL/USDT", "89.90", "90.10", t1))
    state.update_quote(_quote("binance", "ARB/USDT", "1.09", "1.11", t1))

    v1 = executor.compute_portfolio_valuation(state, max_quote_age_ms=2000, now_ms=t1)
    assert v1.initial_equity_usdt == Decimal("3200.00000000")
    assert v1.total_equity_usdt == Decimal("3120.00000000")
    assert (v1.total_equity_usdt - v1.initial_equity_usdt) == Decimal("-80.00000000")

    # Stale ARB quote (> max_quote_age_ms) flags ARB in unpriced_assets without fabricating P&L
    t2 = t1 + 5000
    state.update_quote(_quote("binance", "SOL/USDT", "104.95", "105.05", t2))
    state.update_quote(_quote("bybit", "SOL/USDT", "104.95", "105.05", t2))
    v2 = executor.compute_portfolio_valuation(state, max_quote_age_ms=2000, now_ms=t2)
    assert v2.unpriced_assets == ("ARB",)
    # Priced assets: 2000 USDT + 10 SOL * 105 = 3050 vs initial 2000 + 10*100 = 3000 (+50 USDT)
    assert v2.total_equity_usdt == Decimal("3050.00000000")
    assert v2.initial_equity_usdt == Decimal("3000.00000000")


def test_sqlite_portfolio_snapshots_text_columns_and_admin_profits_reset(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_file = tmp_path / "mtm_admin.db"

    async def _seed() -> None:
        async with SqliteRepository(db_path=db_file) as repo:
            await repo.save_trade(
                ExecutionResult(
                    signal_id="SOL/USDT:1",
                    pair="SOL/USDT",
                    buy_exchange="binance",
                    sell_exchange="bybit",
                    executed_buy_price=Decimal("100.00"),
                    executed_sell_price=Decimal("100.50"),
                    volume=Decimal("1.00000000"),
                    net_pnl_usdt=Decimal("2.50000000"),
                    fees_total_usdt=Decimal("0.20000000"),
                    status=ExecutionStatus.FULL_ARBITRAGE,
                    error_message=None,
                    timestamp_ms=1_730_000_000_000,
                )
            )
            await repo.save_rebalance_fee(
                SettledRebalanceFee(
                    timestamp_ms=1_730_000_001_000,
                    asset="USDT",
                    from_exchange=ExchangeId.BYBIT,
                    to_exchange=ExchangeId.BINANCE,
                    fee_amount=Decimal("0.30"),
                    fee_usdt=Decimal("0.30000000"),
                )
            )
            await repo.save_portfolio_snapshot(
                PortfolioSnapshot(
                    timestamp_ms=1_730_000_002_000,
                    total_equity_usdt=Decimal("2952.20000000"),
                    initial_equity_usdt=Decimal("3000.00000000"),
                    realized_arb_pnl_usdt=Decimal("2.50000000"),
                    rebalance_fees_usdt=Decimal("0.30000000"),
                    unrealized_inventory_pnl_usdt=Decimal("-50.00000000"),
                )
            )

    asyncio.run(_seed())

    # Verify SQLite schema uses TEXT for all monetary columns (zero REAL)
    with sqlite3.connect(db_file) as conn:
        cols = {row[1]: row[2] for row in conn.execute("PRAGMA table_info(portfolio_snapshots);")}
    for col in (
        "total_equity_usdt",
        "initial_equity_usdt",
        "realized_arb_pnl_usdt",
        "rebalance_fees_usdt",
        "unrealized_inventory_pnl_usdt",
    ):
        assert cols[col] == "TEXT"

    # Admin profits report shows realized arb P&L, rebalance fees, unrealized MTM P&L, and Net Total Equity
    assert admin_main(["--db-path", str(db_file), "profits"]) == 0
    out_profits = capsys.readouterr().out
    assert "Realized Arb PnL  : 2.50000000 USDT" in out_profits
    assert "Rebalance Fees    : 0.30000000 USDT" in out_profits
    assert "Unrealized MTM PnL: -50.00000000 USDT" in out_profits
    assert "Net Total Equity  : 2952.20000000 USDT (Initial: 3000.00000000 USDT)" in out_profits

    # Admin reset clears portfolio_snapshots as well
    assert admin_main(["--db-path", str(db_file), "reset", "--no-redis"]) == 0
    _ = capsys.readouterr()

    async def _check_empty() -> PortfolioSnapshot | None:
        async with SqliteRepository(db_path=db_file) as repo:
            return await repo.get_latest_portfolio_snapshot()

    assert asyncio.run(_check_empty()) is None


@pytest.mark.asyncio
async def test_engine_periodic_mtm_snapshot_and_sighup_fee_override_reload(
    tmp_path: Path,
) -> None:
    cfg = load_config("config/config.yaml")
    db_file = tmp_path / "engine_mtm.db"
    cfg_file = tmp_path / "config.yaml"
    cfg["storage"] = {"db_path": str(db_file)}
    cfg["pairs"] = ["SOL/USDT"]
    cfg["risk"]["min_spread_pct"] = "5.0"  # no trades, purely test periodic MTM snapshot + SIGHUP
    cfg["simulation"]["latency_mode"] = "static"
    cfg["simulation"]["mtm_snapshot_interval_sec"] = 1
    cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")

    class QuietStreamBus(MessageBus):
        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            ts = int(time.time() * 1000)
            yield _quote("binance", "SOL/USDT", "99.95", "100.05", ts)
            yield _quote("bybit", "SOL/USDT", "99.95", "100.05", ts)
            # Wait > 1s so periodic MTM snapshot task fires at least once
            await asyncio.sleep(1.15)
            # Trigger SIGHUP with updated withdrawal_fee_overrides
            cfg["simulation"]["withdrawal_fee_overrides"]["bybit"]["USDT"]["ARBITRUM"] = "0.25"
            cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")
            os.kill(os.getpid(), sig_mod.SIGHUP)
            await asyncio.sleep(0.05)

    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    await run_engine(
        cfg,
        config_path=cfg_file,
        redis_bus=QuietStreamBus(),
        repository=repo,
        stop_event=None,
    )

    latest_snap = await repo.get_latest_portfolio_snapshot()
    await repo.close()

    assert latest_snap is not None
    assert latest_snap.total_equity_usdt == Decimal("5500.00000000")
    assert latest_snap.initial_equity_usdt == Decimal("5500.00000000")
    assert latest_snap.unrealized_inventory_pnl_usdt == Decimal("0.00000000")
