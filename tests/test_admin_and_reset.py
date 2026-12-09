"""Unit tests for profit aggregation, on-demand reporting, and full program reset."""

import time
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExecutionResult, ProfitSummary, Quote, TradeSignal
from arb_bot.core.risk import RiskManager
from arb_bot.core.types import ExecutionStatus
from arb_bot.services.admin import (
    calculate_profits,
    format_profit_report,
    print_profits,
    reset_program,
)
from arb_bot.services.admin import (
    main as admin_main,
)


def _exec_result(
    signal_id: str,
    net_pnl: str,
    fees: str,
    success: bool = True,
    ts_ms: int = 1_730_000_000_000,
) -> ExecutionResult:
    pair = signal_id.split(":", 1)[0]
    return ExecutionResult(
        signal_id=signal_id,
        pair=pair,
        buy_exchange="binance",
        sell_exchange="bybit",
        executed_buy_price=Decimal("100.00"),
        executed_sell_price=Decimal("100.50"),
        volume=Decimal("0.50000000") if success else Decimal("0"),
        net_pnl_usdt=Decimal(net_pnl),
        fees_total_usdt=Decimal(fees),
        status=ExecutionStatus.FULL_ARBITRAGE if success else ExecutionStatus.REJECTED_PRE_TRADE,
        error_message=None if success else "Simulated failure",
        timestamp_ms=ts_ms,
    )


@pytest.mark.asyncio
async def test_sqlite_profit_summary_and_reset_trades_exact_decimal(tmp_path: Path) -> None:
    db_file = tmp_path / "profits.db"
    async with SqliteRepository(db_path=db_file) as repo:
        await repo.save_trade(_exec_result("SOL/USDT:1", "0.12345678", "0.10000001", True, 1000))
        await repo.save_trade(_exec_result("RUNE/USDT:2", "0.27654322", "0.09999999", True, 2000))
        await repo.save_trade(_exec_result("ARB/USDT:3", "0", "0", False, 3000))

        summary = await repo.get_profit_summary()
        assert isinstance(summary, ProfitSummary)
        assert summary.total_trades == 3
        assert summary.successful_trades == 2
        assert summary.failed_trades == 1
        assert summary.total_net_pnl_usdt == Decimal("0.40000000")
        assert summary.total_fees_usdt == Decimal("0.20000000")
        assert summary.total_gross_pnl_usdt == Decimal("0.60000000")
        assert summary.pnl_by_pair == {
            "SOL/USDT": Decimal("0.12345678"),
            "RUNE/USDT": Decimal("0.27654322"),
        }
        assert not isinstance(summary.total_net_pnl_usdt, float)

        deleted = await repo.reset_trades()
        assert deleted == 3

        after_reset = await repo.get_profit_summary()
        assert after_reset.total_trades == 0
        assert after_reset.successful_trades == 0
        assert after_reset.total_net_pnl_usdt == Decimal("0")
        assert after_reset.total_fees_usdt == Decimal("0")
        assert after_reset.pnl_by_pair == {}


@pytest.mark.asyncio
async def test_print_profits_and_full_reset_program(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_file = tmp_path / "trades.db"

    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_usdt_balance=Decimal("1000"),
        initial_crypto_balance=Decimal("100"),
    )
    now_ms = int(time.time() * 1000)
    market_state = MarketState()
    market_state.update_quote(
        Quote(
            exchange="binance",
            symbol="SOL/USDT",
            bid_price=Decimal("99.95"),
            bid_volume=Decimal("10"),
            ask_price=Decimal("100.05"),
            ask_volume=Decimal("10"),
            timestamp_ms=now_ms,
        )
    )
    risk_manager = RiskManager(min_spread_pct=Decimal("0.05"), max_trades_per_min=1)
    signal = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.15"),
        timestamp_ms=now_ms,
    )
    assert bool(risk_manager.check(signal, now_ms=now_ms)) is True
    risk_manager.commit(now_ms)
    assert bool(risk_manager.check(signal, now_ms=now_ms)) is False

    exec_res = await executor.execute_arbitrage(signal)
    assert exec_res.success is True
    assert executor.get_balance("binance", "USDT") < Decimal("1000")

    async with SqliteRepository(db_path=db_file) as repo:
        await repo.save_trade(exec_res)

    summary = await print_profits(db_path=db_file)
    printed = capsys.readouterr().out
    assert "Net PnL (USDT)" in printed
    assert str(exec_res.net_pnl_usdt) in printed
    assert summary.total_net_pnl_usdt == exec_res.net_pnl_usdt

    mock_clear_stream = AsyncMock(return_value=1)
    mock_close = AsyncMock()
    monkeypatch.setattr("arb_bot.services.admin.RedisBus.clear_stream", mock_clear_stream)
    monkeypatch.setattr("arb_bot.services.admin.RedisBus.close", mock_close)

    reset_info = await reset_program(
        db_path=db_file,
        redis_url="redis://localhost:6379/0",
        stream_name="market:quotes",
        clear_redis=True,
        executor=executor,
        market_state=market_state,
        risk_manager=risk_manager,
        notify_engine=False,
    )

    assert reset_info["deleted_trades"] == 1
    assert reset_info["profit_counter_usdt"] == Decimal("0")
    assert reset_info["redis_cleared"] is True
    mock_clear_stream.assert_awaited_once()

    # In-memory state is restored cleanly
    assert executor.get_balance("binance", "USDT") == Decimal("1000")
    assert executor.get_balance("bybit", "USDT") == Decimal("1000")
    assert market_state.quotes == {}
    assert bool(risk_manager.check(signal, now_ms=now_ms)) is True

    zero_summary = await calculate_profits(db_path=db_file)
    assert zero_summary.total_trades == 0
    assert zero_summary.total_net_pnl_usdt == Decimal("0")
    assert "(no trades recorded)" in format_profit_report(zero_summary)


def test_admin_cli_profits_and_reset_commands(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_file = tmp_path / "cli_trades.db"

    async def _seed() -> None:
        async with SqliteRepository(db_path=db_file) as repo:
            await repo.save_trade(_exec_result("RUNE/USDT:10", "0.30268439", "0.10040308"))

    import asyncio

    asyncio.run(_seed())

    assert admin_main(["--db-path", str(db_file), "profits"]) == 0
    out_profits = capsys.readouterr().out
    assert "0.30268439" in out_profits
    assert "RUNE/USDT: 0.30268439 USDT" in out_profits

    assert admin_main(["--db-path", str(db_file), "reset", "--no-redis"]) == 0
    out_reset = capsys.readouterr().out
    assert "Deleted trades    : 1" in out_reset
    assert "Profit counter    : 0 USDT" in out_reset

    assert admin_main(["--db-path", str(db_file), "profits"]) == 0
    out_after = capsys.readouterr().out
    assert "Total trades      : 0" in out_after
    assert "Net PnL (USDT)    : 0" in out_after


def test_admin_cli_inspect_pair_reads_redis_and_formats_decimal_spreads(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from arb_bot.core.exchange_rules import CoinTransferRules

    now_ms = int(time.time() * 1000)
    sample_events = [
        (
            Quote(
                exchange="binance",
                symbol="RUNE/USDT",
                bid_price=Decimal("1.9900"),
                bid_volume=Decimal("100"),
                ask_price=Decimal("2.0000"),
                ask_volume=Decimal("100"),
                timestamp_ms=now_ms - 120,
            ),
            None,
        ),
        (
            Quote(
                exchange="bybit",
                symbol="RUNE/USDT",
                bid_price=Decimal("2.0100"),
                bid_volume=Decimal("100"),
                ask_price=Decimal("2.0200"),
                ask_volume=Decimal("100"),
                timestamp_ms=now_ms - 80,
            ),
            None,
        ),
    ]
    sample_wallets = [
        CoinTransferRules(
            exchange="binance",
            asset="RUNE",
            deposit_enabled=True,
            withdraw_enabled=False,
            withdraw_status_known=True,
            updated_at_ms=now_ms - 5000,
        ),
        CoinTransferRules(
            exchange="bybit",
            asset="RUNE",
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_status_known=False,
            updated_at_ms=now_ms - 5000,
        ),
    ]

    monkeypatch.setattr(
        "arb_bot.services.admin.RedisBus.fetch_latest_market_events",
        AsyncMock(return_value=(sample_events, "1-0")),
    )
    monkeypatch.setattr(
        "arb_bot.services.admin.RedisBus.fetch_wallet_statuses",
        AsyncMock(return_value=sample_wallets),
    )
    monkeypatch.setattr(
        "arb_bot.services.admin.RedisBus.close",
        AsyncMock(),
    )

    assert admin_main(["inspect-pair", "rune/usdt"]) == 0
    out = capsys.readouterr().out
    assert "Live Market & Wallet Inspector: RUNE/USDT" in out
    assert "binance->bybit" in out
    assert "bybit->binance" in out
    assert "0.5000%" in out  # (2.01 - 2.00) / 2.00 = 0.5000% gross
    assert "0.3000%" in out  # 0.5000% - 0.2000% fees = 0.3000% net
    assert "Suspended" in out
    assert "PublicExchangeRestClient" in out
