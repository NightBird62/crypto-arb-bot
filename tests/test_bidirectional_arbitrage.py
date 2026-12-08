"""Verification tests for bidirectional (Binance <-> Bybit) arbitrage."""

import asyncio
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path
import time

import aiosqlite
from loguru import logger
import pytest

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.services.engine import load_config, process_quote, run_engine


def _make_quote(
    exchange: str,
    symbol: str,
    bid: str,
    ask: str,
    ts_ms: int,
    *,
    bid_vol: str = "25.0",
    ask_vol: str = "25.0",
) -> Quote:
    return Quote(
        exchange=exchange,
        symbol=symbol,
        bid_price=Decimal(bid),
        bid_volume=Decimal(bid_vol),
        ask_price=Decimal(ask),
        ask_volume=Decimal(ask_vol),
        timestamp_ms=ts_ms,
    )


def test_strategy_picks_higher_net_profit_when_both_routes_exceed_threshold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When both Binance->Bybit and Bybit->Binance exceed min_spread_pct, pick higher net profit."""
    fixed_now_s = 1_730_100_000.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = int(fixed_now_s * 1000)

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("100.0"),
        taker_fees={
            "binance": Decimal("0.00075"),
            "bybit": Decimal("0.00100"),
            "okx": Decimal("0.00100"),
        },
        exchanges=("Binance", "Bybit", "OKX"),
    )

    state = MarketState()
    # Route 1 (Binance -> Bybit): ask=100.00, bid=100.30 -> gross=0.0030, fees=0.00175, net=0.00125 (0.125%)
    # Route 2 (Binance -> OKX): ask=100.00, bid=100.50 -> gross=0.0050, fees=0.00175, net=0.00325 (0.325%)
    state.update_quote(_make_quote("binance", "SOL/USDT", bid="99.90", ask="100.00", ts_ms=now_ms))
    state.update_quote(_make_quote("bybit", "SOL/USDT", bid="100.30", ask="100.40", ts_ms=now_ms))
    state.update_quote(_make_quote("okx", "SOL/USDT", bid="100.50", ask="100.60", ts_ms=now_ms))

    signal = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert signal is not None
    assert signal.buy_exchange == "binance"
    assert signal.sell_exchange == "okx"
    assert signal.buy_price == Decimal("100.00")
    assert signal.sell_price == Decimal("100.50")
    assert signal.spread_net_pct == Decimal("0.32500")
    assert signal.estimated_profit_usdt == Decimal("0.3245000")

    # Flip so Bybit -> Binance yields highest net profit (0.42500%)
    state.update_quote(_make_quote("bybit", "SOL/USDT", bid="99.90", ask="100.00", ts_ms=now_ms))
    state.update_quote(_make_quote("binance", "SOL/USDT", bid="100.60", ask="100.70", ts_ms=now_ms))
    signal_r1 = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert signal_r1 is not None
    assert signal_r1.buy_exchange == "bybit"
    assert signal_r1.sell_exchange == "binance"
    assert signal_r1.buy_price == Decimal("100.00")
    assert signal_r1.sell_price == Decimal("100.60")
    assert signal_r1.spread_net_pct == Decimal("0.42500")
    assert signal_r1.estimated_profit_usdt == Decimal("0.424550")


def test_strategy_independent_freshness_and_side_liquidity_per_route(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each route independently verifies quote freshness and executable side volume."""
    fixed_now_s = 1_730_100_050.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = int(fixed_now_s * 1000)

    # 3-exchange setup: stale Binance quote invalidates Binance routes only; Bybit -> OKX stays valid
    strategy_3ex = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50.0"),
        default_taker_fee=Decimal("0.001"),
        exchanges=("binance", "bybit", "okx"),
    )
    state_3ex = MarketState()
    state_3ex.update_quote(
        _make_quote("binance", "LINK/USDT", bid="19.45", ask="19.50", ts_ms=now_ms - 2500)
    )
    state_3ex.update_quote(
        _make_quote("bybit", "LINK/USDT", bid="19.95", ask="20.00", ts_ms=now_ms - 100)
    )
    state_3ex.update_quote(
        _make_quote("okx", "LINK/USDT", bid="20.10", ask="20.15", ts_ms=now_ms - 100)
    )

    sig = strategy_3ex.evaluate(state_3ex, "LINK/USDT", now_ms=now_ms)
    assert sig is not None
    assert sig.buy_exchange == "bybit"
    assert sig.sell_exchange == "okx"

    # Zero ask_volume on Binance blocks Binance -> Bybit, but Bybit -> Binance remains valid
    strategy_2ex = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50.0"),
        default_taker_fee=Decimal("0.001"),
    )
    state_2ex = MarketState()
    state_2ex.update_quote(
        _make_quote("binance", "ARB/USDT", bid="1.0050", ask="1.0060", ts_ms=now_ms, ask_vol="0")
    )
    state_2ex.update_quote(
        _make_quote("bybit", "ARB/USDT", bid="0.9990", ask="1.0000", ts_ms=now_ms, ask_vol="50")
    )

    sig_reverse = strategy_2ex.evaluate(state_2ex, "ARB/USDT", now_ms=now_ms)
    assert sig_reverse is not None
    assert sig_reverse.buy_exchange == "bybit"
    assert sig_reverse.sell_exchange == "binance"


@pytest.mark.asyncio
async def test_paper_executor_bybit_to_binance_asymmetric_fees_and_balances() -> None:
    """Verify Bybit -> Binance execution debits Bybit USDT, sells base on Binance, and uses asymmetric fees."""
    executor = PaperExecutor(
        trade_size_usdt=Decimal("100.0"),
        initial_usdt_balance=Decimal("500.0"),
        initial_crypto_balance=Decimal("50.0"),
        taker_fees={"binance": Decimal("0.00075"), "bybit": Decimal("0.00125")},
    )

    signal = TradeSignal(
        pair="LINK/USDT",
        buy_exchange="bybit",
        sell_exchange="binance",
        buy_price=Decimal("20.00"),
        sell_price=Decimal("20.10"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.30"),
        timestamp_ms=int(time.time() * 1000),
    )

    result = await executor.execute_arbitrage(signal)

    # Vol = 100 / 20.00 = 5.0 LINK
    # Buy on Bybit: notional = 100.00, fee (0.125%) = 0.12500 -> debit = 100.12500 USDT
    # Sell on Binance: notional = 100.50, fee (0.075%) = 0.075375 -> credit = 100.424625 USDT
    # Total fees = 0.200375, Gross PnL = 0.50, Net PnL = 0.299625
    assert result.success is True
    assert result.buy_exchange == "bybit"
    assert result.sell_exchange == "binance"
    assert result.volume == Decimal("5.00000000")
    assert result.fees_total_usdt == Decimal("0.2003750000000")
    assert result.net_pnl_usdt == Decimal("0.2996250000000")

    assert executor.get_balance("bybit", "USDT") == Decimal("399.8750000000000")
    assert executor.get_balance("bybit", "LINK") == Decimal("55.00000000")
    assert executor.get_balance("binance", "LINK") == Decimal("45.00000000")
    assert executor.get_balance("binance", "USDT") == Decimal("600.4246250000000")

    total_usdt = executor.get_balance("binance", "USDT") + executor.get_balance("bybit", "USDT")
    total_link = executor.get_balance("binance", "LINK") + executor.get_balance("bybit", "LINK")
    assert total_usdt == Decimal("1000.0") + result.net_pnl_usdt
    assert total_link == Decimal("100.0")


@pytest.mark.asyncio
async def test_paper_executor_bidirectional_roundtrip_and_base_on_buy() -> None:
    """Verify alternating Binance->Bybit and Bybit->Binance trades in quote_always and base_on_buy modes."""
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_usdt_balance=Decimal("1000.0"),
        initial_crypto_balance=Decimal("100.0"),
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fee_currency_mode="base_on_buy",
    )

    sig_r1 = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.15"),
        timestamp_ms=int(time.time() * 1000),
    )
    sig_r2 = TradeSignal(
        pair="ARB/USDT",
        buy_exchange="bybit",
        sell_exchange="binance",
        buy_price=Decimal("1.00"),
        sell_price=Decimal("1.01"),
        spread_net_pct=Decimal("0.80"),
        estimated_profit_usdt=Decimal("0.40"),
        timestamp_ms=int(time.time() * 1000),
    )

    res1 = await executor.execute_arbitrage(sig_r1)
    res2 = await executor.execute_arbitrage(sig_r2)

    assert res1.success is True and res1.buy_exchange == "binance" and res1.sell_exchange == "bybit"
    assert res2.success is True and res2.buy_exchange == "bybit" and res2.sell_exchange == "binance"
    assert res1.net_pnl_usdt > Decimal("0")
    assert res2.net_pnl_usdt > Decimal("0")

    # SOL bought on Binance (minus base fee 0.0005), sold on Bybit
    assert executor.get_balance("binance", "SOL") == Decimal("100.49950000")
    assert executor.get_balance("bybit", "SOL") == Decimal("99.50000000")
    # ARB bought on Bybit (50 - 0.05 fee = 49.95), sold on Binance (50)
    assert executor.get_balance("bybit", "ARB") == Decimal("149.95000000")
    assert executor.get_balance("binance", "ARB") == Decimal("50.00000000")


@pytest.mark.asyncio
async def test_paper_executor_bybit_to_binance_insufficient_balances() -> None:
    """Reject Bybit->Binance when Bybit lacks USDT or Binance lacks base asset without mutating wallets."""
    sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="bybit",
        sell_exchange="binance",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.15"),
        timestamp_ms=int(time.time() * 1000),
    )

    low_bybit_usdt = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "bybit": {"USDT": Decimal("40.00"), "SOL": Decimal("10.0")},
            "binance": {"USDT": Decimal("1000.0"), "SOL": Decimal("10.0")},
        },
    )
    res_low_usdt = await low_bybit_usdt.execute_arbitrage(sig)
    assert res_low_usdt.success is False
    assert res_low_usdt.error_message is not None
    assert "Insufficient USDT balance on bybit" in res_low_usdt.error_message
    assert low_bybit_usdt.get_balance("bybit", "USDT") == Decimal("40.00")
    assert low_bybit_usdt.get_balance("binance", "SOL") == Decimal("10.0")

    low_binance_sol = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "bybit": {"USDT": Decimal("1000.0"), "SOL": Decimal("10.0")},
            "binance": {"USDT": Decimal("1000.0"), "SOL": Decimal("0.20")},
        },
    )
    res_low_sol = await low_binance_sol.execute_arbitrage(sig)
    assert res_low_sol.success is False
    assert res_low_sol.error_message is not None
    assert "Insufficient SOL reserve on binance" in res_low_sol.error_message
    assert low_binance_sol.get_balance("bybit", "USDT") == Decimal("1000.0")
    assert low_binance_sol.get_balance("binance", "SOL") == Decimal("0.20")


@pytest.mark.asyncio
async def test_engine_logs_routes_and_sqlite_persists_both_directions(
    tmp_path: Path,
) -> None:
    """Verify Engine logs route=binance->bybit / route=bybit->binance and SQLite saves exchange columns."""
    now_ms = int(time.time() * 1000)
    quotes = [
        # Route 1: SOL/USDT binance -> bybit
        _make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms),
        _make_quote("bybit", "SOL/USDT", "100.40", "100.50", ts_ms=now_ms),
        # Route 2: LINK/USDT bybit -> binance
        _make_quote("bybit", "LINK/USDT", "19.90", "20.00", ts_ms=now_ms),
        _make_quote("binance", "LINK/USDT", "20.10", "20.20", ts_ms=now_ms),
        # Route 2 failure case: ARB/USDT bybit -> binance with low binance ARB
        _make_quote("bybit", "ARB/USDT", "0.999", "1.000", ts_ms=now_ms),
        _make_quote("binance", "ARB/USDT", "1.010", "1.015", ts_ms=now_ms),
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
    db_file = tmp_path / "bidirectional_trades.db"
    config["storage"] = {"db_path": str(db_file)}
    config["simulation"] = {"enabled": False}
    config["risk"]["min_spread_pct"] = "0.20"
    config["risk"]["default_trade_size_usdt"] = "50.0"
    config["fees"] = {
        "default_taker_fee": "0.001",
        "exchanges": {"binance": "0.00075", "bybit": "0.00100"},
    }
    config["paper"] = {
        "initial_usdt_balance": "1000.0",
        "initial_crypto_balance": "0",
        "auto_rebalance": False,
    }

    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10"), "LINK": Decimal("20"), "ARB": Decimal("1")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10"), "LINK": Decimal("20"), "ARB": Decimal("100")},
        },
        taker_fees={"binance": Decimal("0.00075"), "bybit": Decimal("0.00100")},
        auto_rebalance=False,
    )
    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    logged_messages: list[str] = []
    sink_id = logger.add(lambda msg: logged_messages.append(str(msg)), level="INFO")
    try:
        await run_engine(
            config,
            redis_bus=InMemoryBus(),
            executor=executor,
            repository=repo,
            stop_event=asyncio.Event(),
        )
    finally:
        logger.remove(sink_id)

    recent = await repo.get_recent_trades(limit=10)
    await repo.close()

    assert len(recent) == 3

    async with aiosqlite.connect(db_file) as raw_conn:
        async with raw_conn.execute(
            "SELECT pair, buy_exchange, sell_exchange, success FROM trades ORDER BY rowid ASC;"
        ) as cur:
            rows = await cur.fetchall()

    assert rows == [
        ("SOL/USDT", "binance", "bybit", 1),
        ("LINK/USDT", "bybit", "binance", 1),
        ("ARB/USDT", "bybit", "binance", 0),
    ]

    joined_logs = "\n".join(logged_messages)
    assert "route=binance->bybit" in joined_logs
    assert "route=bybit->binance" in joined_logs
    assert "Paper trade executed & saved" in joined_logs
    assert "Paper trade rejected pre-trade & recorded" in joined_logs
    assert joined_logs.count("route=bybit->binance") >= 3

    # Verify process_quote directly for Bybit -> Binance as well
    state = MarketState()
    strat = ArbitrageStrategy(taker_fees={"binance": "0.00075", "bybit": "0.00100"})
    risk = RiskManager()
    async with SqliteRepository(db_path=":memory:") as mem_repo:
        await process_quote(
            _make_quote("bybit", "SOL/USDT", "99.90", "100.00", ts_ms=int(time.time() * 1000)),
            state,
            strat,
            risk,
            executor,
            mem_repo,
        )
        res = await process_quote(
            _make_quote("binance", "SOL/USDT", "100.40", "100.50", ts_ms=int(time.time() * 1000)),
            state,
            strat,
            risk,
            executor,
            mem_repo,
        )
        assert res is not None
        assert res.success is True
        assert res.buy_exchange == "bybit"
        assert res.sell_exchange == "binance"
