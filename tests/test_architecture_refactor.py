"""Architectural & invariant verification suite for the refactored codebase."""

import ast
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import ConfigValidationError, ModelValidationError
from arb_bot.core.market_state import MarketSnapshot, MarketState
from arb_bot.core.models import ExecutionResult, OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.portfolio import PortfolioBalancesSnapshot, PortfolioLedger
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ExchangeId, ExecutionStatus
from arb_bot.services.engine import process_quote

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SERVICES_DIR = PROJECT_ROOT / "src" / "arb_bot" / "services"


def test_quote_enforces_domain_invariants_at_construction() -> None:
    """Reject locked/crossed quotes, non-positive prices, negative volumes, invalid timestamps, NaN/Inf, and float."""
    valid = Quote(
        exchange="binance",
        symbol="SOL/USDT",
        bid_price=Decimal("100.00"),
        bid_volume=Decimal("0"),
        ask_price=Decimal("100.01"),
        ask_volume=Decimal("5"),
        timestamp_ms=1_730_000_000_000,
    )
    assert valid.exchange == ExchangeId.BINANCE

    invalid_cases = [
        # locked: bid == ask
        dict(bid_price="100.00", ask_price="100.00"),
        # crossed: bid > ask
        dict(bid_price="100.05", ask_price="100.00"),
        # non-positive prices
        dict(bid_price="0", ask_price="100.00"),
        dict(bid_price="-1", ask_price="100.00"),
        # negative volume
        dict(bid_volume="-0.1"),
        dict(ask_volume="-0.1"),
        # non-positive timestamp
        dict(timestamp_ms=0),
        dict(timestamp_ms=-5),
        # non-finite Decimals
        dict(bid_price=Decimal("NaN")),
        dict(ask_price=Decimal("Infinity")),
        # float input
        dict(bid_price=100.0),
    ]
    for overrides in invalid_cases:
        kwargs = {
            "exchange": "binance",
            "symbol": "SOL/USDT",
            "bid_price": Decimal("99.90"),
            "bid_volume": Decimal("10"),
            "ask_price": Decimal("100.00"),
            "ask_volume": Decimal("10"),
            "timestamp_ms": 1_730_000_000_000,
        }
        kwargs.update(overrides)
        with pytest.raises(ModelValidationError):
            Quote(**kwargs)  # type: ignore[arg-type]


def test_order_book_snapshot_enforces_sorted_uncrossed_invariants() -> None:
    """OrderBookSnapshot rejects unsorted bids/asks, duplicate prices, crossed book, and non-positive values."""
    valid = OrderBookSnapshot(
        exchange="bybit",
        symbol="SOL/USDT",
        bids=[(Decimal("100.00"), Decimal("5")), (Decimal("99.50"), Decimal("10"))],
        asks=[(Decimal("100.10"), Decimal("4")), (Decimal("100.50"), Decimal("8"))],
        timestamp_ms=1_730_000_000_000,
    )
    assert valid.exchange == ExchangeId.BYBIT

    # Unsorted bids (ascending instead of descending)
    with pytest.raises(ModelValidationError, match="descending"):
        OrderBookSnapshot(
            exchange="bybit",
            symbol="SOL/USDT",
            bids=[(Decimal("99.50"), Decimal("10")), (Decimal("100.00"), Decimal("5"))],
            asks=[(Decimal("100.10"), Decimal("4"))],
            timestamp_ms=1_730_000_000_000,
        )

    # Duplicate bid prices
    with pytest.raises(ModelValidationError, match="descending"):
        OrderBookSnapshot(
            exchange="bybit",
            symbol="SOL/USDT",
            bids=[(Decimal("100.00"), Decimal("5")), (Decimal("100.00"), Decimal("10"))],
            asks=[(Decimal("100.10"), Decimal("4"))],
            timestamp_ms=1_730_000_000_000,
        )

    # Unsorted asks (descending instead of ascending)
    with pytest.raises(ModelValidationError, match="ascending"):
        OrderBookSnapshot(
            exchange="bybit",
            symbol="SOL/USDT",
            bids=[(Decimal("100.00"), Decimal("5"))],
            asks=[(Decimal("100.50"), Decimal("8")), (Decimal("100.10"), Decimal("4"))],
            timestamp_ms=1_730_000_000_000,
        )

    # Crossed/locked book
    with pytest.raises(ModelValidationError, match="Crossed/locked"):
        OrderBookSnapshot(
            exchange="bybit",
            symbol="SOL/USDT",
            bids=[(Decimal("100.10"), Decimal("5"))],
            asks=[(Decimal("100.10"), Decimal("4"))],
            timestamp_ms=1_730_000_000_000,
        )

    # Non-positive level volume or price
    with pytest.raises(ModelValidationError):
        OrderBookSnapshot(
            exchange="bybit",
            symbol="SOL/USDT",
            bids=[(Decimal("100.00"), Decimal("0"))],
            asks=[(Decimal("100.10"), Decimal("4"))],
            timestamp_ms=1_730_000_000_000,
        )


def test_execution_result_enforces_status_and_pair_invariants() -> None:
    """ExecutionResult enforces normalized pair and rejects non-zero amounts on non-executed statuses."""
    ok = ExecutionResult(
        signal_id="sig-1",
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        executed_buy_price=Decimal("100.00"),
        executed_sell_price=Decimal("100.50"),
        volume=Decimal("1"),
        net_pnl_usdt=Decimal("0.30"),
        fees_total_usdt=Decimal("0.20"),
        status=ExecutionStatus.FULL_ARBITRAGE,
        timestamp_ms=1_730_000_000_000,
    )
    assert ok.success is True
    assert ok.is_executed is True
    assert ok.pair == "SOL/USDT"

    for executed_unwind in (ExecutionStatus.ONE_LEG_UNWOUND, ExecutionStatus.ONE_LEG_FAILED):
        unwind_res = ExecutionResult(
            signal_id="sig-unwind",
            pair="SOL/USDT",
            buy_exchange="binance",
            sell_exchange="bybit",
            executed_buy_price=Decimal("100.00"),
            executed_sell_price=Decimal("99.50"),
            volume=Decimal("1"),
            net_pnl_usdt=Decimal("-0.70"),
            fees_total_usdt=Decimal("0.20"),
            status=executed_unwind,
            error_message="unwind",
            timestamp_ms=1_730_000_000_000,
        )
        assert unwind_res.success is False
        assert unwind_res.is_executed is True

    with pytest.raises(ModelValidationError, match="zero volume"):
        ExecutionResult(
            signal_id="sig-bad",
            pair="SOL/USDT",
            buy_exchange="binance",
            sell_exchange="bybit",
            executed_buy_price=Decimal("100.00"),
            executed_sell_price=Decimal("100.50"),
            volume=Decimal("1"),
            net_pnl_usdt=Decimal("0"),
            fees_total_usdt=Decimal("0"),
            status=ExecutionStatus.REJECTED_PRE_TRADE,
            error_message="blocked",
            timestamp_ms=1_730_000_000_000,
        )


def test_risk_manager_check_is_pure_until_commit() -> None:
    """Repeated RiskManager.check() calls must not consume rate-limit slots; commit() mutates state."""
    now_ms = 1_730_000_000_000
    risk = RiskManager(
        min_spread_pct=Decimal("0.05"),
        max_trades_per_min=1,
        trade_size_usdt=Decimal("50"),
        max_trade_size_usdt=Decimal("100"),
    )
    signal = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.40"),
        spread_net_pct=Decimal("0.20"),
        estimated_profit_usdt=Decimal("0.10"),
        timestamp_ms=now_ms,
    )

    for _ in range(5):
        check_res = risk.check(signal, now_ms=now_ms)
        assert check_res.allowed is True

    risk.commit(now_ms)
    after_commit = risk.check(signal, now_ms=now_ms + 100)
    assert after_commit.allowed is False
    assert after_commit.code is not None


def test_immutable_market_and_portfolio_snapshots_isolate_mtm_valuation() -> None:
    """MarketSnapshot and PortfolioBalancesSnapshot isolate point-in-time state from subsequent mutations."""
    now_ms = 1_730_000_000_000
    state = MarketState()
    state.update_quote(
        Quote(
            exchange="binance",
            symbol="SOL/USDT",
            bid_price=Decimal("99.90"),
            bid_volume=Decimal("10"),
            ask_price=Decimal("100.10"),
            ask_volume=Decimal("10"),
            timestamp_ms=now_ms,
        )
    )
    ledger = PortfolioLedger(
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("5")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("5")},
        }
    )

    market_snap = state.snapshot()
    balances_snap = ledger.snapshot()
    assert isinstance(market_snap, MarketSnapshot)
    assert isinstance(balances_snap, PortfolioBalancesSnapshot)

    # Mutate both live objects AFTER taking snapshots
    state.update_quote(
        Quote(
            exchange="binance",
            symbol="SOL/USDT",
            bid_price=Decimal("199.90"),
            bid_volume=Decimal("10"),
            ask_price=Decimal("200.10"),
            ask_volume=Decimal("10"),
            timestamp_ms=now_ms + 100,
        )
    )
    ledger.apply_primary_fills(
        buy_exchange=ExchangeId.BINANCE,
        sell_exchange=ExchangeId.BYBIT,
        base_asset="SOL",
        quote_asset="USDT",
        buy_vol=Decimal("2"),
        total_buy_debit=Decimal("200"),
        buy_received_base=Decimal("2"),
        sell_vol=Decimal("2"),
        sell_notional=Decimal("210"),
        sell_fee=Decimal("0.5"),
    )

    # Valuation computed from the earlier snapshots reflects 100.00 SOL and 2000 USDT
    val = PortfolioLedger.compute_valuation_from_snapshot(
        balances_snap,
        market_snap,
        max_quote_age_ms=2000,
        now_ms=now_ms + 100,
    )
    assert val.total_equity_usdt == Decimal("3000.00000000")
    assert val.initial_equity_usdt == Decimal("3000.00000000")


def test_app_config_parses_production_yaml_and_rejects_invalid_mapping() -> None:
    """AppConfig.from_mapping parses config/config.yaml cleanly and raises ConfigValidationError on bad input."""
    cfg_path = PROJECT_ROOT / "config" / "config.yaml"
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    app_cfg = AppConfig.from_mapping(raw)
    assert "SOL/USDT" in app_cfg.pairs
    assert isinstance(app_cfg.risk.min_profit_threshold_usdt, Decimal)

    bad = dict(raw)
    bad["pairs"] = ["INVALIDPAIR"]
    with pytest.raises(ConfigValidationError):
        AppConfig.from_mapping(bad)

    unknown_key = dict(raw)
    unknown_key["unexpected_section"] = {"foo": 1}
    with pytest.raises(ConfigValidationError):
        AppConfig.from_mapping(unknown_key)


@pytest.mark.asyncio
async def test_process_quote_skips_balance_snapshot_until_potential_spread_exists() -> None:
    """Hot-path optimization: get_balances_snapshot() is skipped when no spread exists."""
    now_ms = 1_730_000_000_000

    class SpyPaperExecutor(PaperExecutor):
        def __init__(self, **kwargs: object) -> None:
            super().__init__(**kwargs)  # type: ignore[arg-type]
            self.snapshot_calls = 0

        def get_balances_snapshot(self) -> PortfolioBalancesSnapshot:
            self.snapshot_calls += 1
            return super().get_balances_snapshot()

    state = MarketState()
    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.20"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50"),
        default_taker_fee=Decimal("0.001"),
        inventory_skew_max_bps=Decimal("10"),
    )
    risk = RiskManager(
        min_spread_pct=Decimal("0.20"),
        trade_size_usdt=Decimal("50"),
    )
    executor = SpyPaperExecutor(trade_size_usdt=Decimal("50"))

    async with SqliteRepository(db_path=":memory:") as repo:
        # Step 1: Single quote on Binance -> no counterpart, zero balance snapshots
        await process_quote(
            Quote(
                exchange="binance",
                symbol="SOL/USDT",
                bid_price=Decimal("99.90"),
                bid_volume=Decimal("10"),
                ask_price=Decimal("100.00"),
                ask_volume=Decimal("10"),
                timestamp_ms=now_ms,
            ),
            state,
            strategy,
            risk,
            executor,
            repo,
            now_ms=now_ms,
        )
        assert executor.snapshot_calls == 0

        # Step 2: Bybit quote with no spread -> zero balance snapshots
        await process_quote(
            Quote(
                exchange="bybit",
                symbol="SOL/USDT",
                bid_price=Decimal("99.95"),
                bid_volume=Decimal("10"),
                ask_price=Decimal("100.05"),
                ask_volume=Decimal("10"),
                timestamp_ms=now_ms,
            ),
            state,
            strategy,
            risk,
            executor,
            repo,
            now_ms=now_ms,
        )
        assert executor.snapshot_calls == 0

        # Step 3: Profitable Bybit quote -> triggers 1 lazy balance snapshot
        res = await process_quote(
            Quote(
                exchange="bybit",
                symbol="SOL/USDT",
                bid_price=Decimal("100.50"),
                bid_volume=Decimal("10"),
                ask_price=Decimal("100.60"),
                ask_volume=Decimal("10"),
                timestamp_ms=now_ms,
            ),
            state,
            strategy,
            risk,
            executor,
            repo,
            now_ms=now_ms,
        )
        assert res is not None and res.success is True
        assert executor.snapshot_calls == 1


def test_services_contain_no_concrete_adapter_isinstance_checks() -> None:
    """Services must interact via port interfaces, never isinstance(..., SqliteRepository|RedisBus|PaperExecutor)."""
    forbidden_names = {"SqliteRepository", "RedisBus", "PaperExecutor"}
    violations: list[str] = []

    for py_file in sorted(SERVICES_DIR.rglob("*.py")):
        source = py_file.read_text(encoding="utf-8")
        rel_path = py_file.relative_to(PROJECT_ROOT)
        tree = ast.parse(source, filename=str(rel_path))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "isinstance"
                and len(node.args) >= 2
            ):
                for sub in ast.walk(node.args[1]):
                    if isinstance(sub, ast.Name) and sub.id in forbidden_names:
                        violations.append(
                            f"{rel_path}:{node.lineno} isinstance(..., {sub.id}) leaks adapter type"
                        )

    assert not violations, "\n".join(violations)
