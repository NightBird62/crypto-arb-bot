"""Risk management and market data filtration tests (Phase 3)."""

import time
from decimal import Decimal
from pathlib import Path

import pytest

from arb_bot.core.market_state import MarketState
from arb_bot.core.models import Quote, TradeSignal
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy


def _make_quote(
    exchange: str,
    symbol: str,
    bid: str,
    ask: str,
    timestamp_ms: int,
) -> Quote:
    return Quote(
        exchange=exchange,
        symbol=symbol,
        bid_price=Decimal(bid),
        bid_volume=Decimal("100.0"),
        ask_price=Decimal(ask),
        ask_volume=Decimal("100.0"),
        timestamp_ms=timestamp_ms,
    )


def _make_signal(
    spread_net_pct: str = "0.10",
    buy_price: str = "100.00",
    sell_price: str = "100.30",
    estimated_profit_usdt: str = "0.05",
    timestamp_ms: int = 1_730_000_000_000,
) -> TradeSignal:
    return TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal(buy_price),
        sell_price=Decimal(sell_price),
        spread_net_pct=Decimal(spread_net_pct),
        estimated_profit_usdt=Decimal(estimated_profit_usdt),
        timestamp_ms=timestamp_ms,
    )


def test_reject_stale_quotes_above_threshold(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject quotes with age delta = 2500 ms when max_age_ms = 2000 ms."""
    fixed_now_s = 1_730_000_000.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_000_000

    stale_quote = _make_quote(
        exchange="binance",
        symbol="SOL/USDT",
        bid="99.90",
        ask="100.00",
        timestamp_ms=now_ms - 2500,
    )
    fresh_counterpart = _make_quote(
        exchange="bybit",
        symbol="SOL/USDT",
        bid="101.00",
        ask="101.10",
        timestamp_ms=now_ms - 150,
    )

    assert MarketState.is_quote_fresh_raw(stale_quote, max_age_ms=2000, now_ms=now_ms) is False

    state = MarketState()
    state.update_quote(stale_quote)
    state.update_quote(fresh_counterpart)

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50.0"),
        default_taker_fee=Decimal("0.001"),
    )
    # Even with 1.00% gross spread, stale buy quote must prevent signal emission
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None


def test_accept_fresh_quotes_within_threshold(monkeypatch: pytest.MonkeyPatch) -> None:
    """Accept quotes with age delta = 150 ms when max_age_ms = 2000 ms."""
    fixed_now_s = 1_730_000_000.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_000_000

    binance_quote = _make_quote(
        exchange="binance",
        symbol="SOL/USDT",
        bid="99.90",
        ask="100.00",
        timestamp_ms=now_ms - 150,
    )
    bybit_quote = _make_quote(
        exchange="bybit",
        symbol="SOL/USDT",
        bid="100.35",
        ask="100.45",
        timestamp_ms=now_ms - 150,
    )

    assert MarketState.is_quote_fresh_raw(binance_quote, max_age_ms=2000, now_ms=now_ms) is True
    assert MarketState.is_quote_fresh_raw(bybit_quote, max_age_ms=2000, now_ms=now_ms) is True

    state = MarketState()
    state.update_quote(binance_quote)
    state.update_quote(bybit_quote)

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50.0"),
        default_taker_fee=Decimal("0.001"),
    )
    signal = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert signal is not None
    assert signal.buy_exchange == "binance"
    assert signal.sell_exchange == "bybit"
    assert signal.spread_net_pct == Decimal("0.15")


def test_rate_limiter_blocks_eleventh_trade_within_one_minute(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allow 10 trades in a 60s window and block the 11th trade."""
    current_s = 1_730_000_100.0
    monkeypatch.setattr(time, "time", lambda: current_s)

    risk = RiskManager(
        min_spread_pct=Decimal("0.05"),
        max_trades_per_min=10,
        trade_size_usdt=Decimal("50.0"),
    )
    signal = _make_signal(spread_net_pct="0.10")

    # First 10 trades spaced 5 seconds apart (total 45s < 60s) must succeed
    for i in range(10):
        now_ms = int(current_s * 1000)
        assert bool(risk.check(signal, now_ms=now_ms)) is True, f"Trade #{i + 1} should be allowed"
        risk.commit(now_ms)
        current_s += 5.0

    # 11th trade within the same 1-minute window (at t + 50s) must be blocked
    assert bool(risk.check(signal, now_ms=int(current_s * 1000))) is False

    # Advance past 60s from the first trade (t + 61s) -> slot frees up
    current_s = 1_730_000_161.0
    assert bool(risk.check(signal, now_ms=int(current_s * 1000))) is True


def test_min_spread_threshold_rejects_004_when_threshold_is_005(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject signal with 0.04% net spread when min_spread_pct is 0.05%."""
    fixed_now_s = 1_730_000_200.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_200_000

    risk = RiskManager(
        min_spread_pct=Decimal("0.05"),
        max_trades_per_min=10,
        trade_size_usdt=Decimal("50.0"),
    )

    below_threshold_signal = _make_signal(
        spread_net_pct="0.04",
        estimated_profit_usdt="0.02",
        timestamp_ms=now_ms,
    )
    at_threshold_signal = _make_signal(
        spread_net_pct="0.05",
        estimated_profit_usdt="0.025",
        timestamp_ms=now_ms,
    )

    assert bool(risk.check(below_threshold_signal, now_ms=now_ms)) is False
    assert bool(risk.check(at_threshold_signal, now_ms=now_ms)) is True

    # Also verify strategy-level filtering for 0.04% net spread:
    # Gross = (100.24 - 100.00) / 100.00 = 0.0024 (0.24%)
    # Fees = 0.001 + 0.001 = 0.0020 (0.20%) -> Net = 0.0004 (0.04% < 0.05%)
    state = MarketState()
    state.update_quote(_make_quote("binance", "SOL/USDT", "99.90", "100.00", now_ms))
    state.update_quote(_make_quote("bybit", "SOL/USDT", "100.24", "100.30", now_ms))

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("50.0"),
        default_taker_fee=Decimal("0.001"),
    )
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None


def test_risk_manager_respects_configured_negative_test_threshold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Allow non-positive test spreads only when min_spread_pct is explicitly <= 0."""
    fixed_now_s = 1_730_000_300.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_300_000

    test_risk = RiskManager(
        min_spread_pct=Decimal("-0.01"),
        max_trades_per_min=10,
        trade_size_usdt=Decimal("50.0"),
    )
    negative_in_range = _make_signal(
        spread_net_pct="-0.005",
        estimated_profit_usdt="-0.0025",
        timestamp_ms=now_ms,
    )
    negative_below_threshold = _make_signal(
        spread_net_pct="-0.02",
        estimated_profit_usdt="-0.01",
        timestamp_ms=now_ms,
    )

    assert bool(test_risk.check(negative_in_range, now_ms=now_ms)) is True
    assert bool(test_risk.check(negative_below_threshold, now_ms=now_ms)) is False

    prod_risk = RiskManager(
        min_spread_pct=Decimal("0.05"),
        max_trades_per_min=10,
        trade_size_usdt=Decimal("50.0"),
    )
    assert bool(prod_risk.check(negative_in_range, now_ms=now_ms)) is False


async def test_process_quote_respects_enforce_wallet_transfer_checks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bypass suspended-transfer block only when enforce_wallet_transfer_checks is False."""
    from arb_bot.adapters.execution.paper_executor import PaperExecutor
    from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
    from arb_bot.core.exchange_rules import CoinTransferRules, ExchangeRulesRegistry
    from arb_bot.services.engine import process_quote

    fixed_now_s = 1_730_000_400.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_400_000

    rules_registry = ExchangeRulesRegistry(block_on_suspended_transfers=True)
    rules_registry.update_wallet_rules(
        CoinTransferRules(
            exchange="binance",
            asset="RUNE",
            deposit_enabled=True,
            withdraw_enabled=False,
            withdraw_status_known=True,
            updated_at_ms=now_ms,
        )
    )
    rules_registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="RUNE",
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_status_known=False,
            updated_at_ms=now_ms,
        )
    )

    state = MarketState()
    state.update_quote(
        _make_quote(
            exchange="binance",
            symbol="RUNE/USDT",
            bid="1.99",
            ask="2.00",
            timestamp_ms=now_ms,
        )
    )
    bybit_quote = _make_quote(
        exchange="bybit",
        symbol="RUNE/USDT",
        bid="2.02",
        ask="2.03",
        timestamp_ms=now_ms,
    )

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
    )
    executor = PaperExecutor(
        trade_size_usdt=Decimal("25.0"),
        initial_usdt_balance=Decimal("1000"),
        initial_crypto_balance=Decimal("100"),
        default_taker_fee=Decimal("0.001"),
        pairs=["RUNE/USDT"],
    )

    async with SqliteRepository(db_path=tmp_path / "transfer_test.db") as repo:
        strict_risk = RiskManager(
            min_spread_pct=Decimal("0.05"),
            trade_size_usdt=Decimal("25.0"),
            enforce_wallet_transfer_checks=True,
        )
        blocked = await process_quote(
            quote=bybit_quote,
            market_state=state,
            strategy=strategy,
            risk_manager=strict_risk,
            executor=executor,
            repository=repo,
            rules_registry=rules_registry,
            require_open_transfers=True,
            now_ms=now_ms,
        )
        assert blocked is None

        bypass_risk = RiskManager(
            min_spread_pct=Decimal("0.05"),
            trade_size_usdt=Decimal("25.0"),
            enforce_wallet_transfer_checks=False,
        )
        allowed = await process_quote(
            quote=bybit_quote,
            market_state=state,
            strategy=strategy,
            risk_manager=bypass_risk,
            executor=executor,
            repository=repo,
            rules_registry=rules_registry,
            require_open_transfers=True,
            now_ms=now_ms,
        )
        assert allowed is not None
        assert allowed.success is True


def test_strategy_rejects_excessive_inter_exchange_quote_skew(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reject phantom spreads when one exchange quote lags behind the other beyond max_quote_skew_ms."""
    fixed_now_s = 1_730_000_500.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_500_000

    state = MarketState()
    # Both quotes are within max_quote_age_ms=2000, but 900ms apart (> max_quote_skew_ms=500)
    state.update_quote(_make_quote("binance", "SOL/USDT", "99.90", "100.00", now_ms - 1000))
    state.update_quote(_make_quote("bybit", "SOL/USDT", "100.50", "100.60", now_ms - 100))

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.20"),
        max_quote_age_ms=2000,
        max_quote_skew_ms=500,
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
    )
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # Refresh binance quote within 200ms skew -> signal is accepted
    state.update_quote(_make_quote("binance", "SOL/USDT", "99.90", "100.00", now_ms - 300))
    signal = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert signal is not None
    assert signal.buy_exchange == "binance"
    assert signal.sell_exchange == "bybit"


def test_strategy_enforces_min_depth_multiplier_l2_cushion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Require L2 book depth to cover min_depth_multiplier * target_vol at profitable prices."""
    from arb_bot.core.models import OrderBookSnapshot

    fixed_now_s = 1_730_000_600.0
    monkeypatch.setattr(time, "time", lambda: fixed_now_s)
    now_ms = 1_730_000_600_000

    state = MarketState()
    # Trade size = 25 USDT @ 100.00 => target_vol = 0.25 SOL; 2x cushion => 0.50 SOL
    state.update_quote(_make_quote("binance", "SOL/USDT", "99.95", "100.00", now_ms))
    state.update_quote(_make_quote("bybit", "SOL/USDT", "100.50", "100.55", now_ms))

    # Thin L2 book: only 0.30 SOL available (enough for 1x, NOT enough for 2x)
    state.update_orderbook(
        OrderBookSnapshot(
            exchange="binance",
            symbol="SOL/USDT",
            bids=((Decimal("99.95"), Decimal("10")),),
            asks=((Decimal("100.00"), Decimal("0.30")),),
            timestamp_ms=now_ms,
        )
    )
    state.update_orderbook(
        OrderBookSnapshot(
            exchange="bybit",
            symbol="SOL/USDT",
            bids=((Decimal("100.50"), Decimal("10")),),
            asks=((Decimal("100.55"), Decimal("10")),),
            timestamp_ms=now_ms,
        )
    )

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.20"),
        max_quote_age_ms=2000,
        min_depth_multiplier=Decimal("2.0"),
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
    )
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # Sufficient L2 cushion (0.60 SOL >= 0.50 SOL) -> signal is accepted
    state.update_orderbook(
        OrderBookSnapshot(
            exchange="binance",
            symbol="SOL/USDT",
            bids=((Decimal("99.95"), Decimal("10")),),
            asks=((Decimal("100.00"), Decimal("0.60")),),
            timestamp_ms=now_ms,
        )
    )
    signal = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert signal is not None
    assert signal.buy_exchange == "binance"
    assert signal.sell_exchange == "bybit"
