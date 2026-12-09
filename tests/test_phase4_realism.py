"""Unit and integration tests for Phase 4 realism upgrades:
- Volatility-linked dynamic queue-competition haircut
- Binance real-time @bookTicker + @depth20 hybrid overlay
- Transient REST 5xx / HTTP 504 timeout & ambiguous-fill reconciliation
- Inventory-aware spread skewing in ArbitrageStrategy + RiskManager
"""

import json
import time
from decimal import Decimal

import pytest

from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.execution.rest_simulator import SimulatedRestOrderClient
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.services.engine import load_config
from arb_bot.services.ingestor import build_feeds


def test_volatility_linked_queue_haircut() -> None:
    model = RealOrderBookFillModel(
        top_of_book_liquidity_ratio=Decimal("0.50"),
        min_top_of_book_liquidity_ratio=Decimal("0.10"),
        queue_haircut_rate_scale=Decimal("0.02"),
    )
    book = OrderBookSnapshot(
        exchange="binance",
        symbol="SOL/USDT",
        bids=[(Decimal("99.90"), Decimal("100")), (Decimal("99.00"), Decimal("200"))],
        asks=[(Decimal("100.00"), Decimal("100")), (Decimal("101.00"), Decimal("200"))],
        timestamp_ms=1_730_000_000_000,
    )

    # Quiet book (0 updates/sec): ratio = 0.50 -> 50 units at 100.00 -> 50-unit order fills at 100.00 (0 bps)
    assert model.effective_top_of_book_ratio(Decimal("0")) == Decimal("0.50")
    quiet_fill = model.simulate_fill_from_book("buy", book, Decimal("50"), update_rate=Decimal("0"))
    assert quiet_fill.avg_price == Decimal("100.00")
    assert quiet_fill.slippage_bps == Decimal("0.00")

    # Active book (10 updates/sec): ratio = 0.30 -> 30 at 100.00 + 20 at 101.00 -> avg 100.40 (40 bps)
    assert model.effective_top_of_book_ratio(Decimal("10")) == Decimal("0.30")
    active_fill = model.simulate_fill_from_book("buy", book, Decimal("50"), update_rate=Decimal("10"))
    assert active_fill.avg_price == Decimal("100.40")
    assert active_fill.slippage_bps == Decimal("40.00")

    # Extreme burst (50 updates/sec): clamped to min_top_of_book_liquidity_ratio = 0.10
    # 10 at 100.00 + 40 at 101.00 -> avg 100.80 (80 bps)
    assert model.effective_top_of_book_ratio(Decimal("50")) == Decimal("0.10")
    burst_fill = model.simulate_fill_from_book("buy", book, Decimal("50"), update_rate=Decimal("50"))
    assert burst_fill.avg_price == Decimal("100.80")
    assert burst_fill.slippage_bps == Decimal("80.00")


def test_binance_hybrid_realtime_bbo_depth20_overlay() -> None:
    feed = BinanceFeed(
        pairs=["SOL/USDT"],
        stream_type="depth20",
        depth_update_ms=100,
        enable_realtime_bbo=True,
    )
    assert (
        feed.build_ws_url()
        == "wss://stream.binance.com:9443/stream?streams=solusdt@depth20@100ms/solusdt@bookTicker"
    )

    # 1. Receive L2 depth20 snapshot
    depth_msg = json.dumps(
        {
            "stream": "solusdt@depth20@100ms",
            "data": {
                "bids": [["100.00", "10"], ["99.90", "25"], ["99.80", "50"]],
                "asks": [["100.10", "12"], ["100.20", "30"], ["100.30", "60"]],
            },
        }
    )
    q1 = feed.parse_message(depth_msg)
    assert q1 is not None and q1.bid_price == Decimal("100.00")

    # 2. Faster @bookTicker arrives improving bid to 100.05 and tightening ask to 100.08
    bbo_msg = json.dumps(
        {
            "stream": "solusdt@bookTicker",
            "data": {"s": "SOLUSDT", "b": "100.05", "B": "8", "a": "100.08", "A": "9"},
        }
    )
    q2 = feed.parse_message(bbo_msg)
    assert q2 is not None
    assert q2.bid_price == Decimal("100.05")
    assert q2.ask_price == Decimal("100.08")

    # Cached L2 book has real-time BBO overlaid at level 0 while preserving strictly uncrossed deeper levels
    book = feed.get_latest_orderbook("SOL/USDT")
    assert book is not None
    assert book.bids[0] == (Decimal("100.05"), Decimal("8"))
    assert book.bids[1] == (Decimal("100.00"), Decimal("10"))
    assert book.asks[0] == (Decimal("100.08"), Decimal("9"))
    assert book.asks[1] == (Decimal("100.10"), Decimal("12"))

    # Production config enables hybrid BBO overlay on Binance while keeping stream_type="depth20"
    feeds = build_feeds(load_config("config/config.yaml"))
    binance = next(f for f in feeds if isinstance(f, BinanceFeed))
    assert binance._stream_type == "depth20"  # type: ignore[attr-defined]
    assert binance._enable_realtime_bbo is True  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_rest_transient_5xx_timeout_and_ambiguous_reconciliation() -> None:
    # 1. Transient HTTP 503 rejects cleanly (not ambiguous)
    client_5xx = SimulatedRestOrderClient(transient_5xx_bps=10_000, seed=1)
    ack_5xx = client_5xx.dispatch_shadow_order(
        exchange="binance",
        pair="SOL/USDT",
        side="BUY",
        qty=Decimal("1"),
        price=Decimal("100"),
        now_ms=1_730_000_000_000,
    )
    assert ack_5xx.accepted is False
    assert ack_5xx.http_status == 503
    assert ack_5xx.ambiguous_fill is False
    assert client_5xx.reconcile_ambiguous_order(ack_5xx) is False

    # 2. HTTP 504 timeout with confirmed fill on reconciliation (prob=10000 bps)
    client_to_fill = SimulatedRestOrderClient(
        timeout_bps=10_000,
        timeout_fill_prob_bps=10_000,
        seed=2,
    )
    ack_to = client_to_fill.dispatch_shadow_order(
        exchange="bybit",
        pair="SOL/USDT",
        side="SELL",
        qty=Decimal("1"),
        price=Decimal("100.5"),
        now_ms=1_730_000_000_000,
    )
    assert ack_to.accepted is False
    assert ack_to.http_status == 504
    assert ack_to.ambiguous_fill is True
    assert client_to_fill.reconcile_ambiguous_order(ack_to) is True

    # PaperExecutor reconciles ambiguous 504 -> confirms both legs filled -> successful trade!
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        rest_client=client_to_fill,
        order_type="limit_ioc",
    )
    sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.15"),
        timestamp_ms=1_730_000_000_000,
    )
    res_filled = await executor.execute_arbitrage(sig, now_ms=1_730_000_000_000)
    assert res_filled.success is True
    assert res_filled.net_pnl_usdt > Decimal("0")

    # 3. HTTP 504 timeout with unconfirmed fill (prob=0) -> both legs rejected cleanly
    client_to_miss = SimulatedRestOrderClient(
        timeout_bps=10_000,
        timeout_fill_prob_bps=0,
        seed=3,
    )
    executor_miss = PaperExecutor(
        trade_size_usdt=Decimal("50"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        rest_client=client_to_miss,
        order_type="limit_ioc",
    )
    res_miss = await executor_miss.execute_arbitrage(sig, now_ms=1_730_000_000_000)
    assert res_miss.success is False
    assert "504" in (res_miss.error_message or "")


def test_inventory_aware_spread_skewing(monkeypatch: pytest.MonkeyPatch) -> None:
    now_ms = 1_730_000_000_000
    monkeypatch.setattr(time, "time", lambda: now_ms / 1000)

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.35"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
        inventory_skew_max_bps=Decimal("15"),
    )
    risk = RiskManager(
        min_spread_pct=Decimal("0.35"),
        max_trades_per_min=10,
        trade_size_usdt=Decimal("25.0"),
    )

    # Heavy SOL on Binance (90), light SOL on Bybit (10)
    balances = {
        "binance": {"SOL": Decimal("90"), "USDT": Decimal("1000")},
        "bybit": {"SOL": Decimal("10"), "USDT": Decimal("1000")},
    }
    # binance->bybit buys MORE SOL on Binance (imbalance = +0.8) -> threshold 0.35 + 0.12 = 0.47%
    assert (
        strategy.get_effective_min_spread_pct("SOL/USDT", "binance", "bybit", balances)
        == Decimal("0.47")
    )
    # bybit->binance buys SOL on Bybit & sells on Binance (imbalance = -0.8) -> threshold 0.35 - 0.12 = 0.23%
    assert (
        strategy.get_effective_min_spread_pct("SOL/USDT", "bybit", "binance", balances)
        == Decimal("0.23")
    )

    state = MarketState()
    # 0.28% net spread (0.48% gross) on binance->bybit (worsens imbalance) -> REJECTED!
    state.update_quote(
        Quote(
            exchange="binance",
            symbol="SOL/USDT",
            bid_price=Decimal("99.90"),
            bid_volume=Decimal("50"),
            ask_price=Decimal("100.00"),
            ask_volume=Decimal("50"),
            timestamp_ms=now_ms,
        )
    )
    state.update_quote(
        Quote(
            exchange="bybit",
            symbol="SOL/USDT",
            bid_price=Decimal("100.48"),
            bid_volume=Decimal("50"),
            ask_price=Decimal("100.55"),
            ask_volume=Decimal("50"),
            timestamp_ms=now_ms,
        )
    )
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms, exchange_balances=balances) is None

    # Same 0.28% net spread in the REBALANCING direction (bybit->binance) -> ACCEPTED!
    state.update_quote(
        Quote(
            exchange="bybit",
            symbol="SOL/USDT",
            bid_price=Decimal("99.90"),
            bid_volume=Decimal("50"),
            ask_price=Decimal("100.00"),
            ask_volume=Decimal("50"),
            timestamp_ms=now_ms,
        )
    )
    state.update_quote(
        Quote(
            exchange="binance",
            symbol="SOL/USDT",
            bid_price=Decimal("100.48"),
            bid_volume=Decimal("50"),
            ask_price=Decimal("100.55"),
            ask_volume=Decimal("50"),
            timestamp_ms=now_ms,
        )
    )
    rebal_sig = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms, exchange_balances=balances)
    assert rebal_sig is not None
    assert rebal_sig.buy_exchange == "bybit"
    assert rebal_sig.sell_exchange == "binance"
    eff_min = strategy.get_effective_min_spread_pct("SOL/USDT", "bybit", "binance", balances)
    assert bool(risk.check(rebal_sig, now_ms=now_ms, effective_min_spread_pct=eff_min)) is True
