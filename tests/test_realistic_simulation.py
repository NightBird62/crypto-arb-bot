"""Tests for realistic exchange simulation: latency models, book slippage, and delayed execution."""

import asyncio
from collections.abc import AsyncIterator
from decimal import Decimal
import json
from pathlib import Path
import time
from unittest.mock import AsyncMock

import pytest

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.execution_pipeline import ExecutionScheduler
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.latency import (
    ExchangeLatencyProfile,
    HybridLatencyModel,
    SyntheticLatencyModel,
)
from arb_bot.core.market_impact import (
    DepthAwareSlippageFillModel,
    RealOrderBookFillModel,
)
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExchangeTelemetry, OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.types import ExchangeId, ExecutionStatus
from arb_bot.core.portfolio import SettledRebalanceFee
from arb_bot.core.types import ExchangeId
from arb_bot.services.engine import load_config, run_engine
from arb_bot.services.ingestor import build_feeds


def _make_quote(
    exchange: str,
    symbol: str,
    bid: str,
    ask: str,
    *,
    bid_vol: str = "100",
    ask_vol: str = "100",
    ts_ms: int = 1_730_000_000_000,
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


def test_hybrid_latency_model_combines_live_telemetry_and_synthetic_fallback() -> None:
    profiles = {
        "binance": ExchangeLatencyProfile(
            base_network_rtt_ms=40,
            base_feed_delay_ms=15,
            order_processing_ms=25,
            fallback_jitter_ms=10,
        ),
    }
    model = HybridLatencyModel(profiles=profiles, telemetry_ttl_ms=5000, seed=42)
    now_ms = 1_730_000_000_000

    # No telemetry yet -> uses synthetic fallback profile
    initial_snap = model.get_snapshot("binance", now_ms=now_ms)
    assert initial_snap.has_measured_rtt is False
    assert initial_snap.has_measured_feed_delay is False
    assert initial_snap.network_rtt_ms == 40
    assert initial_snap.feed_delay_ms == 15
    assert initial_snap.order_processing_ms == 25

    # Record live RTT and feed delay measurements
    model.record_measurement("binance", network_rtt_ms=80, feed_delay_ms=12, timestamp_ms=now_ms)
    model.record_measurement("binance", network_rtt_ms=100, feed_delay_ms=18, timestamp_ms=now_ms + 100)

    live_snap = model.get_snapshot("binance", now_ms=now_ms + 500)
    assert live_snap.has_measured_rtt is True
    assert live_snap.has_measured_feed_delay is True
    assert live_snap.network_rtt_ms > 40
    assert live_snap.jitter_ms >= 20  # observed spread (100 - 80)

    sampled = model.sample_leg_latency_ms("binance", leg="order", now_ms=now_ms + 500)
    assert sampled >= (live_snap.network_rtt_ms // 2) + live_snap.order_processing_ms

    # Stale telemetry (> telemetry_ttl_ms) falls back to synthetic baseline
    stale_snap = model.get_snapshot("binance", now_ms=now_ms + 6000)
    assert stale_snap.has_measured_rtt is False
    assert stale_snap.network_rtt_ms == 40


def test_depth_aware_slippage_model_walks_book_and_preserves_decimal() -> None:
    model = DepthAwareSlippageFillModel(level_step_bps=Decimal("5"), partial_fill_only=False)

    # Top of book has only 20 RUNE ($20), but order wants 60 RUNE ($60) -> 3 slices
    thin_quote = _make_quote(
        "binance",
        "RUNE/USDT",
        bid="0.99",
        ask="1.00",
        bid_vol="20",
        ask_vol="20",
    )
    fill = model.simulate_fill("buy", thin_quote, Decimal("60"))
    assert fill.fully_filled is True
    assert fill.filled_volume == Decimal("60")
    # Slice 1: 20 @ 1.0000, Slice 2: 20 @ 1.0005, Slice 3: 20 @ 1.0010 -> VWAP = 1.0005
    assert fill.avg_price == Decimal("1.00050000")
    assert fill.slippage_bps == Decimal("5.00")
    assert isinstance(fill.avg_price, Decimal)
    assert not isinstance(fill.avg_price, float)

    # Partial fill mode stops at BBO volume
    partial_model = DepthAwareSlippageFillModel(partial_fill_only=True)
    partial_fill = partial_model.simulate_fill("buy", thin_quote, Decimal("60"))
    assert partial_fill.fully_filled is False
    assert partial_fill.filled_volume == Decimal("20.00000000")
    assert partial_fill.avg_price == Decimal("1.00")


def test_execution_scheduler_captures_independent_leg_arrival_drift() -> None:
    latency_model = SyntheticLatencyModel(
        profiles={
            "binance": ExchangeLatencyProfile(
                base_network_rtt_ms=40,
                order_processing_ms=20,
                fallback_jitter_ms=0,
            ),
            "bybit": ExchangeLatencyProfile(
                base_network_rtt_ms=100,
                order_processing_ms=30,
                fallback_jitter_ms=0,
            ),
        },
        seed=1,
    )
    # binance order arrives at t + 40ms; bybit order arrives at t + 80ms
    scheduler = ExecutionScheduler(latency_model=latency_model)
    state = MarketState()
    t0 = 1_730_000_000_000

    state.update_quote(_make_quote("binance", "RUNE/USDT", "0.579", "0.580", ts_ms=t0))
    state.update_quote(_make_quote("bybit", "RUNE/USDT", "0.585", "0.586", ts_ms=t0))

    signal = TradeSignal(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("0.580"),
        sell_price=Decimal("0.585"),
        spread_net_pct=Decimal("0.662"),
        estimated_profit_usdt=Decimal("0.331"),
        timestamp_ms=t0,
    )
    pending = scheduler.submit(signal, now_ms=t0)
    assert pending is not None
    assert pending.buy_arrival_ms == t0 + 40
    assert pending.sell_arrival_ms == t0 + 80
    assert scheduler.next_deadline_ms() == t0 + 40

    # At t0 + 45ms: Binance leg arrives (locks 0.580), Bybit is still in flight
    settled_early = scheduler.capture_and_pop_due(t0 + 45, state)
    assert settled_early == []
    assert pending.buy_arrival_quote is not None
    assert pending.buy_arrival_quote.ask_price == Decimal("0.580")
    assert pending.sell_arrival_quote is None

    # Bybit bid drops adversely from 0.585 to 0.582 before t0 + 80ms
    state.update_quote(_make_quote("bybit", "RUNE/USDT", "0.582", "0.583", ts_ms=t0 + 65))
    settled_final = scheduler.capture_and_pop_due(t0 + 85, state)
    assert len(settled_final) == 1
    settled = settled_final[0]
    assert settled.effective_signal.buy_price == Decimal("0.580")
    assert settled.effective_signal.sell_price == Decimal("0.582")


@pytest.mark.asyncio
async def test_paper_executor_realistic_book_impact_and_delayed_rebalance() -> None:
    fill_model = DepthAwareSlippageFillModel(level_step_bps=Decimal("10"))
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("500.0"), "RUNE": Decimal("500.0")},
            "bybit": {"USDT": Decimal("500.0"), "RUNE": Decimal("50.0")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        auto_rebalance=True,
        fill_model=fill_model,
        rebalance_delay_ms=5000,
        rebalance_fee_pct=Decimal("0.01"),
    )

    t0 = 1_730_000_100_000
    buy_quote = _make_quote("binance", "RUNE/USDT", "0.99", "1.00", ask_vol="25", ts_ms=t0)
    sell_quote = _make_quote("bybit", "RUNE/USDT", "1.01", "1.02", bid_vol="100", ts_ms=t0)
    signal = TradeSignal(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("1.00"),
        sell_price=Decimal("1.01"),
        spread_net_pct=Decimal("0.80"),
        estimated_profit_usdt=Decimal("0.40"),
        timestamp_ms=t0,
    )

    # Trade 1 succeeds: 50 RUNE bought against 25 RUNE BBO -> walks 2 levels (0 and +10bps) -> avg 1.0005
    res1 = await executor.execute_arbitrage(
        signal,
        buy_quote=buy_quote,
        sell_quote=sell_quote,
        now_ms=t0,
    )
    assert res1.success is True
    assert res1.executed_buy_price == Decimal("1.00050000")
    assert executor.get_balance("bybit", "RUNE") == Decimal("0")

    # Trade 2 needs 50 RUNE on bybit -> initiates delayed transfer (locked in transit, trade deferred)
    res2 = await executor.execute_arbitrage(
        signal,
        buy_quote=buy_quote,
        sell_quote=sell_quote,
        now_ms=t0 + 100,
    )
    assert res2.success is False
    assert res2.error_message is not None
    assert "Rebalance transfer initiated" in res2.error_message
    assert executor.pending_transfers_count == 1
    assert executor.get_balance("bybit", "RUNE") == Decimal("0")

    # Before 5000ms elapses, still in transit
    res3 = await executor.execute_arbitrage(
        signal,
        buy_quote=buy_quote,
        sell_quote=sell_quote,
        now_ms=t0 + 2000,
    )
    assert res3.success is False
    assert "already in transit" in (res3.error_message or "")

    # After 5000ms elapses, transfer settles (minus 1% fee) and trade succeeds!
    res4 = await executor.execute_arbitrage(
        signal,
        buy_quote=buy_quote,
        sell_quote=sell_quote,
        now_ms=t0 + 5200,
    )
    assert res4.success is True
    assert executor.pending_transfers_count == 0


@pytest.mark.asyncio
async def test_redis_bus_latency_roundtrip_and_bybit_pong_rtt() -> None:
    store: dict[str, str] = {}
    mock_client = AsyncMock()

    async def _hset(name: str, key: str, value: str) -> int:
        store[key] = value
        return 1

    async def _hgetall(name: str) -> dict[str, str]:
        return dict(store)

    mock_client.hset.side_effect = _hset
    mock_client.hgetall.side_effect = _hgetall

    bus = RedisBus(client=mock_client)
    await bus.publish_exchange_telemetry(
        ExchangeTelemetry(
            exchange=ExchangeId.BYBIT,
            network_rtt_ms=64,
            feed_delay_ms=18,
            updated_at_ms=12345,
        )
    )
    fetched = await bus.fetch_exchange_telemetries()
    assert fetched[ExchangeId.BYBIT].network_rtt_ms == 64
    assert fetched[ExchangeId.BYBIT].feed_delay_ms == 18

    # Verify BybitFeed records pong RTT when _last_ping_sent_mono_ms is set
    feed = BybitFeed(pairs=["SOL/USDT"])
    feed._last_ping_sent_mono_ms = (time.monotonic_ns() // 1_000_000) - 42
    assert feed.parse_message(json.dumps({"op": "pong", "ret_msg": "pong"})) is None
    metrics = feed.get_latency_metrics()
    assert metrics is not None
    assert metrics.exchange == ExchangeId.BYBIT
    assert metrics.network_rtt_ms is not None and metrics.network_rtt_ms >= 40


@pytest.mark.asyncio
async def test_run_engine_with_realistic_simulation_flushes_pending_orders(tmp_path: Path) -> None:
    now_ms = int(time.time() * 1000)
    quotes = [
        _make_quote("binance", "SOL/USDT", "99.90", "100.00", bid_vol="10", ask_vol="10", ts_ms=now_ms),
        _make_quote("bybit", "SOL/USDT", "100.35", "100.45", bid_vol="10", ask_vol="10", ts_ms=now_ms),
    ]

    class SimBus(MessageBus):
        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            for q in quotes:
                yield q
                await asyncio.sleep(0)

    config = load_config("config/config.yaml")
    db_file = tmp_path / "sim_engine.db"
    config["storage"] = {"db_path": str(db_file)}
    config["risk"]["min_spread_pct"] = "0.05"
    config["simulation"]["latency_mode"] = "hybrid"
    config["simulation"]["exchanges"]["binance"]["base_network_rtt_ms"] = 20
    config["simulation"]["exchanges"]["binance"]["order_processing_ms"] = 10
    config["simulation"]["exchanges"]["binance"]["fallback_jitter_ms"] = 0
    config["simulation"]["exchanges"]["bybit"]["base_network_rtt_ms"] = 20
    config["simulation"]["exchanges"]["bybit"]["order_processing_ms"] = 10
    config["simulation"]["exchanges"]["bybit"]["fallback_jitter_ms"] = 0

    bus = SimBus()
    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    await run_engine(
        config,
        redis_bus=bus,
        repository=repo,
        stop_event=asyncio.Event(),
    )

    saved = await repo.get_recent_trades(limit=10)
    await repo.close()
    assert len(saved) == 1
    assert saved[0].success is True


@pytest.mark.asyncio
async def test_l2_feeds_and_redis_orderbook_roundtrip() -> None:
    binance_l2 = BinanceFeed(pairs=["SOL/USDT", "RUNE/USDT"], stream_type="depth20")
    assert (
        binance_l2.build_ws_url()
        == "wss://stream.binance.com:9443/stream?streams=solusdt@depth20@100ms/runeusdt@depth20@100ms"
    )

    binance_payload = json.dumps(
        {
            "stream": "runeusdt@depth20@100ms",
            "data": {
                "lastUpdateId": 123,
                "bids": [["0.5790", "30.0"], ["0.5780", "50.0"]],
                "asks": [["0.5800", "25.0"], ["0.5810", "80.0"]],
            },
        }
    )
    b_quote = binance_l2.parse_message(binance_payload)
    b_book = binance_l2.get_latest_orderbook("RUNE/USDT")
    assert b_quote is not None and b_book is not None
    assert b_quote.symbol == "RUNE/USDT"
    assert b_quote.ask_price == Decimal("0.5800")
    assert b_book.asks == (
        (Decimal("0.5800"), Decimal("25.0")),
        (Decimal("0.5810"), Decimal("80.0")),
    )

    bybit_l2 = BybitFeed(pairs=["RUNE/USDT"], topic_type="orderbook.50")
    snap_msg = json.dumps(
        {
            "topic": "orderbook.50.RUNEUSDT",
            "type": "snapshot",
            "ts": 1730000001000,
            "data": {
                "s": "RUNEUSDT",
                "b": [["0.5840", "20.0"], ["0.5830", "100.0"]],
                "a": [["0.5850", "40.0"]],
            },
        }
    )
    assert bybit_l2.parse_message(snap_msg) is not None
    delta_msg = json.dumps(
        {
            "topic": "orderbook.50.RUNEUSDT",
            "type": "delta",
            "ts": 1730000001100,
            "data": {
                "s": "RUNEUSDT",
                "b": [["0.5840", "0"], ["0.5835", "35.0"]],
                "a": [],
            },
        }
    )
    y_quote = bybit_l2.parse_message(delta_msg)
    y_book = bybit_l2.get_latest_orderbook("RUNE/USDT")
    assert y_quote is not None and y_book is not None
    assert y_quote.bid_price == Decimal("0.5835")
    assert y_book.bids == (
        (Decimal("0.5835"), Decimal("35.0")),
        (Decimal("0.5830"), Decimal("100.0")),
    )

    # RedisBus L2 roundtrip via xrevrange
    mock_client = AsyncMock()
    bus = RedisBus(client=mock_client)
    serialized_quote = RedisBus.serialize_quote(b_quote)
    serialized_book = RedisBus.serialize_orderbook(b_book)
    mock_client.xrevrange.return_value = [
        ("1730000001000-0", {"quote": serialized_quote, "orderbook": serialized_book}),
    ]
    events, latest_id = await bus.fetch_latest_market_events(count=50)
    assert latest_id == "1730000001000-0"
    assert len(events) == 1
    assert events[0][0] == b_quote
    assert events[0][1] == b_book

    feeds = build_feeds(load_config("config/config.yaml"))
    assert feeds[0]._stream_type == "depth20"  # type: ignore[attr-defined]
    assert feeds[1]._topic_type == "orderbook.50"  # type: ignore[attr-defined]


def test_real_orderbook_fill_model_and_strict_bbo_fallback() -> None:
    model = RealOrderBookFillModel()
    book = OrderBookSnapshot(
        exchange="binance",
        symbol="RUNE/USDT",
        bids=[(Decimal("0.99"), Decimal("10")), (Decimal("0.98"), Decimal("100"))],
        asks=[(Decimal("1.00"), Decimal("20")), (Decimal("1.02"), Decimal("30"))],
        timestamp_ms=1730000000000,
    )
    # 50 units: 20 @ 1.00 + 30 @ 1.02 = 50.60 / 50 = 1.012
    buy_fill = model.simulate_fill_from_book("buy", book, Decimal("50"))
    assert buy_fill.fully_filled is True
    assert buy_fill.filled_volume == Decimal("50.00000000")
    assert buy_fill.avg_price == Decimal("1.01200000")
    assert buy_fill.slippage_bps == Decimal("120.00")

    # Requesting 100 units across 50 available -> partial fill
    partial = model.simulate_fill_from_book("buy", book, Decimal("100"))
    assert partial.fully_filled is False
    assert partial.filled_volume == Decimal("50.00000000")

    # Fallback without L2 book caps strictly at Quote BBO volume
    bbo_quote = _make_quote("binance", "RUNE/USDT", "0.99", "1.00", bid_vol="10", ask_vol="20")
    bbo_only = model.simulate_fill("buy", bbo_quote, Decimal("50"))
    assert bbo_only.fully_filled is False
    assert bbo_only.filled_volume == Decimal("20.00000000")


@pytest.mark.asyncio
async def test_paper_executor_one_leg_market_unwind_and_rebalance_fee_accounting(
    tmp_path: Path,
) -> None:
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_usdt_balance=Decimal("1000.0"),
        initial_crypto_balance=Decimal("0"),
        initial_crypto_value_usdt=Decimal("250.0"),
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        auto_rebalance=True,
        fill_model=RealOrderBookFillModel(),
        rebalance_delay_ms=1000,
        rebalance_fee_pct=Decimal("0.001"),
        unwind_one_leg=True,
    )

    t0 = 1_730_000_200_000
    buy_quote = _make_quote("binance", "RUNE/USDT", "0.99", "1.00", bid_vol="100", ask_vol="50", ts_ms=t0)
    sell_quote = _make_quote("bybit", "RUNE/USDT", "1.01", "1.02", bid_vol="20", ask_vol="20", ts_ms=t0)
    buy_book = OrderBookSnapshot(
        exchange="binance",
        symbol="RUNE/USDT",
        bids=[(Decimal("0.99"), Decimal("100"))],
        asks=[(Decimal("1.00"), Decimal("50"))],
        timestamp_ms=t0,
    )
    sell_book = OrderBookSnapshot(
        exchange="bybit",
        symbol="RUNE/USDT",
        bids=[(Decimal("1.01"), Decimal("20"))],
        asks=[(Decimal("1.02"), Decimal("20"))],
        timestamp_ms=t0,
    )
    signal = TradeSignal(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("1.00"),
        sell_price=Decimal("1.01"),
        spread_net_pct=Decimal("0.80"),
        estimated_profit_usdt=Decimal("0.40"),
        timestamp_ms=t0,
    )

    # Buy fills 50 on binance @ 1.00, sell only fills 20 on bybit @ 1.01 -> 30 unwound on binance @ 0.99
    res = await executor.execute_arbitrage(
        signal,
        buy_quote=buy_quote,
        sell_quote=sell_quote,
        buy_book=buy_book,
        sell_book=sell_book,
        now_ms=t0,
    )
    assert res.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert res.success is False
    assert res.is_executed is True
    # 20*(1.01-1.00) + 30*(0.99-1.00) - fees(0.05 + 0.0202 + 0.0297) = 0.20 - 0.30 - 0.0999 = -0.1999
    assert res.net_pnl_usdt == Decimal("-0.19990000")
    assert res.fees_total_usdt == Decimal("0.09990000")
    # Lazy initial_crypto_value_usdt=250 @ 1.00 seeded 250 RUNE on each exchange;
    # Binance bought 50 and unwound 30 -> 270; Bybit sold 20 -> 230 (total 500 conserved)
    assert executor.get_balance("binance", "RUNE") == Decimal("270.00000000")
    assert executor.get_balance("bybit", "RUNE") == Decimal("230.00000000")

    # Verify rebalance fee accounting in SqliteRepository profit summary
    repo = SqliteRepository(db_path=tmp_path / "rebal.db")
    await repo.initialize()
    await repo.save_trade(res)
    await repo.save_rebalance_fee(
        SettledRebalanceFee(
            timestamp_ms=t0 + 1000,
            asset="RUNE",
            from_exchange=ExchangeId.BINANCE,
            to_exchange=ExchangeId.BYBIT,
            fee_amount=Decimal("0.1"),
            fee_usdt=Decimal("0.10"),
        )
    )
    summary = await repo.get_profit_summary()
    assert summary.total_trades == 1
    assert summary.successful_trades == 0
    assert summary.one_leg_unwound_trades == 1
    assert summary.total_fees_usdt == Decimal("0.19990000")
    assert summary.total_net_pnl_usdt == Decimal("-0.29990000")
    assert summary.total_gross_pnl_usdt == summary.total_net_pnl_usdt + summary.total_fees_usdt

    deleted = await repo.reset_trades()
    assert deleted == 1
    post_reset = await repo.get_profit_summary()
    assert post_reset.total_fees_usdt == Decimal("0")
    assert post_reset.total_net_pnl_usdt == Decimal("0")
    await repo.close()


def test_execution_scheduler_computes_net_spread_and_captures_l2_books() -> None:
    latency_model = SyntheticLatencyModel(
        profiles={
            "binance": ExchangeLatencyProfile(base_network_rtt_ms=20, order_processing_ms=10, fallback_jitter_ms=0),
            "bybit": ExchangeLatencyProfile(base_network_rtt_ms=20, order_processing_ms=10, fallback_jitter_ms=0),
        },
        seed=1,
    )
    scheduler = ExecutionScheduler(
        latency_model=latency_model,
        default_taker_fee=Decimal("0.001"),
        trade_size_usdt=Decimal("50.0"),
    )
    state = MarketState()
    t0 = 1_730_000_000_000
    state.update_quote(_make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=t0))
    state.update_quote(_make_quote("bybit", "SOL/USDT", "100.50", "100.60", ts_ms=t0))
    b_book = OrderBookSnapshot(
        exchange="binance",
        symbol="SOL/USDT",
        bids=[(Decimal("99.90"), Decimal("10"))],
        asks=[(Decimal("100.00"), Decimal("10"))],
        timestamp_ms=t0,
    )
    y_book = OrderBookSnapshot(
        exchange="bybit",
        symbol="SOL/USDT",
        bids=[(Decimal("100.50"), Decimal("10"))],
        asks=[(Decimal("100.60"), Decimal("10"))],
        timestamp_ms=t0,
    )
    state.update_orderbook(b_book)
    state.update_orderbook(y_book)

    signal = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.15"),
        timestamp_ms=t0,
    )
    scheduler.submit(signal, now_ms=t0)
    # Price moves adversely on arrival -> gross 0.10% - 0.20% fees = -0.10% net
    state.update_quote(_make_quote("bybit", "SOL/USDT", "100.10", "100.20", ts_ms=t0 + 15))
    settled = scheduler.capture_and_pop_due(t0 + 25, state)
    assert len(settled) == 1
    assert settled[0].effective_signal.spread_net_pct == Decimal("-0.1000")
    assert settled[0].effective_signal.estimated_profit_usdt == Decimal("-0.050050")
    assert settled[0].buy_book == b_book
    assert settled[0].sell_book == y_book
