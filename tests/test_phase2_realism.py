"""Unit and integration tests for Phase 2 realism upgrades:
- L2 queue-competition / adverse-selection haircut (`top_of_book_liquidity_ratio`)
- Non-blocking delayed one-leg market unwinds (`delayed_one_leg_unwind`)
- Pair lock during in-flight unwind & SIGHUP hot reload
"""

import asyncio
import os
import signal as sig_mod
import time
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.execution_pipeline import ExecutionScheduler
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.latency import ExchangeLatencyProfile, HybridLatencyModel
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.portfolio import DeferredUnwindContext
from arb_bot.core.types import ExecutionStatus
from arb_bot.services.engine import load_config, run_engine


def _quote(
    exchange: str,
    symbol: str,
    bid: str,
    ask: str,
    *,
    vol: str = "100",
    ts_ms: int,
) -> Quote:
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
    *,
    ts_ms: int,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=exchange,
        symbol=symbol,
        bids=[(Decimal(p), Decimal(v)) for p, v in bids],
        asks=[(Decimal(p), Decimal(v)) for p, v in asks],
        timestamp_ms=ts_ms,
    )


def test_top_of_book_liquidity_ratio_forces_deeper_l2_fill_and_increases_slippage() -> None:
    book = _book(
        "binance",
        "SOL/USDT",
        bids=[("99.90", "40"), ("99.50", "100")],
        asks=[("100.00", "40"), ("100.50", "100")],
        ts_ms=1_730_000_000_000,
    )

    # Full top-of-book (ratio=1.0): 40 units fills entirely at level 0 (100.00, 0 bps slippage)
    full_model = RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0"))
    full_buy = full_model.simulate_fill_from_book("buy", book, Decimal("40"))
    assert full_buy.fully_filled is True
    assert full_buy.avg_price == Decimal("100.00")
    assert full_buy.slippage_bps == Decimal("0.00")

    # Queue-competition haircut (ratio=0.50): level 0 cut from 40 -> 20, forcing 20 units into 100.50
    haircut_model = RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("0.50"))
    hc_buy = haircut_model.simulate_fill_from_book("buy", book, Decimal("40"))
    assert hc_buy.fully_filled is True
    assert hc_buy.filled_volume == Decimal("40")
    assert hc_buy.avg_price == Decimal("100.25")  # (20*100.00 + 20*100.50) / 40
    assert hc_buy.slippage_bps == Decimal("25.00")
    assert isinstance(hc_buy.avg_price, Decimal)
    assert not isinstance(hc_buy.avg_price, float)

    # Sell side also walks deeper into level 1 (99.50)
    hc_sell = haircut_model.simulate_fill_from_book("sell", book, Decimal("40"))
    assert hc_sell.fully_filled is True
    assert hc_sell.avg_price == Decimal("99.70")  # (20*99.90 + 20*99.50) / 40
    assert hc_sell.slippage_bps > Decimal("0")

    # LIMIT IOC cap at 100.10 excludes level 1 (100.50), filling only haircut level 0 (20 units)
    ioc_buy = haircut_model.simulate_fill_from_book(
        "buy", book, Decimal("40"), limit_price=Decimal("100.10")
    )
    assert ioc_buy.fully_filled is False
    assert ioc_buy.filled_volume == Decimal("20")
    assert ioc_buy.avg_price == Decimal("100.00")

    # Validation rejects invalid ratios and floats
    with pytest.raises(ValueError):
        RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("0"))
    with pytest.raises(ValueError):
        RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.1"))
    with pytest.raises(ValueError):
        RealOrderBookFillModel(top_of_book_liquidity_ratio=0.5)  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_delayed_one_leg_unwind_executes_against_later_l2_book_and_locks_pair() -> None:
    t0 = 1_730_000_000_000
    latency_model = HybridLatencyModel(
        profiles={
            "binance": ExchangeLatencyProfile(
                base_network_rtt_ms=100,  # half RTT = 50ms
                order_processing_ms=20,
                base_order_processing_ms=Decimal("20"),
                fallback_jitter_ms=0,
            ),
            "bybit": ExchangeLatencyProfile(
                base_network_rtt_ms=120,  # half RTT = 60ms
                order_processing_ms=20,
                base_order_processing_ms=Decimal("20"),
                fallback_jitter_ms=0,
            ),
        },
        latency_mode="static",
        seed=1,
    )
    state = MarketState()
    scheduler = ExecutionScheduler(latency_model=latency_model, market_state=state)
    executor = PaperExecutor(
        trade_size_usdt=Decimal("100.0"),
        initial_balances={
            "binance": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
            "bybit": {"USDT": Decimal("1000"), "SOL": Decimal("10")},
        },
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        fill_model=RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("1.0")),
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        unwind_one_leg=True,
        fee_currency_mode="quote_always",
    )

    # Initial arrival books: Binance ask 100.00 fills, Bybit bid dropped to 100.20 (misses IOC 100.50)
    bin_arrival_q = _quote("binance", "SOL/USDT", "99.90", "100.00", vol="10", ts_ms=t0 + 70)
    bin_arrival_b = _book("binance", "SOL/USDT", [("99.90", "10")], [("100.00", "10")], ts_ms=t0 + 70)
    byb_arrival_q = _quote("bybit", "SOL/USDT", "100.20", "100.30", vol="10", ts_ms=t0 + 80)
    byb_arrival_b = _book("bybit", "SOL/USDT", [("100.20", "10")], [("100.30", "10")], ts_ms=t0 + 80)
    state.update_quote(bin_arrival_q)
    state.update_orderbook(bin_arrival_b, received_at_ms=t0 + 70)
    state.update_quote(byb_arrival_q)
    state.update_orderbook(byb_arrival_b, received_at_ms=t0 + 80)

    signal = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.30"),
        timestamp_ms=t0,
    )
    pending = scheduler.submit(signal, now_ms=t0)
    assert pending is not None
    # binance arrives at t0 + 70, bybit arrives at t0 + 80
    assert pending.buy_arrival_ms == t0 + 70
    assert pending.sell_arrival_ms == t0 + 80

    settled_list = scheduler.capture_and_pop_due(t0 + 80, state)
    assert len(settled_list) == 1
    settled = settled_list[0]

    # Execute primary legs with deferred unwind
    outcome = await executor.execute_primary_legs(
        settled.effective_signal,
        buy_quote=settled.buy_quote,
        sell_quote=settled.sell_quote,
        buy_book=settled.buy_book,
        sell_book=settled.sell_book,
        submitted_buy_price=settled.original_signal.buy_price,
        submitted_sell_price=settled.original_signal.sell_price,
        now_ms=settled.settled_at_ms,
        defer_one_leg_unwind=True,
    )
    assert isinstance(outcome, DeferredUnwindContext)
    deferred_ctx = outcome
    assert deferred_ctx.unwind_exchange == "binance"
    assert deferred_ctx.unwind_side == "sell"
    assert deferred_ctx.buy_vol == Decimal("1")
    assert deferred_ctx.sell_vol == Decimal("0")

    pending_unwind = scheduler.schedule_unwind(
        order_id=settled.order_id,
        pair="SOL/USDT",
        exchange=deferred_ctx.unwind_exchange,
        side=deferred_ctx.unwind_side,
        volume=deferred_ctx.unwind_target_vol,
        original_signal=settled.original_signal,
        buy_arrival_ms=settled.buy_arrival_ms,
        sell_arrival_ms=settled.sell_arrival_ms,
        buy_latency_ms=settled.buy_latency_ms,
        sell_latency_ms=settled.sell_latency_ms,
        context=deferred_ctx,
        now_ms=t0 + 80,
        market_state=state,
    )
    # max(70, 80) + response_half_rtt(50) + new_leg_latency(70) = 200ms after t0
    assert pending_unwind.response_half_rtt_ms == 50
    assert pending_unwind.unwind_leg_latency_ms == 70
    assert pending_unwind.unwind_arrival_ms == t0 + 200

    # Pair MUST remain locked against overlapping orders while unwind is in flight
    assert scheduler.has_pending_for_pair("SOL/USDT") is True
    assert scheduler.pending_unwind_count == 1
    assert scheduler.next_deadline_ms() == t0 + 200

    # Before unwind arrival (t0 + 150ms), unwind is NOT due yet and Binance bid drops to 98.00!
    assert scheduler.capture_and_pop_due_unwinds(t0 + 150, state) == []
    adverse_q = _quote("binance", "SOL/USDT", "98.00", "98.10", vol="5", ts_ms=t0 + 150)
    adverse_b = _book("binance", "SOL/USDT", [("98.00", "5")], [("98.10", "5")], ts_ms=t0 + 150)
    state.update_quote(adverse_q)
    state.update_orderbook(adverse_b, received_at_ms=t0 + 150)

    # At t0 + 200ms, unwind ticks against the LATER 98.00 book!
    settled_unwinds = scheduler.capture_and_pop_due_unwinds(t0 + 200, state)
    assert len(settled_unwinds) == 1
    assert scheduler.has_pending_for_pair("SOL/USDT") is False

    final_res, unwind_vol = executor.complete_deferred_unwind(
        settled_unwinds[0].context,
        unwind_quote=settled_unwinds[0].unwind_quote,
        unwind_book=settled_unwinds[0].unwind_book,
        now_ms=t0 + 200,
    )
    assert unwind_vol == Decimal("1")
    state.consume_liquidity("binance", "SOL/USDT", "sell", unwind_vol)
    # Binance bid volume depleted from 5 -> 4
    after_book = state.get_orderbook("SOL/USDT", "binance")
    assert after_book is not None and after_book.bids[0] == (Decimal("98.00"), Decimal("4"))

    # Bought 1 SOL @ 100.00 (fee 0.10), unwound 1 SOL @ 98.00 (fee 0.098) -> net PnL = -2.198 USDT!
    assert final_res.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert final_res.success is False
    assert final_res.is_executed is True
    assert final_res.net_pnl_usdt == Decimal("-2.19800000")
    assert final_res.fees_total_usdt == Decimal("0.19800000")


@pytest.mark.asyncio
async def test_engine_delayed_one_leg_unwind_and_sighup_reload(tmp_path: Path) -> None:
    cfg = load_config("config/config.yaml")
    db_file = tmp_path / "phase2_unwind.db"
    cfg_file = tmp_path / "config.yaml"
    cfg["storage"] = {"db_path": str(db_file)}
    cfg["pairs"] = ["SOL/USDT"]
    cfg["risk"]["min_spread_pct"] = "0.05"
    cfg["risk"]["default_trade_size_usdt"] = "100.0"
    cfg["risk"]["enforce_wallet_transfer_checks"] = False
    cfg["simulation"]["latency_mode"] = "static"
    cfg["simulation"]["delayed_one_leg_unwind"] = True
    cfg["simulation"]["rest_transient_5xx_bps"] = 0
    cfg["simulation"]["rest_timeout_bps"] = 0
    cfg["simulation"]["top_of_book_liquidity_ratio"] = "0.50"
    cfg["simulation"]["order_type"] = "limit_ioc"
    cfg["simulation"]["ioc_slippage_bps"] = "0"
    cfg["simulation"]["fee_currency_mode"] = "quote_always"
    cfg["simulation"]["exchanges"]["binance"]["base_network_rtt_ms"] = 40
    cfg["simulation"]["exchanges"]["binance"]["order_processing_ms"] = 10
    cfg["simulation"]["exchanges"]["binance"]["fallback_jitter_ms"] = 0
    cfg["simulation"]["exchanges"]["bybit"]["base_network_rtt_ms"] = 40
    cfg["simulation"]["exchanges"]["bybit"]["order_processing_ms"] = 10
    cfg["simulation"]["exchanges"]["bybit"]["fallback_jitter_ms"] = 0
    cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")

    class DelayedUnwindBus(MessageBus):
        async def publish_quote(self, quote: Quote) -> None:
            return None

        async def subscribe_quotes(self) -> AsyncIterator[Quote]:
            return
            yield  # pragma: no cover

        async def subscribe_market_events(
            self, start_id: str = "$"
        ) -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
            ts = int(time.time() * 1000)
            # 1. Trigger signal: buy binance @ 100.00, sell bybit @ 100.50 (primary arrival in 30ms)
            yield (
                _quote("binance", "SOL/USDT", "99.90", "100.00", vol="20", ts_ms=ts),
                _book("binance", "SOL/USDT", [("99.90", "20")], [("100.00", "20")], ts_ms=ts),
            )
            yield (
                _quote("bybit", "SOL/USDT", "100.50", "100.60", vol="20", ts_ms=ts),
                _book("bybit", "SOL/USDT", [("100.50", "20")], [("100.60", "20")], ts_ms=ts),
            )

            # 2. Before primary arrival (10ms): Bybit bid drops to 100.20 -> IOC limit 100.50 misses!
            await asyncio.sleep(0.01)
            ts2 = int(time.time() * 1000)
            yield (
                _quote("bybit", "SOL/USDT", "100.20", "100.30", vol="20", ts_ms=ts2),
                _book("bybit", "SOL/USDT", [("100.20", "20")], [("100.30", "20")], ts_ms=ts2),
            )

            # 3. After primary settles (~35ms) and during unwind flight (next 50ms):
            #    Binance bid crashes to 98.50 AND an overlapping spread quote arrives (must be locked out!)
            await asyncio.sleep(0.035)
            ts3 = int(time.time() * 1000)
            yield (
                _quote("binance", "SOL/USDT", "98.50", "98.60", vol="20", ts_ms=ts3),
                _book("binance", "SOL/USDT", [("98.50", "20")], [("98.60", "20")], ts_ms=ts3),
            )
            yield (
                _quote("bybit", "SOL/USDT", "100.50", "100.60", vol="20", ts_ms=ts3),
                _book("bybit", "SOL/USDT", [("100.50", "20")], [("100.60", "20")], ts_ms=ts3),
            )

            # 4. Wait for delayed unwind to settle against the 98.50 book
            await asyncio.sleep(0.09)

            # 5. Exercise SIGHUP hot reload of Phase 2 config fields
            cfg["simulation"]["top_of_book_liquidity_ratio"] = "0.75"
            cfg["simulation"]["delayed_one_leg_unwind"] = False
            cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")
            os.kill(os.getpid(), sig_mod.SIGHUP)
            await asyncio.sleep(0.03)

    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    await run_engine(
        cfg,
        config_path=cfg_file,
        redis_bus=DelayedUnwindBus(),
        repository=repo,
        stop_event=None,
    )

    saved = await repo.get_recent_trades(limit=10)
    await repo.close()

    # Only 1 combined trade persisted (overlapping order blocked while unwind was in flight)
    assert len(saved) == 1
    assert saved[0].status is ExecutionStatus.ONE_LEG_UNWOUND
    assert saved[0].success is False
    assert saved[0].is_executed is True
    # Adverse unwind at 98.50 produces loss worse than -1.50 USDT (vs synchronous 99.90 which would be ~ -0.30)
    assert saved[0].net_pnl_usdt < Decimal("-1.50")
