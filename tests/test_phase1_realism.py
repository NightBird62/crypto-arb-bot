"""Unit and integration tests for Phase 1 realism upgrades:
- Real-time REST RTT with empirical jitter
- Dynamic exchange clock-skew calibration (midpoint math + median filtering)
- Volatility-correlated matching-engine latency & hybrid tail-spike scaling
- Live-mode fail-closed warm-up gate & SIGHUP hot reload
"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from decimal import Decimal
import os
from pathlib import Path
import signal as sig_mod
import time
from typing import Any
from unittest.mock import AsyncMock

import pytest
import yaml

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.errors import LatencyWarmupError
from arb_bot.core.exchange_rules import CoinTransferRules, SymbolTradingRules
from arb_bot.core.execution_pipeline import ExecutionScheduler
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.latency import ExchangeLatencyProfile, HybridLatencyModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExchangeTelemetry, OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ExchangeId
from arb_bot.services.engine import load_config, run_engine
from arb_bot.services.ingestor import (
    RestTelemetryTracker,
    _publish_feed_telemetry_once,
)


def _make_quote(
    exchange: str,
    symbol: str,
    bid: str,
    ask: str,
    *,
    bid_vol: str = "100",
    ask_vol: str = "100",
    ts_ms: int,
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


def _make_book(
    exchange: str,
    symbol: str,
    bid: str,
    ask: str,
    *,
    vol: str = "100",
    ts_ms: int,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=exchange,
        symbol=symbol,
        bids=[(Decimal(bid), Decimal(vol))],
        asks=[(Decimal(ask), Decimal(vol))],
        timestamp_ms=ts_ms,
    )


@pytest.mark.asyncio
async def test_clock_offset_midpoint_math_and_median_filtering() -> None:
    # 1. Midpoint math: offset_ms = server_time_ms - (local_send_ms + rtt_ms // 2)
    # Server is +250ms ahead of local clock; RTT is 80ms -> midpoint is local_send + 40
    assert (
        PublicExchangeRestClient.compute_clock_offset_ms(
            local_send_ms=1_730_000_000_000,
            rtt_ms=80,
            server_time_ms=1_730_000_000_290,
        )
        == 250
    )
    # Server is -180ms behind local clock; RTT is 51ms (51 // 2 = 25)
    assert (
        PublicExchangeRestClient.compute_clock_offset_ms(
            local_send_ms=1_730_000_000_000,
            rtt_ms=51,
            server_time_ms=1_729_999_999_845,
        )
        == -180
    )

    # 2. Server time payload parsing for Binance and Bybit
    assert (
        PublicExchangeRestClient.parse_server_time_ms(
            "binance", {"serverTime": 1_730_000_000_123}
        )
        == 1_730_000_000_123
    )
    assert (
        PublicExchangeRestClient.parse_server_time_ms(
            "bybit",
            {
                "retCode": 0,
                "result": {
                    "timeSecond": "1730000000",
                    "timeNano": "1730000000456789000",
                },
                "time": 1_730_000_000_400,
            },
        )
        == 1_730_000_000_456
    )

    # 3. Rolling windows + median filtering rejects outlier clock offset spikes (zero floats)
    tracker = RestTelemetryTracker(rtt_window_size=5, clock_offset_window_size=5)
    samples = [
        (40, 100),
        (45, 102),
        (42, 9500),  # extreme outlier
        (44, 104),
        (46, 98),
        (50, 101),  # evicts oldest (40, 100)
    ]
    ts = 1_730_000_000_000
    for idx, (rtt, off) in enumerate(samples):
        tracker.record_probe("binance", rtt_ms=rtt, clock_offset_ms=off, timestamp_ms=ts + idx * 1000)

    telemetry = tracker.get_telemetry("binance")
    assert telemetry is not None
    assert telemetry.rest_rtt_ms == 50
    assert telemetry.rest_rtt_samples == (45, 42, 44, 46, 50)
    # Window offsets are [102, 9500, 104, 98, 101] -> sorted [98, 101, 102, 104, 9500] -> median 102
    assert telemetry.clock_offset_ms == 102
    assert all(isinstance(v, int) for v in telemetry.rest_rtt_samples)

    # 4. Publishing WS telemetry merges REST fields without mixing WS network_rtt_ms and REST rest_rtt_ms
    store: dict[str, str] = {}
    mock_redis = AsyncMock()

    async def _hset(name: str, key: str, value: str) -> int:
        store[key] = value
        return 1

    async def _hgetall(name: str) -> dict[str, str]:
        return dict(store)

    mock_redis.hset.side_effect = _hset
    mock_redis.hgetall.side_effect = _hgetall
    bus = RedisBus(client=mock_redis)

    class DummyFeed:
        def get_latency_metrics(self) -> ExchangeTelemetry:
            return ExchangeTelemetry(
                exchange=ExchangeId.BINANCE,
                network_rtt_ms=22,
                feed_delay_ms=8,
                healthy=True,
                updated_at_ms=ts + 5000,
            )

    await _publish_feed_telemetry_once(
        DummyFeed(),  # type: ignore[arg-type]
        bus,
        shared_rest_telemetry=tracker,
    )
    fetched = await bus.fetch_exchange_telemetries()
    assert fetched[ExchangeId.BINANCE].network_rtt_ms == 22
    assert fetched[ExchangeId.BINANCE].rest_rtt_ms == 50
    assert fetched[ExchangeId.BINANCE].rest_rtt_samples == (45, 42, 44, 46, 50)
    assert fetched[ExchangeId.BINANCE].clock_offset_ms == 102


def test_market_state_clock_skew_normalization_and_l2_update_rate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_ms = 1_730_000_000_000
    monkeypatch.setattr(time, "time", lambda: now_ms / 1000)

    state = MarketState(update_rate_window_ms=5_000)
    # Binance clock is +800ms ahead, Bybit clock is -600ms behind -> 1400ms raw skew
    state.set_clock_offset("binance", 800)
    state.set_clock_offset("bybit", -600)

    # Both quotes actually occurred at local now_ms - 100ms
    binance_q = _make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms - 100 + 800)
    bybit_q = _make_quote("bybit", "SOL/USDT", "100.50", "100.60", ts_ms=now_ms - 100 - 600)

    # Without normalization, Bybit looks 700ms old and raw skew is 1400ms (> 500ms)
    assert abs(binance_q.timestamp_ms - bybit_q.timestamp_ms) == 1400
    # With normalization, both are 100ms old and skew is 0ms!
    assert state.is_quote_fresh(binance_q, max_age_ms=200, now_ms=now_ms) is True
    assert state.is_quote_fresh(bybit_q, max_age_ms=200, now_ms=now_ms) is True
    assert state.quote_skew_ms(binance_q, bybit_q) == 0

    state.update_quote(binance_q)
    state.update_quote(bybit_q)
    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=500,
        max_quote_skew_ms=250,
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
    )
    signal = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert signal is not None
    assert signal.buy_exchange == "binance"
    assert signal.sell_exchange == "bybit"

    # If Bybit quote is genuinely 400ms older than Binance after normalization (> 250ms skew), reject
    skewed_bybit = _make_quote("bybit", "SOL/USDT", "100.50", "100.60", ts_ms=now_ms - 500 - 600)
    assert state.quote_skew_ms(binance_q, skewed_bybit) == 400
    state.update_quote(skewed_bybit)
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # If Bybit quote is genuinely stale (age 2500ms after normalization), reject
    stale_bybit = _make_quote("bybit", "SOL/USDT", "100.50", "100.60", ts_ms=now_ms - 2500 - 600)
    assert state.is_quote_fresh(stale_bybit, max_age_ms=2000, now_ms=now_ms) is False

    # Rolling L2 update-rate counter (updates/sec) in exact Decimal
    for i in range(10):
        state.update_orderbook(
            _make_book("binance", "SOL/USDT", "99.90", "100.00", ts_ms=now_ms + i * 100),
            received_at_ms=now_ms + i * 100,
        )
    rate = state.get_l2_update_rate("SOL/USDT", now_ms=now_ms + 900)
    assert isinstance(rate, Decimal)
    assert rate == Decimal("2")  # 10 updates / 5 seconds = 2 updates/sec

    # After rolling window expires, rate drops back to 0
    assert state.get_l2_update_rate("SOL/USDT", now_ms=now_ms + 10_000) == Decimal("0")


def test_live_mode_fail_closed_warmup_and_empirical_jitter() -> None:
    now_ms = 1_730_000_000_000
    profiles = {
        "binance": ExchangeLatencyProfile(
            base_network_rtt_ms=280,
            base_feed_delay_ms=60,
            order_processing_ms=45,
            base_order_processing_ms=Decimal("15"),
            fallback_jitter_ms=40,
        ),
    }
    model = HybridLatencyModel(
        profiles=profiles,
        telemetry_ttl_ms=20_000,
        seed=123,
        latency_mode="live",
        min_live_rtt_samples=5,
        rtt_window_size=25,
    )

    # 0..4 samples -> fail-closed
    for count in range(4):
        readiness = model.is_exchange_ready("binance", now_ms=now_ms)
        assert readiness.ready is False
        assert "warm-up incomplete" in (readiness.reason or "")
        with pytest.raises(LatencyWarmupError, match="warm-up incomplete"):
            model.sample_leg_latency_ms("binance", leg="order", now_ms=now_ms)
        model.record_measurement(
            "binance",
            rest_rtt_ms=100,
            rest_timestamp_ms=now_ms,
            timestamp_ms=now_ms,
            healthy=True,
        )

    # 4th sample still not enough (< 5)
    assert model.is_exchange_ready("binance", now_ms=now_ms).ready is False

    # 5th sample completes warm-up; inject known window [100, 100, 100, 100, 160]
    # Median = 100, deviations = [0, 0, 0, 0, +60], latest rest_rtt_ms = 100 -> base RTT/2 = 50, base_proc = 15
    model.record_measurement(
        "binance",
        rest_rtt_ms=100,
        rest_rtt_samples=[100, 100, 100, 100, 160],
        rest_timestamp_ms=now_ms,
        timestamp_ms=now_ms,
        healthy=True,
    )
    readiness_5 = model.is_exchange_ready("binance", now_ms=now_ms + 1000)
    assert readiness_5.ready is True
    assert readiness_5.reason is None

    # Sample 200 times: empirical jitter MUST only produce {65, 125} (50 + 0 + 15, 50 + 60 + 15)
    observed = {
        model.sample_leg_latency_ms("binance", leg="order", now_ms=now_ms + 1000)
        for _ in range(200)
    }
    assert observed == {65, 125}

    # Stale telemetry (> telemetry_ttl_ms) fails closed again
    stale_readiness = model.is_exchange_ready("binance", now_ms=now_ms + 25_000)
    assert stale_readiness.ready is False
    assert "warm-up incomplete" in (stale_readiness.reason or "")


def test_dynamic_load_scaling_and_hybrid_tail_spike_scaling() -> None:
    now_ms = 1_730_000_000_000
    profiles = {
        "binance": ExchangeLatencyProfile(
            base_network_rtt_ms=100,
            order_processing_ms=45,
            base_order_processing_ms=Decimal("15"),
            fallback_jitter_ms=0,
        ),
        "bybit": ExchangeLatencyProfile(
            base_network_rtt_ms=100,
            order_processing_ms=60,
            base_order_processing_ms=Decimal("20"),
            fallback_jitter_ms=0,
        ),
    }

    # 1. Live mode dynamic processing latency scaling
    live_model = HybridLatencyModel(
        profiles=profiles,
        telemetry_ttl_ms=20_000,
        seed=7,
        latency_mode="live",
        min_live_rtt_samples=5,
        load_processing_scale_ms=Decimal("2.0"),
    )
    for ex in ("binance", "bybit"):
        live_model.record_measurement(
            ex,
            rest_rtt_ms=100,
            rest_rtt_samples=[100, 100, 100, 100, 100],
            rest_timestamp_ms=now_ms,
            timestamp_ms=now_ms,
            healthy=True,
        )

    # Quiet market (0 updates/sec): Binance = 50 + 15 = 65ms, Bybit = 50 + 20 = 70ms
    assert (
        live_model.sample_leg_latency_ms(
            "binance", leg="order", now_ms=now_ms, update_rate=Decimal("0")
        )
        == 65
    )
    assert (
        live_model.sample_leg_latency_ms(
            "bybit", leg="order", now_ms=now_ms, update_rate=Decimal("0")
        )
        == 70
    )

    # Volatile market (10 updates/sec): +20ms processing overhead
    assert (
        live_model.sample_leg_latency_ms(
            "binance", leg="order", now_ms=now_ms, update_rate=Decimal("10")
        )
        == 85
    )
    assert (
        live_model.sample_leg_latency_ms(
            "bybit", leg="order", now_ms=now_ms, update_rate=Decimal("10")
        )
        == 90
    )

    # ExecutionScheduler automatically reads MarketState L2 update rate
    state = MarketState(update_rate_window_ms=5_000)
    scheduler = ExecutionScheduler(latency_model=live_model, market_state=state)
    sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.075"),
        timestamp_ms=now_ms,
    )
    # 25 updates in 5s = 5 updates/sec -> +10ms processing latency
    for i in range(25):
        state.update_orderbook(
            _make_book("binance", "SOL/USDT", "99.9", "100.0", ts_ms=now_ms + i * 10),
            received_at_ms=now_ms + i * 10,
        )
    pending = scheduler.submit(sig, now_ms=now_ms + 300)
    assert pending is not None
    assert pending.buy_latency_ms == 75  # 50 + (15 + 2.0 * 5)
    assert pending.sell_latency_ms == 80  # 50 + (20 + 2.0 * 5)

    # 2. Hybrid mode: tail-spike frequency increases under high L2 update rates
    hybrid_profiles = {
        "binance": ExchangeLatencyProfile(
            base_network_rtt_ms=100,
            order_processing_ms=15,
            base_order_processing_ms=Decimal("15"),
            fallback_jitter_ms=40,
        ),
    }
    quiet_hybrid = HybridLatencyModel(
        profiles=hybrid_profiles,
        seed=42,
        latency_mode="hybrid",
        load_processing_scale_ms=Decimal("0"),
    )
    busy_hybrid = HybridLatencyModel(
        profiles=hybrid_profiles,
        seed=42,
        latency_mode="hybrid",
        load_processing_scale_ms=Decimal("0"),
    )
    # Base = 50 + 15 = 65; without spike jitter <= 40 -> latency <= 105; spikes can exceed 105
    quiet_spikes = sum(
        1
        for _ in range(500)
        if quiet_hybrid.sample_leg_latency_ms(
            "binance", leg="order", now_ms=now_ms, update_rate=Decimal("0")
        )
        > 105
    )
    busy_spikes = sum(
        1
        for _ in range(500)
        if busy_hybrid.sample_leg_latency_ms(
            "binance", leg="order", now_ms=now_ms, update_rate=Decimal("40")
        )
        > 105
    )
    assert busy_spikes > quiet_spikes * 3


@pytest.mark.asyncio
async def test_engine_live_mode_sync_gate_and_sighup_reload(tmp_path: Path) -> None:
    cfg = load_config("config/config.yaml")
    db_file = tmp_path / "phase1_live.db"
    cfg_file = tmp_path / "config.yaml"
    cfg["storage"] = {"db_path": str(db_file)}
    cfg["pairs"] = ["SOL/USDT"]
    cfg["risk"]["min_spread_pct"] = "0.05"
    cfg["risk"]["enforce_wallet_transfer_checks"] = False
    cfg["simulation"]["latency_mode"] = "live"
    cfg["simulation"]["min_live_rtt_samples"] = 5
    cfg["simulation"]["rtt_window_size"] = 10
    cfg["simulation"]["clock_offset_window_size"] = 5
    cfg["simulation"]["load_processing_scale_ms"] = "2.0"
    cfg["simulation"]["telemetry_sync_interval_ms"] = 10
    cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")

    now_ms = int(time.time() * 1000)

    class LiveTelemetryReloadBus(MessageBus):
        supports_live_telemetry = True
        supports_live_wallet_metadata = True

        def __init__(self) -> None:
            self.latencies: dict[ExchangeId, ExchangeTelemetry] = {
                ExchangeId.BINANCE: ExchangeTelemetry(
                    exchange=ExchangeId.BINANCE,
                    network_rtt_ms=20,
                    rest_rtt_ms=20,
                    rest_rtt_samples=(20, 22),  # only 2 samples (< 5 required!)
                    clock_offset_ms=900,
                    healthy=True,
                    updated_at_ms=now_ms,
                    rest_updated_at_ms=now_ms,
                ),
                ExchangeId.BYBIT: ExchangeTelemetry(
                    exchange=ExchangeId.BYBIT,
                    network_rtt_ms=20,
                    rest_rtt_ms=20,
                    rest_rtt_samples=(20, 24),  # only 2 samples (< 5 required!)
                    clock_offset_ms=-700,
                    healthy=True,
                    updated_at_ms=now_ms,
                    rest_updated_at_ms=now_ms,
                ),
            }

        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
            ts = int(time.time() * 1000)
            return {
                ex: replace(telem, updated_at_ms=ts, rest_updated_at_ms=ts)
                for ex, telem in self.latencies.items()
            }

        async def fetch_exchange_rules(self) -> list[SymbolTradingRules]:
            return [
                SymbolTradingRules(exchange="binance", symbol="SOL/USDT"),
                SymbolTradingRules(exchange="bybit", symbol="SOL/USDT"),
            ]

        async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
            return [
                CoinTransferRules(exchange="binance", asset="SOL", deposit_enabled=True, withdraw_enabled=True),
                CoinTransferRules(exchange="bybit", asset="SOL", deposit_enabled=True, withdraw_enabled=True),
                CoinTransferRules(exchange="binance", asset="USDT", deposit_enabled=True, withdraw_enabled=True),
                CoinTransferRules(exchange="bybit", asset="USDT", deposit_enabled=True, withdraw_enabled=True),
            ]

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            ts = int(time.time() * 1000)
            # Wave 1: blocked by live warm-up gate (only 2/5 REST RTT samples)
            yield _make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=ts + 900)
            yield _make_quote("bybit", "SOL/USDT", "100.50", "100.60", ts_ms=ts - 700)
            await asyncio.sleep(0.05)

            # Hot-reload via SIGHUP lowering min_live_rtt_samples to 2 and updating base_order_processing_ms
            cfg["simulation"]["min_live_rtt_samples"] = 2
            cfg["simulation"]["rtt_window_size"] = 12
            cfg["simulation"]["clock_offset_window_size"] = 7
            cfg["simulation"]["load_processing_scale_ms"] = "1.5"
            cfg["simulation"]["exchanges"]["binance"]["base_order_processing_ms"] = "10"
            cfg["simulation"]["exchanges"]["bybit"]["base_order_processing_ms"] = "12"
            cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")
            os.kill(os.getpid(), sig_mod.SIGHUP)
            await asyncio.sleep(0.06)

            # Wave 2: quotes have 1600ms raw skew (+900 vs -700), normalized to 0ms skew by synced clock offsets,
            # and now pass live warm-up gate (2/2 samples) after SIGHUP reload!
            ts2 = int(time.time() * 1000)
            yield _make_quote("binance", "SOL/USDT", "99.90", "100.00", ts_ms=ts2 + 900)
            yield _make_quote("bybit", "SOL/USDT", "100.50", "100.60", ts_ms=ts2 - 700)
            await asyncio.sleep(0.08)

    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    await run_engine(
        cfg,
        config_path=cfg_file,
        redis_bus=LiveTelemetryReloadBus(),
        repository=repo,
        stop_event=None,
    )

    saved = await repo.get_recent_trades(limit=10)
    await repo.close()
    assert len(saved) == 1
    assert saved[0].success is True
    assert saved[0].buy_exchange == "binance"
    assert saved[0].sell_exchange == "bybit"
