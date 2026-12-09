"""Unit and integration tests for RestLatencyProber, Ingestor/TelemetrySync, and LIVE LatencyModel."""

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import aiohttp
import pytest
import yaml

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.rest_prober import (
    BINANCE_PING_URL,
    BYBIT_TIME_URL,
    DEFAULT_PROBE_ENDPOINTS,
    RestLatencyProber,
)
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import LatencyWarmupError
from arb_bot.core.interfaces import ExchangeFeed
from arb_bot.core.latency import ExchangeLatencyProfile, HybridLatencyModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExchangeTelemetry, Quote
from arb_bot.core.types import ExchangeId, LatencyLeg, LatencyMode
from arb_bot.services.ingestor import run_ingestor
from arb_bot.services.telemetry_sync import TelemetrySyncService


class _FakeHttpResponse:
    def __init__(
        self,
        *,
        body: bytes = b"{}",
        status: int = 200,
        error_on_status: Exception | None = None,
        error_on_read: Exception | None = None,
    ) -> None:
        self._body = body
        self.status = status
        self._error_on_status = error_on_status
        self._error_on_read = error_on_read

    def raise_for_status(self) -> None:
        if self._error_on_status is not None:
            raise self._error_on_status

    async def read(self) -> bytes:
        if self._error_on_read is not None:
            raise self._error_on_read
        return self._body


class _FakeRequestCtx:
    def __init__(self, handler: Callable[[], _FakeHttpResponse | Exception]) -> None:
        self._handler = handler

    async def __aenter__(self) -> _FakeHttpResponse:
        outcome = self._handler()
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    async def __aexit__(self, *_exc: object) -> None:
        return None


class _FakeClientSession:
    def __init__(
        self,
        responder: Callable[[str], _FakeHttpResponse | Exception],
    ) -> None:
        self._responder = responder
        self.calls: list[str] = []
        self.closed = False

    def get(self, url: str) -> _FakeRequestCtx:
        self.calls.append(url)
        return _FakeRequestCtx(lambda: self._responder(url))

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_prober_persistent_connector_and_endpoints() -> None:
    assert DEFAULT_PROBE_ENDPOINTS[ExchangeId.BINANCE] == "https://api.binance.com/api/v3/ping"
    assert DEFAULT_PROBE_ENDPOINTS[ExchangeId.BYBIT] == "https://api.bybit.com/v5/market/time"

    prober = RestLatencyProber(
        probe_interval_ms=2000,
        window_size=15,
        timeout_ms=1500,
    )
    session = await prober._get_session()
    try:
        assert isinstance(session.connector, aiohttp.TCPConnector)
        assert session.connector.limit == 4
        assert session.connector._keepalive_timeout == 30.0
        assert session.timeout.total == 1.5
    finally:
        await prober.close()


@pytest.mark.asyncio
async def test_prober_warmup_discarded_and_rolling_median_p95_clock_offset() -> None:
    ns_values = iter(
        [
            # Warmup Binance (discarded: 250ms)
            1_000_000_000,
            1_250_000_000,
            # Warmup Bybit (discarded: 300ms)
            2_000_000_000,
            2_300_000_000,
            # Probe 1: Binance 20ms, Bybit 40ms
            3_000_000_000,
            3_020_000_000,
            4_000_000_000,
            4_040_000_000,
            # Probe 2: Binance 30ms, Bybit 60ms
            5_000_000_000,
            5_030_000_000,
            6_000_000_000,
            6_060_000_000,
            # Probe 3: Binance 100ms, Bybit 200ms
            7_000_000_000,
            7_100_000_000,
            8_000_000_000,
            8_200_000_000,
        ]
    )
    now_ms = 1_730_000_000_000

    def _responder(url: str) -> _FakeHttpResponse:
        if url == BINANCE_PING_URL:
            return _FakeHttpResponse(body=b"{}")
        assert url == BYBIT_TIME_URL
        # Server is +120ms ahead of local_send + rtt//2:
        # For rtt=40ms -> midpoint = now_ms + 20 -> server = now_ms + 140
        payload = json.dumps(
            {
                "retCode": 0,
                "result": {
                    "timeSecond": str((now_ms + 140) // 1000),
                    "timeNano": str((now_ms + 140) * 1_000_000),
                },
            }
        ).encode("utf-8")
        return _FakeHttpResponse(body=payload)

    fake_session = _FakeClientSession(_responder)
    prober = RestLatencyProber(
        window_size=2,
        session=fake_session,  # type: ignore[arg-type]
        perf_counter_ns_fn=lambda: next(ns_values),
        now_ms_fn=lambda: now_ms,
    )

    # Initial warmup executes 1 request per exchange and discards RTT
    warm = await prober.warmup()
    assert warm == {ExchangeId.BINANCE: True, ExchangeId.BYBIT: True}
    assert prober.get_stats("binance").warmed_up is True
    assert prober.get_stats("binance").sample_count == 0
    assert prober.median_rtt_ms("binance") is None

    # Probe 1
    res1 = await prober.probe_once()
    assert res1 == {ExchangeId.BINANCE: Decimal("20"), ExchangeId.BYBIT: Decimal("40")}
    # Probe 2
    res2 = await prober.probe_once()
    assert res2 == {ExchangeId.BINANCE: Decimal("30"), ExchangeId.BYBIT: Decimal("60")}
    # Probe 3 (window_size=2 evicts Probe 1!)
    res3 = await prober.probe_once()
    assert res3 == {ExchangeId.BINANCE: Decimal("100"), ExchangeId.BYBIT: Decimal("200")}

    b_stats = prober.get_stats("binance")
    assert b_stats.sample_count == 2
    assert b_stats.samples_ms == (Decimal("30"), Decimal("100"))
    assert b_stats.median_rtt_ms == Decimal("65")
    assert b_stats.p95_rtt_ms == Decimal("100")
    assert b_stats.last_probe_ts_ms == now_ms

    y_stats = prober.get_stats("bybit")
    assert y_stats.median_rtt_ms == Decimal("130")
    assert y_stats.p95_rtt_ms == Decimal("200")
    # Offsets across all 3 probes (clock_offset_window_size=9):
    # Probe 1: 140 - 20 = 120; Probe 2: 140 - 30 = 110; Probe 3: 140 - 100 = 40
    # Rolling median of [40, 110, 120] = 110
    assert y_stats.clock_offset_ms == 110

    telem = prober.get_telemetry("binance")
    assert telem is not None
    assert telem.rest_rtt_ms == 65
    assert telem.rest_rtt_samples == (30, 100)
    assert telem.rest_updated_at_ms == now_ms

    # Test timeSecond fallback parsing when timeNano is absent
    now_ms_fallback = 1_730_000_010_000
    ns_fallback = iter([9_000_000_000, 9_020_000_000])
    fallback_session = _FakeClientSession(
        lambda _url: _FakeHttpResponse(
            body=json.dumps({"result": {"timeSecond": str((now_ms_fallback // 1000) + 1)}}).encode("utf-8")
        )
    )
    bybit_only = RestLatencyProber(
        exchanges=["bybit"],
        session=fallback_session,  # type: ignore[arg-type]
        perf_counter_ns_fn=lambda: next(ns_fallback),
        now_ms_fn=lambda: now_ms_fallback,
    )
    # First probe without explicit warmup() auto-warms up and discards sample
    assert await bybit_only.probe_exchange("bybit") is None
    assert bybit_only.get_stats("bybit").sample_count == 0
    # Second probe records sample and parses timeSecond
    ns_fallback_2 = iter([10_000_000_000, 10_020_000_000])
    bybit_only._perf_counter_ns = lambda: next(ns_fallback_2)
    assert await bybit_only.probe_exchange("bybit") == Decimal("20")
    assert bybit_only.clock_offset_ms("bybit") == 990


@pytest.mark.asyncio
async def test_prober_error_retention_staleness_and_recovery() -> None:
    current_ms = 1_730_000_000_000
    fail_mode = False
    ns_tick = 1_000_000_000

    def _next_ns() -> int:
        nonlocal ns_tick
        ns_tick += 25_000_000
        return ns_tick

    def _responder(_url: str) -> _FakeHttpResponse | Exception:
        if fail_mode:
            return TimeoutError("probe timed out")
        return _FakeHttpResponse(body=b"{}")

    prober = RestLatencyProber(
        exchanges=["binance"],
        stale_threshold_ms=5_000,
        session=_FakeClientSession(_responder),  # type: ignore[arg-type]
        perf_counter_ns_fn=_next_ns,
        now_ms_fn=lambda: current_ms,
    )
    await prober.warmup()
    assert await prober.probe_exchange("binance") == Decimal("25")
    assert prober.median_rtt_ms("binance") == Decimal("25")

    # Errors within stale_threshold retain previous valid samples
    fail_mode = True
    current_ms += 2_000
    assert await prober.probe_exchange("binance") is None
    stats_retaining = prober.get_stats("binance")
    assert stats_retaining.error_count == 1
    assert stats_retaining.consecutive_errors == 1
    assert stats_retaining.is_stale is False
    assert stats_retaining.median_rtt_ms == Decimal("25")

    # HTTP 503 error also increments error counters cleanly
    def _http_503(_url: str) -> _FakeHttpResponse:
        return _FakeHttpResponse(
            status=503,
            error_on_status=aiohttp.ClientResponseError(
                request_info=SimpleNamespace(real_url=BINANCE_PING_URL),  # type: ignore[arg-type]
                history=(),
                status=503,
            ),
        )

    prober._session = _FakeClientSession(_http_503)  # type: ignore[assignment]
    assert await prober.probe_exchange("binance") is None
    assert prober.error_count("binance") == 2

    # Advancing past stale_threshold_ms marks samples stale and returns None
    current_ms += 4_000  # 6000ms since last good probe (> 5000ms)
    stale_stats = prober.get_stats("binance")
    assert stale_stats.is_stale is True
    assert stale_stats.median_rtt_ms is None
    assert stale_stats.sample_count == 0
    assert prober.get_telemetry("binance") is None

    # Recovery clears expired pre-outage samples and resets consecutive_errors
    prober._session = _FakeClientSession(lambda _url: _FakeHttpResponse(body=b"{}"))  # type: ignore[assignment]
    assert await prober.probe_exchange("binance") == Decimal("25")
    recovered = prober.get_stats("binance")
    assert recovered.is_stale is False
    assert recovered.sample_count == 1
    assert recovered.consecutive_errors == 0
    assert recovered.error_count == 2


@pytest.mark.asyncio
async def test_ingestor_runs_prober_merges_ws_and_syncs_live_latency_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_ms = 1_730_000_000_000
    store: dict[str, str] = {}
    mock_redis = AsyncMock()

    async def _hset(_name: str, key: str, value: str) -> int:
        store[key] = value
        return 1

    async def _hgetall(_name: str) -> dict[str, str]:
        return dict(store)

    mock_redis.hset.side_effect = _hset
    mock_redis.hgetall.side_effect = _hgetall
    shared_bus = RedisBus(client=mock_redis)

    class _MockWsFeed(ExchangeFeed):
        def __init__(self, ex: ExchangeId, ws_rtt: int, feed_delay: int) -> None:
            self._ex = ex
            self._ws_rtt = ws_rtt
            self._feed_delay = feed_delay

        async def connect(self) -> None:
            return None

        async def disconnect(self) -> None:
            return None

        def get_latency_metrics(self) -> ExchangeTelemetry:
            return ExchangeTelemetry(
                exchange=self._ex,
                network_rtt_ms=self._ws_rtt,
                feed_delay_ms=self._feed_delay,
                healthy=True,
                updated_at_ms=now_ms,
            )

        async def stream_quotes(self) -> AsyncIterator[Quote]:
            await asyncio.sleep(0.05)
            if False:
                yield  # pragma: no cover

    feeds: list[ExchangeFeed] = [
        _MockWsFeed(ExchangeId.BINANCE, ws_rtt=120, feed_delay=14),
        _MockWsFeed(ExchangeId.BYBIT, ws_rtt=150, feed_delay=18),
    ]
    monkeypatch.setattr("arb_bot.services.ingestor.build_feeds", lambda _cfg: feeds)
    monkeypatch.setattr("arb_bot.services.ingestor.RedisBus", lambda **_kwargs: shared_bus)

    # Scripted prober producing deterministic low-latency Tokyo/local REST RTTs (e.g., 20ms & 30ms)
    ns_clock = 0

    def _step_ns() -> int:
        nonlocal ns_clock
        # Alternates 20ms and 30ms depending on call count
        start = ns_clock
        ns_clock += 20_000_000 if (start // 10_000_000) % 2 == 0 else 30_000_000
        return start

    def _responder(url: str) -> _FakeHttpResponse:
        if url == BYBIT_TIME_URL:
            return _FakeHttpResponse(
                body=json.dumps({"result": {"timeNano": str((now_ms + 50) * 1_000_000)}}).encode("utf-8")
            )
        return _FakeHttpResponse(body=b"{}")

    prober = RestLatencyProber(
        exchanges=[ExchangeId.BINANCE, ExchangeId.BYBIT],
        probe_interval_ms=20,
        window_size=15,
        timeout_ms=500,
        session=_FakeClientSession(_responder),  # type: ignore[arg-type]
        perf_counter_ns_fn=_step_ns,
        now_ms_fn=lambda: now_ms,
    )

    cfg = {
        "exchanges": ["binance", "bybit"],
        "pairs": ["SOL/USDT"],
        "simulation": {
            "enabled": True,
            "latency_mode": "live",
            "rest_metadata_sync": False,
            "rest_probe_interval_ms": 20,
            "rest_probe_window_size": 15,
            "rest_probe_timeout_ms": 500,
        },
    }

    stop_event = asyncio.Event()

    async def _drive_shutdown() -> None:
        # Run long enough for warmup + >= 5 probe cycles, then signal shutdown
        await asyncio.sleep(0.18)
        stop_event.set()

    task = asyncio.create_task(run_ingestor(cfg, rest_prober=prober, stop_event=stop_event))
    await _drive_shutdown()
    await asyncio.wait_for(task, timeout=2.0)

    # Verify Redis received merged WS + REST telemetry without clobbering either side
    telems = await shared_bus.fetch_exchange_telemetries()
    assert ExchangeId.BINANCE in telems
    assert ExchangeId.BYBIT in telems
    assert telems[ExchangeId.BINANCE].network_rtt_ms == 120
    assert telems[ExchangeId.BINANCE].feed_delay_ms == 14
    assert telems[ExchangeId.BINANCE].rest_rtt_ms is not None
    assert len(telems[ExchangeId.BINANCE].rest_rtt_samples) >= 1
    assert telems[ExchangeId.BYBIT].network_rtt_ms == 150
    assert telems[ExchangeId.BYBIT].feed_delay_ms == 18
    assert telems[ExchangeId.BYBIT].rest_rtt_ms is not None

    # Now sync into Engine's LatencyModel via TelemetrySyncService and verify LIVE mode order & feed delays
    profiles = {
        ExchangeId.BINANCE: ExchangeLatencyProfile(
            base_network_rtt_ms=280,
            base_feed_delay_ms=60,
            order_processing_ms=45,
            base_order_processing_ms=Decimal("15"),
            fallback_jitter_ms=0,
        ),
        ExchangeId.BYBIT: ExchangeLatencyProfile(
            base_network_rtt_ms=280,
            base_feed_delay_ms=60,
            order_processing_ms=60,
            base_order_processing_ms=Decimal("20"),
            fallback_jitter_ms=0,
        ),
    }
    latency_model = HybridLatencyModel(
        profiles=profiles,
        telemetry_ttl_ms=20_000,
        latency_mode=LatencyMode.LIVE,
        min_live_rtt_samples=1,
        rtt_window_size=15,
        seed=1,
    )
    market_state = MarketState()
    sync_service = TelemetrySyncService(
        bus=shared_bus,
        market_state=market_state,
        latency_model=latency_model,
        rules_registry=None,
        telemetry_sync_interval_ms=0,
    )
    await sync_service.sync(now_ms=now_ms, force=True)

    b_snap = latency_model.get_snapshot(ExchangeId.BINANCE, now_ms=now_ms)
    assert b_snap.has_measured_rest_rtt is True
    assert b_snap.rest_rtt_ms is not None
    assert b_snap.effective_rtt_ms == b_snap.rest_rtt_ms
    assert b_snap.feed_delay_ms == 14
    assert latency_model.sample_leg_latency_ms("binance", leg=LatencyLeg.FEED, now_ms=now_ms) >= 0


def test_latency_model_live_mode_fallbacks_and_rest_only_telemetry() -> None:
    now_ms = 1_730_000_000_000
    model = HybridLatencyModel(
        profiles={
            ExchangeId.BINANCE: ExchangeLatencyProfile(
                base_network_rtt_ms=280,
                base_feed_delay_ms=60,
                order_processing_ms=45,
                base_order_processing_ms=Decimal("15"),
                fallback_jitter_ms=10,
            )
        },
        telemetry_ttl_ms=20_000,
        latency_mode=LatencyMode.LIVE,
        min_live_rtt_samples=2,
        seed=7,
    )

    # Before any telemetry: snapshot falls back to base_network_rtt_ms (280)
    assert model.get_snapshot("binance", now_ms=now_ms).effective_rtt_ms == 280
    # Feed leg still samples cleanly using configured base_feed_delay_ms even before REST warmup
    assert model.sample_leg_latency_ms("binance", leg=LatencyLeg.FEED, now_ms=now_ms) >= 60
    # Order leg fails closed until REST RTT warmup finishes
    with pytest.raises(LatencyWarmupError):
        model.sample_leg_latency_ms("binance", leg=LatencyLeg.ORDER, now_ms=now_ms)

    # REST-only telemetry frame (no WS fields) must NOT mark WS telemetry as fresh/healthy
    rest_only = ExchangeTelemetry(
        exchange=ExchangeId.BINANCE,
        rest_rtt_ms=24,
        rest_rtt_samples=(24, 24),
        rest_updated_at_ms=now_ms,
    )
    model.record_telemetry(rest_only, now_ms=now_ms)
    snap_rest = model.get_snapshot("binance", now_ms=now_ms)
    assert snap_rest.effective_rtt_ms == 24
    assert snap_rest.has_measured_rtt is False
    assert (
        model.is_exchange_ready("binance", now_ms=now_ms, require_live_telemetry=True).ready
        is False
    )

    # Order leg uses rest_rtt_ms // 2 + base_order_processing_ms = 12 + 15 = 27ms (zero deviations)
    assert model.sample_leg_latency_ms("binance", leg=LatencyLeg.ORDER, now_ms=now_ms) == 27

    # When WS telemetry arrives too, feed leg uses live feed_delay_ms
    ws_plus_rest = ExchangeTelemetry(
        exchange=ExchangeId.BINANCE,
        network_rtt_ms=90,
        feed_delay_ms=12,
        rest_rtt_ms=24,
        rest_rtt_samples=(24, 24),
        healthy=True,
        updated_at_ms=now_ms,
        rest_updated_at_ms=now_ms,
    )
    model.record_telemetry(ws_plus_rest, now_ms=now_ms)
    assert model.is_exchange_ready("binance", now_ms=now_ms, require_live_telemetry=True).ready is True
    assert model.sample_leg_latency_ms("binance", leg=LatencyLeg.FEED, now_ms=now_ms) == 12


def test_production_config_exposes_live_rest_prober_settings() -> None:
    cfg_path = Path(__file__).resolve().parent.parent / "config" / "config.yaml"
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    app_cfg = AppConfig.from_mapping(raw)

    assert app_cfg.simulation.latency_mode is LatencyMode.LIVE
    assert app_cfg.simulation.rest_probe_interval_ms == 2000
    assert app_cfg.simulation.rest_probe_window_size == 15
    assert app_cfg.simulation.rest_probe_timeout_ms == 1500
    assert app_cfg.simulation.rtt_window_size == 15
