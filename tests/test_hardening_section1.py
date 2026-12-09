"""Regression tests for Section 1 runtime hardening and edge-case fixes."""

import asyncio
import json
import signal
import time
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.execution.rest_simulator import SimulatedRestOrderClient
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import ConfigValidationError, RepositoryError
from arb_bot.core.exchange_rules import (
    CoinTransferRules,
    ExchangeRulesRegistry,
    SymbolTradingRules,
)
from arb_bot.core.interfaces import MessageBus, TradeRepository
from arb_bot.core.latency import ZeroLatencyModel
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import (
    ExchangeTelemetry,
    ExecutionResult,
    OrderBookSnapshot,
    Quote,
)
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ExchangeId, ExecutionStatus, OrderType, Side
from arb_bot.services.admin import format_pair_inspection, inspect_pair_snapshot
from arb_bot.services.engine import EngineRuntime
from arb_bot.services.ingestor import run_ingestor


def _quote(exchange: str, symbol: str, bid: str, ask: str, vol: str, ts_ms: int) -> Quote:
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
    ts_ms: int,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=exchange,
        symbol=symbol,
        bids=[(Decimal(p), Decimal(v)) for p, v in bids],
        asks=[(Decimal(p), Decimal(v)) for p, v in asks],
        timestamp_ms=ts_ms,
    )


# ---------------------------------------------------------------------------
# 1. Scheduler settlement shields persistence on shutdown & isolates errors
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_engine_settle_due_orders_shields_persistence_and_isolates_repo_error() -> None:
    save_started = asyncio.Event()
    allow_save_finish = asyncio.Event()
    stop_event = asyncio.Event()

    class _FlakyThenSlowRepo(TradeRepository):
        def __init__(self) -> None:
            self.calls = 0
            self.closed = False
            self.closed_during_save = False
            self.saved: list[ExecutionResult] = []

        async def save_trade(self, result: ExecutionResult) -> None:
            self.calls += 1
            if self.calls == 1:
                raise RepositoryError("transient sqlite busy lock")
            save_started.set()
            await allow_save_finish.wait()
            if self.closed:
                self.closed_during_save = True
            self.saved.append(result)

        async def get_recent_trades(
            self, limit: int, *, status: ExecutionStatus | None = None
        ) -> list[ExecutionResult]:
            return list(self.saved)[:limit]

        async def close(self) -> None:
            self.closed = True

    class _TwoWaveBus(MessageBus):
        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            now_ms = time.time_ns() // 1_000_000
            # Wave 1 (SOL/USDT) hits transient RepositoryError; engine must survive.
            yield _quote("binance", "SOL/USDT", "99.90", "100.00", "10", now_ms)
            yield _quote("bybit", "SOL/USDT", "100.60", "100.70", "10", now_ms)
            await asyncio.sleep(0.05)
            # Wave 2 (ARB/USDT) blocks in save_trade while shutdown is triggered.
            now_ms2 = time.time_ns() // 1_000_000
            yield _quote("binance", "ARB/USDT", "0.999", "1.000", "500", now_ms2)
            yield _quote("bybit", "ARB/USDT", "1.008", "1.009", "500", now_ms2)
            await stop_event.wait()

    cfg = AppConfig.from_mapping(
        {
            "pairs": ["SOL/USDT", "ARB/USDT"],
            "risk": {
                "min_spread_pct": "0.05",
                "enforce_wallet_transfer_checks": False,
            },
            "simulation": {
                "enabled": True,
                "latency_mode": "static",
                "require_healthy_feeds": False,
                "rest_metadata_sync": False,
                "telemetry_sync_interval_ms": 20,
            },
        }
    )
    repo = _FlakyThenSlowRepo()
    runtime = EngineRuntime(
        cfg,
        config_path=None,
        bus=_TwoWaveBus(),
        owns_bus=False,
        executor=PaperExecutor.from_config(cfg),
        repository=repo,
        owns_repo=True,
        stop_event=stop_event,
        latency_model=ZeroLatencyModel(),
        fill_model=RealOrderBookFillModel(),
        simulation_enabled=True,
        rules_registry=None,
        rest_client=None,
        rest_rate_limiter=None,
    )

    task = asyncio.create_task(runtime.run(register_signals=False))
    await asyncio.wait_for(save_started.wait(), timeout=2.0)

    stop_event.set()
    await asyncio.sleep(0.05)
    assert repo.closed is False

    allow_save_finish.set()
    await asyncio.wait_for(task, timeout=2.0)

    assert repo.calls == 2
    assert repo.closed is True
    assert repo.closed_during_save is False
    assert len(repo.saved) == 1
    assert repo.saved[0].pair == "ARB/USDT"


# ---------------------------------------------------------------------------
# 2. Admin inspect-pair normalizes quote age via clock_offset_ms & config overrides
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_admin_inspect_pair_applies_clock_offsets_and_config_overrides(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text(
        """
mode: "shadow"
exchanges:
  - "binance"
  - "bybit"
pairs:
  - "SOL/USDT"
simulation:
  wallet_overrides:
    binance:
      SOL:
        deposit: true
        withdraw: false
""",
        encoding="utf-8",
    )

    now_ms = time.time_ns() // 1_000_000
    binance_offset = 1500
    bybit_offset = -1200

    sample_events = [
        (_quote("binance", "SOL/USDT", "99.90", "100.00", "10", now_ms + binance_offset - 40), None),
        (_quote("bybit", "SOL/USDT", "100.50", "100.60", "10", now_ms + bybit_offset - 30), None),
    ]
    sample_wallets = [
        CoinTransferRules(exchange="binance", asset="SOL", deposit_enabled=True, withdraw_enabled=True),
        CoinTransferRules(exchange="bybit", asset="SOL", deposit_enabled=True, withdraw_enabled=True),
        CoinTransferRules(exchange="binance", asset="USDT", deposit_enabled=True, withdraw_enabled=True),
        CoinTransferRules(exchange="bybit", asset="USDT", deposit_enabled=True, withdraw_enabled=True),
    ]
    sample_telems = {
        ExchangeId.BINANCE: ExchangeTelemetry(
            exchange=ExchangeId.BINANCE, clock_offset_ms=binance_offset, updated_at_ms=now_ms
        ),
        ExchangeId.BYBIT: ExchangeTelemetry(
            exchange=ExchangeId.BYBIT, clock_offset_ms=bybit_offset, updated_at_ms=now_ms
        ),
    }

    monkeypatch.setattr(
        "arb_bot.services.admin.RedisBus.fetch_latest_market_events",
        AsyncMock(return_value=(sample_events, "1-0")),
    )
    monkeypatch.setattr(
        "arb_bot.services.admin.RedisBus.fetch_wallet_statuses",
        AsyncMock(return_value=sample_wallets),
    )
    monkeypatch.setattr(
        "arb_bot.services.admin.RedisBus.fetch_exchange_telemetries",
        AsyncMock(return_value=sample_telems),
    )
    monkeypatch.setattr("arb_bot.services.admin.RedisBus.close", AsyncMock())

    snap = await inspect_pair_snapshot("SOL/USDT", config_path=cfg_file)
    assert snap.clock_offsets_ms == {
        ExchangeId.BINANCE: binance_offset,
        ExchangeId.BYBIT: bybit_offset,
    }

    # Override suspended Binance SOL withdrawals -> binance->bybit must be BLOCKED
    by_route = {r.route: r for r in snap.routes}
    assert by_route["binance->bybit"].transferable is False
    assert "withdrawals suspended" in (by_route["binance->bybit"].block_reason or "")
    assert by_route["bybit->binance"].transferable is True

    # Formatted quote ages reflect clock-offset normalization (small positive values, not +/-1500ms)
    rendered = format_pair_inspection(snap)
    for ex in (ExchangeId.BINANCE, ExchangeId.BYBIT):
        q = snap.quotes[ex]
        norm_age = snap.now_ms - (q.timestamp_ms - snap.clock_offsets_ms[ex])
        assert 0 <= norm_age < 500
        assert f"{norm_age:>10}" in rendered


# ---------------------------------------------------------------------------
# 3. Strategy rejects stale L2 orderbook when depth cushion > 1 is required
# ---------------------------------------------------------------------------


def test_strategy_rejects_stale_l2_book_when_depth_cushion_required() -> None:
    now_ms = 1_730_000_000_000
    state = MarketState()
    state.update_quote(_quote("binance", "SOL/USDT", "99.90", "100.00", "10", now_ms))
    state.update_quote(_quote("bybit", "SOL/USDT", "100.80", "100.90", "10", now_ms))
    # Orderbook is stale (> max_quote_age_ms=2000)
    state.update_orderbook(
        _book("binance", "SOL/USDT", [("99.90", "10")], [("100.00", "10")], now_ms - 5_000)
    )
    state.update_orderbook(
        _book("bybit", "SOL/USDT", [("100.80", "10")], [("100.90", "10")], now_ms)
    )

    strict_depth = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("25"),
        min_depth_multiplier=Decimal("2.0"),
    )
    assert strict_depth.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    no_cushion = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("25"),
        min_depth_multiplier=Decimal("1"),
    )
    assert no_cushion.evaluate(state, "SOL/USDT", now_ms=now_ms) is not None


# ---------------------------------------------------------------------------
# 4. run_ingestor skips OS signal registration when stop_event is injected
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_ingestor_skips_signal_registration_when_stop_event_injected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop_event = asyncio.Event()

    class _OneShotFeed(BybitFeed):
        async def connect(self) -> None:
            return None

        async def disconnect(self) -> None:
            return None

        async def stream_quotes(self) -> AsyncIterator[Quote]:
            stop_event.set()
            if False:
                yield  # pragma: no cover

    class _NoopBus(MessageBus):
        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            if False:
                yield  # pragma: no cover

    loop = asyncio.get_running_loop()
    add_sig_calls = 0
    sync_sig_calls = 0

    def _fail_add_sig(*_args: object, **_kwargs: object) -> None:
        nonlocal add_sig_calls
        add_sig_calls += 1

    def _fail_sync_sig(*_args: object, **_kwargs: object) -> None:
        nonlocal sync_sig_calls
        sync_sig_calls += 1

    monkeypatch.setattr(loop, "add_signal_handler", _fail_add_sig)
    monkeypatch.setattr(signal, "signal", _fail_sync_sig)
    monkeypatch.setattr("arb_bot.services.ingestor.RedisBus", lambda **_kw: _NoopBus())
    monkeypatch.setattr("arb_bot.services.ingestor.build_feeds", lambda _cfg: [_OneShotFeed(["SOL/USDT"])])

    await asyncio.wait_for(
        run_ingestor(
            {"exchanges": ["bybit"], "pairs": ["SOL/USDT"], "simulation": {"rest_metadata_sync": False}},
            stop_event=stop_event,
        ),
        timeout=2.0,
    )
    assert add_sig_calls == 0
    assert sync_sig_calls == 0


# ---------------------------------------------------------------------------
# 5. AppConfig rejects out-of-range numeric fields fail-fast
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_override",
    [
        {"risk": {"default_trade_size_usdt": "-10"}},
        {"risk": {"min_depth_multiplier": "0.5"}},
        {"risk": {"max_trades_per_min": -1}},
        {"paper": {"rebalance_fee_pct": "1.0"}},
        {"paper": {"initial_usdt_balance": "-1"}},
        {"simulation": {"rest_transient_5xx_bps": 10_001}},
        {"simulation": {"top_of_book_liquidity_ratio": "0"}},
        {"simulation": {"top_of_book_liquidity_ratio": "1.5"}},
        {"simulation": {"telemetry_ttl_ms": 0}},
        {"fees": {"default_taker_fee": "-0.001"}},
        {"fees": {"exchanges": {"binance": "-0.001"}}},
    ],
)
def test_app_config_rejects_out_of_range_numeric_fields(bad_override: dict[str, object]) -> None:
    with pytest.raises(ConfigValidationError):
        AppConfig.from_mapping(bad_override)


def test_app_config_still_allows_negative_min_spread_pct_for_tests() -> None:
    cfg = AppConfig.from_mapping({"risk": {"min_spread_pct": "-0.01"}})
    assert cfg.risk.min_spread_pct == Decimal("-0.01")


# ---------------------------------------------------------------------------
# 6. WS pong clears _last_ping_sent_mono_ms so unsolicited frames never trip RTT
# ---------------------------------------------------------------------------


def test_ws_feed_clears_ping_timestamp_so_unsolicited_pong_does_not_trip_breaker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_clock_ms = 1_000
    monkeypatch.setattr("arb_bot.adapters.exchanges.base_ws.monotonic_ms", lambda: fake_clock_ms)

    feed = BybitFeed(pairs=["SOL/USDT"], max_ws_rtt_ms=1500)
    feed._last_ping_sent_mono_ms = 1_000

    # Normal pong arrives 40ms later -> recorded and timestamp cleared.
    fake_clock_ms = 1_040
    msg1 = feed._parse_frame(json.dumps({"op": "pong", "ret_msg": "pong"}))
    assert msg1.reconnect_reason is None
    assert feed._last_rtt_ms == 40
    assert feed._last_ping_sent_mono_ms is None
    assert feed.is_healthy is True

    # Unsolicited ping/pong arrives 5000ms later -> must NOT trip RTT circuit breaker.
    fake_clock_ms = 6_000
    msg2 = feed._parse_frame(json.dumps({"op": "ping"}))
    assert msg2.reconnect_reason is None
    assert feed._last_rtt_ms == 40
    assert feed.is_healthy is True


# ---------------------------------------------------------------------------
# 7. Exact Decimal LCM step_size quantization in round_arbitrage_sizing
# ---------------------------------------------------------------------------


def test_round_arbitrage_sizing_uses_exact_decimal_step_lcm() -> None:
    registry = ExchangeRulesRegistry()
    registry.update_symbol_rules(
        SymbolTradingRules(
            exchange="binance",
            symbol="SOL/USDT",
            tick_size=Decimal("0.01"),
            step_size=Decimal("0.25"),
        )
    )
    registry.update_symbol_rules(
        SymbolTradingRules(
            exchange="bybit",
            symbol="SOL/USDT",
            tick_size=Decimal("0.01"),
            step_size=Decimal("0.1"),
        )
    )

    # LCM(0.25, 0.1) == 0.5 -> raw_qty 0.85 floors to 0.5 (exact multiple of BOTH 0.25 and 0.1)
    sized = registry.round_arbitrage_sizing(
        buy_exchange="binance",
        sell_exchange="bybit",
        pair="SOL/USDT",
        raw_qty=Decimal("0.85"),
        buy_price=Decimal("100.00"),
        sell_price=Decimal("101.00"),
    )
    assert sized.error is None
    assert sized.buy_qty == Decimal("0.5")
    assert sized.sell_qty == Decimal("0.5")
    assert sized.buy_qty % Decimal("0.25") == Decimal("0")
    assert sized.sell_qty % Decimal("0.1") == Decimal("0")


# ---------------------------------------------------------------------------
# 8. Explicit exchange dispatch for unsupported exchanges (OKX)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_rest_metadata_and_simulator_reject_unsupported_exchange_explicitly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = PublicExchangeRestClient()
    called = False

    async def _fail_get(*_args: object, **_kwargs: object) -> tuple[dict[str, object], int, int]:
        nonlocal called
        called = True
        raise AssertionError("Unsupported exchange must not trigger HTTP probe")

    monkeypatch.setattr(client, "_get_json_timed_with_send_ms", _fail_get)
    assert await client.probe_rest_time(ExchangeId.OKX) is None
    assert called is False

    with pytest.raises(ValueError, match="Unsupported exchange for REST order payload"):
        SimulatedRestOrderClient.build_payload(
            exchange=ExchangeId.OKX,
            pair="SOL/USDT",
            side=Side.BUY,
            qty=Decimal("1"),
            price=Decimal("100"),
            order_type=OrderType.LIMIT_IOC,
            client_order_id="cid-1",
        )


# ---------------------------------------------------------------------------
# 9. Concurrency semaphore caps parallel Bybit REST requests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_rest_metadata_bybit_requests_respect_concurrency_semaphore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = PublicExchangeRestClient(max_concurrent_requests=2)
    active = 0
    max_observed = 0

    async def _fake_get_json_timed(
        url: str,
        *,
        params: dict[str, str | int] | None = None,
    ) -> tuple[dict[str, object], int]:
        nonlocal active, max_observed
        active += 1
        max_observed = max(max_observed, active)
        await asyncio.sleep(0.02)
        active -= 1
        if url == client.BYBIT_INSTRUMENTS_URL:
            sym = str((params or {}).get("symbol", "SOLUSDT"))
            return (
                {
                    "result": {
                        "list": [
                            {
                                "symbol": sym,
                                "status": "Trading",
                                "priceFilter": {"tickSize": "0.01"},
                                "lotSizeFilter": {
                                    "basePrecision": "0.01",
                                    "quotePrecision": "0.01",
                                    "minOrderQty": "0.01",
                                    "minOrderAmt": "5",
                                },
                            }
                        ]
                    }
                },
                10,
            )
        return (
            {
                "retCode": 0,
                "result": {"configList": [{"chain": "SOL", "depositSwitch": "1", "blockConfirmNumber": 1}]},
            },
            10,
        )

    monkeypatch.setattr(client, "_get_json_timed", _fake_get_json_timed)
    pairs = ["SOL/USDT", "LINK/USDT", "ARB/USDT", "UNI/USDT", "ATOM/USDT", "DOT/USDT"]

    rules, _ = await client.fetch_symbol_rules([ExchangeId.BYBIT], pairs)
    assert len(rules) == 6
    assert max_observed <= 2

    max_observed = 0
    wallets = await client.fetch_wallet_statuses([ExchangeId.BYBIT], pairs)
    assert len(wallets) == 7  # 6 base assets + USDT
    assert max_observed <= 2
