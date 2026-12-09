"""Regression tests for the cleanliness, typing, SQL filtering, and resilience hardening pass."""

import asyncio
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.rest_metadata import (
    PublicExchangeRestClient,
    RestTimeProbeResult,
)
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import BusError, DomainError
from arb_bot.core.exchange_rules import CoinTransferRules, SymbolTradingRules
from arb_bot.core.execution_pipeline import ExecutionScheduler
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.latency import HybridLatencyModel
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import (
    ExchangeTelemetry,
    ExecutionResult,
    OrderBookSnapshot,
    Quote,
    TradeSignal,
)
from arb_bot.core.portfolio import DeferredUnwindContext
from arb_bot.core.types import ExchangeId, ExecutionStatus, Side
from arb_bot.services.admin import fetch_recent_trades
from arb_bot.services.ingestor import _rest_metadata_loop


def _sample_quote(exchange: ExchangeId | str = "binance", ts_ms: int = 1_730_000_000_000) -> Quote:
    return Quote(
        exchange=exchange,
        symbol="SOL/USDT",
        bid_price=Decimal("100.00"),
        bid_volume=Decimal("5"),
        ask_price=Decimal("100.10"),
        ask_volume=Decimal("5"),
        timestamp_ms=ts_ms,
    )


@pytest.mark.asyncio
async def test_redis_bus_wraps_redis_errors_as_domain_bus_error() -> None:
    """Public RedisBus methods must translate RedisError into domain BusError (DomainError)."""
    mock_client = AsyncMock()
    mock_client.xadd.side_effect = RedisConnectionError("redis down")
    mock_client.xrevrange.side_effect = RedisConnectionError("redis down")
    mock_client.hgetall.side_effect = RedisConnectionError("redis down")
    mock_client.delete.side_effect = RedisConnectionError("redis down")
    mock_client.aclose.side_effect = RedisConnectionError("redis down")

    bus = RedisBus(client=mock_client)
    assert issubclass(BusError, DomainError)

    with pytest.raises(BusError, match="publish_quote"):
        await bus.publish_quote(_sample_quote())
    with pytest.raises(BusError, match="fetch_latest_market_events"):
        await bus.fetch_latest_market_events()
    with pytest.raises(BusError, match="hgetall"):
        await bus.fetch_exchange_rules()
    with pytest.raises(BusError, match="clear_stream"):
        await bus.clear_stream()
    with pytest.raises(BusError, match="aclose"):
        await bus.close()


@pytest.mark.asyncio
async def test_sqlite_get_recent_trades_filters_status_in_sql(tmp_path: Path) -> None:
    """SQLite WHERE status = ? returns matching rows even past >500 newer rows of another status."""
    db_file = tmp_path / "status_filter.db"
    async with SqliteRepository(db_path=db_file) as repo:
        target_trade = ExecutionResult(
            signal_id="old-full-1",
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
        await repo.save_trade(target_trade)

        for idx in range(550):
            await repo.save_trade(
                ExecutionResult(
                    signal_id=f"rej-{idx}",
                    pair="SOL/USDT",
                    buy_exchange="binance",
                    sell_exchange="bybit",
                    executed_buy_price=Decimal("100.00"),
                    executed_sell_price=Decimal("100.05"),
                    volume=Decimal("0"),
                    net_pnl_usdt=Decimal("0"),
                    fees_total_usdt=Decimal("0"),
                    status=ExecutionStatus.REJECTED_PRE_TRADE,
                    error_message="spread evaporated",
                    timestamp_ms=1_730_000_001_000 + idx,
                )
            )

        filtered = await repo.get_recent_trades(limit=5, status=ExecutionStatus.FULL_ARBITRAGE)
        assert [t.signal_id for t in filtered] == ["old-full-1"]

    via_admin = await fetch_recent_trades(
        db_path=db_file,
        limit=5,
        status=ExecutionStatus.FULL_ARBITRAGE,
    )
    assert [t.signal_id for t in via_admin] == ["old-full-1"]


@pytest.mark.asyncio
async def test_rest_metadata_loop_uses_monotonic_ms_and_survives_bus_error() -> None:
    """_rest_metadata_loop must execute without NameError and survive transient BusError."""
    cfg = AppConfig.from_mapping(
        {
            "exchanges": ["binance", "bybit"],
            "pairs": ["SOL/USDT"],
            "simulation": {
                "rest_metadata_sync": True,
                "rest_metadata_sync_interval_s": 60,
                "rest_rtt_probe_interval_s": 1,
            },
        }
    )
    stop_event = asyncio.Event()
    rules_published = 0
    telem_published = 0

    class DummyBus(MessageBus):
        supports_live_telemetry = True
        supports_live_wallet_metadata = True

        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$"):  # type: ignore[override]
            return
            yield  # pragma: no cover

        async def publish_exchange_rules(self, rules: list[SymbolTradingRules]) -> None:  # type: ignore[override]
            nonlocal rules_published
            rules_published += len(rules)
            raise BusError("transient redis blip")

        async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
            return {}

        async def publish_exchange_telemetry(self, telemetry: ExchangeTelemetry) -> None:
            nonlocal telem_published
            telem_published += 1
            stop_event.set()

    fake_client = AsyncMock(spec=PublicExchangeRestClient)
    fake_client.fetch_symbol_rules.return_value = (
        [SymbolTradingRules(exchange="binance", symbol="SOL/USDT")],
        {ExchangeId.BINANCE: 12},
    )
    fake_client.fetch_wallet_statuses.return_value = [
        CoinTransferRules(exchange="binance", asset="SOL", deposit_enabled=True, withdraw_enabled=True)
    ]

    async def _probe(ex: ExchangeId) -> RestTimeProbeResult:
        return RestTimeProbeResult(
            exchange=ex,
            local_send_ms=1_730_000_000_000,
            rtt_ms=18,
            server_time_ms=1_730_000_000_010,
            clock_offset_ms=1,
        )

    fake_client.probe_rest_time.side_effect = _probe

    await asyncio.wait_for(
        _rest_metadata_loop(cfg, DummyBus(), stop_event, rest_client=fake_client),
        timeout=3.0,
    )
    assert rules_published >= 1
    assert telem_published >= 1


def test_real_orderbook_fill_model_validates_min_ratio_before_min() -> None:
    """Malformed string ratios must raise ValueError cleanly in __init__ and update_parameters."""
    with pytest.raises(ValueError, match=r"Invalid decimal|Float and boolean"):
        RealOrderBookFillModel(min_top_of_book_liquidity_ratio="not-a-decimal")  # type: ignore[arg-type]

    model = RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("0.5"))
    with pytest.raises(ValueError, match=r"Invalid decimal|Float and boolean"):
        model.update_parameters(min_top_of_book_liquidity_ratio="bad")  # type: ignore[arg-type]


def test_rest_metadata_parsers_skip_malformed_symbol_entries() -> None:
    """A single malformed item in exchangeInfo/instruments-info must not drop valid symbols."""
    now_ms = 1_730_000_000_000
    binance_payload = {
        "symbols": [
            {
                "symbol": "SOLUSDT",
                "status": "TRADING",
                "quoteAssetPrecision": 8,
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "bad-decimal"},
                ],
            },
            {
                "symbol": "ARB/USDT".replace("/", ""),
                "status": "TRADING",
                "quoteAssetPrecision": 8,
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.1", "minQty": "1"},
                ],
            },
        ]
    }
    parsed_binance = PublicExchangeRestClient.parse_binance_exchange_info(
        binance_payload,
        ["SOL/USDT", "ARB/USDT"],
        updated_at_ms=now_ms,
    )
    assert [r.symbol for r in parsed_binance] == ["ARB/USDT"]

    bybit_payload = {
        "result": {
            "list": [
                {
                    "symbol": "SOLUSDT",
                    "status": "Trading",
                    "priceFilter": {"tickSize": "invalid"},
                    "lotSizeFilter": {"basePrecision": "0.01"},
                },
                {
                    "symbol": "ARBUSDT",
                    "status": "Trading",
                    "priceFilter": {"tickSize": "0.0001"},
                    "lotSizeFilter": {
                        "basePrecision": "0.01",
                        "quotePrecision": "0.0001",
                        "minOrderQty": "0.1",
                        "minOrderAmt": "5",
                    },
                },
            ]
        }
    }
    parsed_bybit = PublicExchangeRestClient.parse_bybit_instruments_info(
        bybit_payload,
        ["SOL/USDT", "ARB/USDT"],
        updated_at_ms=now_ms,
    )
    assert [r.symbol for r in parsed_bybit] == ["ARB/USDT"]


def test_market_state_and_snapshot_freshness_methods() -> None:
    """Typed is_quote_fresh_raw and instance is_quote_fresh honor raw vs clock-normalized age."""
    now_ms = 1_730_000_000_000
    skewed_quote = _sample_quote("binance", ts_ms=now_ms + 3_000)

    assert MarketState.is_quote_fresh_raw(skewed_quote, 2_000, now_ms=now_ms) is True

    state = MarketState()
    state.set_clock_offset("binance", 3_000)
    state.update_quote(skewed_quote)
    assert state.is_quote_fresh(skewed_quote, 2_000, now_ms=now_ms) is True
    assert state.snapshot().is_quote_fresh(skewed_quote, 2_000, now_ms=now_ms) is True

    stale_quote = _sample_quote("bybit", ts_ms=now_ms - 2_500)
    assert MarketState.is_quote_fresh_raw(stale_quote, 2_000, now_ms=now_ms) is False
    assert state.is_quote_fresh(stale_quote, 2_000, now_ms=now_ms) is False


def test_schedule_unwind_handles_latency_warmup_fallback() -> None:
    """ExecutionScheduler.schedule_unwind must fall back cleanly to effective_rtt_ms on warmup."""
    now_ms = 1_730_000_000_000
    live_model = HybridLatencyModel(latency_mode="live", min_live_rtt_samples=5, seed=7)
    scheduler = ExecutionScheduler(latency_model=live_model, default_taker_fee=Decimal("0.001"))

    sig = TradeSignal(
        pair="SOL/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("100.00"),
        sell_price=Decimal("100.50"),
        spread_net_pct=Decimal("0.30"),
        estimated_profit_usdt=Decimal("0.15"),
        timestamp_ms=now_ms,
    )
    ctx = DeferredUnwindContext(
        signal_id="sig-1",
        signal=sig,
        base_asset="SOL",
        quote_asset="USDT",
        unwind_exchange=ExchangeId.BINANCE,
        unwind_side=Side.SELL,
        unwind_target_vol=Decimal("0.5"),
        buy_vol=Decimal("0.5"),
        sell_vol=Decimal("0"),
        executed_buy_price=Decimal("100.00"),
        executed_sell_price=Decimal("0"),
        buy_notional=Decimal("50.00"),
        sell_notional=Decimal("0"),
        primary_fees_usdt=Decimal("0.05"),
        primary_settled_at_ms=now_ms,
    )
    pending = scheduler.schedule_unwind(
        order_id="sig-1",
        pair="SOL/USDT",
        exchange="binance",
        side=Side.SELL,
        volume=Decimal("0.5"),
        original_signal=sig,
        buy_arrival_ms=now_ms + 20,
        sell_arrival_ms=now_ms + 25,
        buy_latency_ms=20,
        sell_latency_ms=25,
        context=ctx,
        now_ms=now_ms,
    )
    assert pending.response_half_rtt_ms == 25
    assert pending.unwind_leg_latency_ms == 50
    assert pending.unwind_arrival_ms == now_ms + 25 + 25 + 50
