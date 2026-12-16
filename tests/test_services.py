"""Service tests: TelemetrySync, Ingestor, Engine pipeline, and Admin CLI."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path
from typing import Any

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.config import AppConfig
from arb_bot.core.cooldown import TradeCooldownTracker
from arb_bot.core.exchange_rules import CoinNetworkInfo, CoinTransferRules, ExchangeRulesRegistry, SymbolTradingRules
from arb_bot.core.interfaces import ExchangeFeed
from arb_bot.core.latency import ExchangeLatencyProfile, HybridLatencyModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExchangeTelemetry, ExecutionResult, OrderBookSnapshot, Quote
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ExchangeId, ExecutionStatus, LatencyMode
from arb_bot.services import admin, engine, ingestor
from arb_bot.services.telemetry_sync import (
    TelemetrySyncService,
    merge_exchange_telemetry,
    publish_merged_telemetry,
)
from tests.conftest import InMemoryBus, InMemoryRepo, load_prod_config, make_book, make_quote


class _FakeFeed(ExchangeFeed):
    def __init__(self, quotes: list[Quote], books: dict[tuple[str], OrderBookSnapshot]) -> None:
        self._quotes = quotes
        self._books = books
        self.connected = False
        self.disconnected = False

    async def connect(self) -> None:
        self.connected = True

    async def disconnect(self) -> None:
        self.disconnected = True

    async def stream_quotes(self) -> AsyncIterator[Quote]:
        for quote in self._quotes:
            yield quote

    def is_healthy(self) -> bool:
        return True

    def get_latest_orderbook(self, symbol: str) -> OrderBookSnapshot | None:
        return self._books.get((symbol,))

    def get_latency_metrics(self) -> ExchangeTelemetry | None:
        return ExchangeTelemetry(
            exchange=ExchangeId.BINANCE,
            network_rtt_ms=25,
            healthy=True,
            updated_at_ms=10_000,
        )


class TestTelemetrySyncAndIngestor:
    async def test_telemetry_merge_and_sync_updates_latency_and_clock_offsets(self) -> None:
        ws_tel = ExchangeTelemetry(
            exchange=ExchangeId.BINANCE, network_rtt_ms=30, healthy=True, updated_at_ms=10_000
        )
        rest_tel = ExchangeTelemetry(
            exchange=ExchangeId.BINANCE,
            network_rtt_ms=None,
            rest_rtt_ms=42,
            rest_rtt_samples=(40, 42, 44),
            clock_offset_ms=150,
            healthy=True,
            updated_at_ms=10_100,
            rest_updated_at_ms=10_100,
        )
        merged = merge_exchange_telemetry(ws_tel, rest_tel)
        assert merged is not None
        assert merged.network_rtt_ms == 30
        assert merged.rest_rtt_ms == 42
        assert merged.clock_offset_ms == 150

        bus = InMemoryBus()
        await publish_merged_telemetry(bus, ws_telemetry=ws_tel, rest_telemetry=rest_tel)
        state = MarketState()
        rules = ExchangeRulesRegistry()
        await bus.publish_exchange_rules(
            [SymbolTradingRules(exchange=ExchangeId.BINANCE, symbol="SOL/USDT")]
        )
        await bus.publish_wallet_statuses(
            [CoinTransferRules(exchange=ExchangeId.BINANCE, asset="SOL", networks=(CoinNetworkInfo("SOL"),))]
        )
        latency_model = HybridLatencyModel(
            default_profile=ExchangeLatencyProfile(),
            latency_mode=LatencyMode.LIVE,
            min_live_rtt_samples=3,
        )
        mono_ms = [1000]
        sync_svc = TelemetrySyncService(
            bus=bus,
            market_state=state,
            latency_model=latency_model,
            rules_registry=rules,
            telemetry_sync_interval_ms=100,
            monotonic_ms_fn=lambda: mono_ms[0],
        )
        await sync_svc.sync(10_200, force=True)
        assert state.get_clock_offset(ExchangeId.BINANCE) == 150
        assert latency_model.is_exchange_ready(ExchangeId.BINANCE, now_ms=10_200, require_live_telemetry=True).ready
        assert rules.get_symbol_rules(ExchangeId.BINANCE, "SOL/USDT") is not None
        assert rules.get_wallet_rules(ExchangeId.BINANCE, "SOL") is not None

    async def test_build_feeds_and_pump_feed_publishes_quotes(self) -> None:
        cfg = load_prod_config()
        feeds = ingestor.build_feeds(cfg)
        assert len(feeds) == 2

        q = make_quote(ExchangeId.BINANCE, "SOL/USDT", "100.0", "100.1", ts_ms=10_000)
        b = make_book(ExchangeId.BINANCE, "SOL/USDT", ts_ms=10_000)
        feed = _FakeFeed([q], {("SOL/USDT",): b})
        bus = InMemoryBus()
        stop_event = asyncio.Event()

        async def _stop_soon() -> None:
            await asyncio.sleep(0.02)
            stop_event.set()

        await asyncio.gather(
            ingestor._pump_feed(feed, bus, stop_event),
            _stop_soon(),
        )
        assert feed.disconnected
        assert bus.quotes == [q]
        assert bus.orderbooks == [b]


class TestEnginePipeline:
    async def test_process_quote_gates_cooldown_and_executes_trade(self) -> None:
        cfg = AppConfig.from_mapping(
            {
                "exchanges": ["binance", "bybit"],
                "pairs": ["SOL/USDT"],
                "risk": {
                    "min_spread_pct": "0.02",
                    "min_profit_threshold_usdt": "0.002",
                    "default_trade_size_usdt": "25",
                    "max_quote_age_ms": 5000,
                    "pair_cooldown_ms": 1000,
                },
                "paper": {
                    "initial_usdt_balance": "1000",
                    "initial_crypto_balance": "10",
                },
                "simulation": {
                    "enabled": False,
                    "require_open_transfers": False,
                    "require_healthy_feeds": False,
                    "latency_mode": "static",
                },
            }
        )
        state = MarketState()
        strategy = ArbitrageStrategy(
            min_spread_pct="0.02",
            max_quote_age_ms=5000,
            trade_size_usdt="25",
            min_profit_threshold_usdt="0.002",
        )
        risk = RiskManager(
            min_spread_pct="0.02",
            max_trades_per_min=10,
            trade_size_usdt="25",
            min_profit_threshold_usdt="0.002",
        )
        executor = PaperExecutor.from_config(cfg)
        repo = InMemoryRepo()
        cooldown = TradeCooldownTracker(pair_cooldown_ms=1000)
        ctx = engine.QuoteProcessingContext(
            market_state=state,
            strategy=strategy,
            risk_manager=risk,
            executor=executor,
            repository=repo,
            cooldown_tracker=cooldown,
            simulation_config=cfg.simulation,
            require_open_transfers=False,
            require_known_wallets=False,
            require_live_feed_health=False,
        )
        q1 = make_quote(ExchangeId.BINANCE, "SOL/USDT", "99.9", "100.0", ask_vol="5", ts_ms=10_000)
        assert await engine.process_quote(q1, ctx, now_ms=10_000) is None

        q2 = make_quote(ExchangeId.BYBIT, "SOL/USDT", "100.8", "100.9", bid_vol="5", ts_ms=10_000)
        res = await engine.process_quote(q2, ctx, now_ms=10_000)
        assert res is not None and res.success and len(repo.trades) == 1

        # Second quote immediately after hits pair cooldown -> skipped.
        assert await engine.process_quote(q2, ctx, now_ms=10_200) is None

    async def test_run_engine_end_to_end_persists_trades_and_mtm_snapshot(
        self, tmp_path: Path
    ) -> None:
        cfg = AppConfig.from_mapping(
            {
                "exchanges": ["binance", "bybit"],
                "pairs": ["SOL/USDT"],
                "risk": {
                    "min_spread_pct": "0.02",
                    "min_profit_threshold_usdt": "0.002",
                    "default_trade_size_usdt": "25",
                    "max_quote_age_ms": 60_000,
                },
                "paper": {
                    "initial_usdt_balance": "1000",
                    "initial_crypto_balance": "10",
                },
                "simulation": {
                    "enabled": True,
                    "latency_mode": "static",
                    "require_open_transfers": False,
                    "require_healthy_feeds": False,
                    "enforce_exchange_rules": False,
                    "mtm_snapshot_interval_sec": 60,
                    "exchanges": {
                        "binance": {"base_network_rtt_ms": 0, "order_processing_ms": 0, "fallback_jitter_ms": 0},
                        "bybit": {"base_network_rtt_ms": 0, "order_processing_ms": 0, "fallback_jitter_ms": 0},
                    },
                },
                "storage": {"db_path": str(tmp_path / "engine.db")},
            }
        )
        bus = InMemoryBus()
        repo = SqliteRepository(tmp_path / "engine.db")
        executor = PaperExecutor.from_config(cfg)
        stop_event = asyncio.Event()

        now_ts = clock_now_ms()
        q_bin = make_quote(ExchangeId.BINANCE, "SOL/USDT", "99.9", "100.0", ask_vol="5", ts_ms=now_ts)
        b_bin = make_book(ExchangeId.BINANCE, "SOL/USDT", bids=[("99.9", "5")], asks=[("100.0", "5")], ts_ms=now_ts)
        q_byb = make_quote(ExchangeId.BYBIT, "SOL/USDT", "100.8", "100.9", bid_vol="5", ts_ms=now_ts)
        b_byb = make_book(ExchangeId.BYBIT, "SOL/USDT", bids=[("100.8", "5")], asks=[("100.9", "5")], ts_ms=now_ts)

        async def _producer() -> None:
            await asyncio.sleep(0.02)
            await bus.publish_quote(q_bin, orderbook=b_bin)
            await bus.publish_quote(q_byb, orderbook=b_byb)
            for _ in range(40):
                if await repo.get_recent_trades(10):
                    break
                await asyncio.sleep(0.02)
            stop_event.set()

        await asyncio.gather(
            engine.run_engine(cfg, redis_bus=bus, executor=executor, repository=repo, stop_event=stop_event),
            _producer(),
        )

        # Open a fresh reader connection to verify SQLite persistence and MTM valuation cleanly.
        state = MarketState()
        state.update_quote(q_bin)
        state.update_quote(q_byb)
        valuation = executor.compute_portfolio_valuation(state.snapshot(), now_ms=now_ts)
        assert valuation is not None and valuation.total_equity_usdt > Decimal("0")

        reader = SqliteRepository(tmp_path / "engine.db")
        await reader.initialize()
        try:
            trades = await reader.get_recent_trades(10)
            assert len(trades) >= 1 and trades[0].success
        finally:
            await reader.close()


class TestAdminCommands:
    async def test_profits_trades_reset_and_inspect_snapshot(self, tmp_path: Path) -> None:
        db_file = tmp_path / "admin.db"
        repo = SqliteRepository(db_file)
        await repo.initialize()
        await repo.save_trade(
            ExecutionResult(
                signal_id="sig-a",
                pair="SOL/USDT",
                buy_exchange=ExchangeId.BINANCE,
                sell_exchange=ExchangeId.BYBIT,
                executed_buy_price=Decimal("100"),
                executed_sell_price=Decimal("100.6"),
                volume=Decimal("0.25"),
                net_pnl_usdt=Decimal("0.10"),
                fees_total_usdt=Decimal("0.05"),
                status=ExecutionStatus.FULL_ARBITRAGE,
                timestamp_ms=5000,
            )
        )
        summary = await admin.calculate_profits(repository=repo)
        assert summary.total_net_pnl_usdt == Decimal("0.10")
        assert "Realized Arb PnL" in admin.format_profit_report(summary)

        recent = await admin.fetch_recent_trades(
            limit=5, status=ExecutionStatus.FULL_ARBITRAGE, repository=repo
        )
        assert len(recent) == 1
        assert "SOL/USDT" in admin.format_trades_report(recent)

        bus = InMemoryBus()
        await bus.publish_quote(make_quote())
        reset_res: dict[str, Any] = await admin.reset_program(repository=repo, bus=bus, clear_redis=True)
        assert reset_res["deleted_trades"] == 1
        assert reset_res["redis_cleared"] is True
        await repo.close()
