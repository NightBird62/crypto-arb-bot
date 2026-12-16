"""Tests for execution simulation: L2 fill impact, latency, scheduler, ledger, and PaperExecutor."""

from __future__ import annotations

from decimal import Decimal

import pytest

from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.execution.rest_simulator import (
    ExchangeRestLimitConfig,
    RestRateLimiter,
    SimulatedRestOrderClient,
)
from arb_bot.core.errors import ExchangeReadinessCode, ExecutionErrorCode, LatencyWarmupError
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    ExchangeRulesRegistry,
    SymbolTradingRules,
)
from arb_bot.core.execution_pipeline import ExecutionScheduler
from arb_bot.core.latency import ExchangeLatencyProfile, HybridLatencyModel
from arb_bot.core.market_impact import InstantTopOfBookFillModel, RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExchangeTelemetry
from arb_bot.core.portfolio import DeferredUnwindContext, PortfolioLedger
from arb_bot.core.types import ExchangeId, ExecutionStatus, FeeMode, LatencyMode, OrderType, Side
from tests.conftest import load_prod_config, make_book, make_quote, make_signal


class TestMarketImpactModels:
    def test_real_orderbook_walk_ioc_limit_and_dynamic_queue_haircut(self) -> None:
        instant = InstantTopOfBookFillModel()
        q = make_quote(bid="99.9", ask="100.0", bid_vol="2.0", ask_vol="0.5")
        instant_fill = instant.simulate_fill(Side.BUY, q, Decimal("1.0"))
        assert instant_fill.filled_volume == Decimal("1.0")
        assert instant_fill.fully_filled
        missed_limit = instant.simulate_fill(
            Side.BUY, q, Decimal("1.0"), limit_price=Decimal("99.95")
        )
        assert missed_limit.filled_volume == Decimal("0")
        assert not missed_limit.fully_filled

        model = RealOrderBookFillModel(
            top_of_book_liquidity_ratio=Decimal("0.8"),
            min_top_of_book_liquidity_ratio=Decimal("0.1"),
            queue_haircut_rate_scale=Decimal("0.05"),
        )
        # update_rate=10 -> haircut = max(0.1, 0.8 - 0.5) = 0.3
        assert model.effective_top_of_book_ratio(Decimal("10")) == Decimal("0.3")

        book = make_book(
            bids=[("99.9", "10")],
            asks=[("100.0", "2.0"), ("100.2", "3.0"), ("100.8", "5.0")],
        )
        # Level-0 effective qty with 0.3 ratio = 0.6; next level = 3.0 @ 100.2; 100.8 capped by limit_price=100.5.
        fill = model.simulate_fill_from_book(
            Side.BUY,
            book,
            Decimal("4.0"),
            limit_price=Decimal("100.5"),
            update_rate=Decimal("10"),
        )
        assert fill.filled_volume == Decimal("3.6")
        assert not fill.fully_filled
        assert fill.avg_price > Decimal("100.0")
        assert fill.slippage_bps > Decimal("0")

        model.update_parameters(top_of_book_liquidity_ratio=Decimal("0.5"))
        assert model.top_of_book_liquidity_ratio == Decimal("0.5")


class TestHybridLatencyAndScheduler:
    def test_live_mode_warmup_empirical_samples_load_and_readiness(self) -> None:
        model = HybridLatencyModel(
            default_profile=ExchangeLatencyProfile(
                base_network_rtt_ms=100,
                base_feed_delay_ms=10,
                order_processing_ms=20,
                fallback_jitter_ms=0,
            ),
            telemetry_ttl_ms=5_000,
            latency_mode=LatencyMode.LIVE,
            min_live_rtt_samples=3,
            rtt_window_size=5,
            load_processing_scale_ms=Decimal("2.0"),
            seed=42,
        )
        # Fail-closed before warmup completes.
        unready = model.is_exchange_ready(ExchangeId.BINANCE, now_ms=10_000, require_live_telemetry=True)
        assert not unready.ready
        assert unready.code is ExchangeReadinessCode.WARMUP_INCOMPLETE
        with pytest.raises(LatencyWarmupError):
            model.sample_leg_latency_ms(ExchangeId.BINANCE, now_ms=10_000)

        # Record 3 REST RTT samples (median 60ms) -> becomes ready.
        model.record_telemetry(
            ExchangeTelemetry(
                exchange=ExchangeId.BINANCE,
                network_rtt_ms=None,
                rest_rtt_ms=60,
                rest_rtt_samples=(50, 60, 70),
                healthy=True,
                updated_at_ms=10_000,
                rest_updated_at_ms=10_000,
            ),
            now_ms=10_000,
        )
        assert model.is_exchange_ready(
            ExchangeId.BINANCE, now_ms=10_500, require_live_telemetry=True, max_rtt_ms=200
        ).ready
        # 50/60/70 one-way deviations: half_rtt=30 +/- 5 + order_proc(20 + 2*5 = 30) -> [55, 65].
        lat = model.sample_leg_latency_ms(ExchangeId.BINANCE, now_ms=10_500, update_rate=Decimal("5"))
        assert 55 <= lat <= 65

        # Exceeding REST RTT trips readiness; once samples age out, LIVE warm-up is incomplete.
        assert (
            model.is_exchange_ready(ExchangeId.BINANCE, now_ms=10_500, max_rtt_ms=40).code
            is ExchangeReadinessCode.REST_RTT_EXCEEDED
        )
        assert (
            model.is_exchange_ready(ExchangeId.BINANCE, now_ms=20_000, require_live_telemetry=True).code
            is ExchangeReadinessCode.WARMUP_INCOMPLETE
        )

        # In HYBRID mode without REST samples, expired WS telemetry triggers TELEMETRY_STALE.
        hybrid = HybridLatencyModel(
            telemetry_ttl_ms=5_000,
            latency_mode=LatencyMode.HYBRID,
        )
        hybrid.record_measurement(ExchangeId.BINANCE, network_rtt_ms=30, timestamp_ms=10_000, healthy=True)
        assert (
            hybrid.is_exchange_ready(ExchangeId.BINANCE, now_ms=20_000, require_live_telemetry=True).code
            is ExchangeReadinessCode.TELEMETRY_STALE
        )

    def test_static_hybrid_and_scheduler_delayed_unwind(self) -> None:
        static_model = HybridLatencyModel(
            default_profile=ExchangeLatencyProfile(
                base_network_rtt_ms=80,
                base_feed_delay_ms=10,
                order_processing_ms=15,
                fallback_jitter_ms=0,
            ),
            latency_mode=LatencyMode.STATIC,
        )
        assert static_model.sample_leg_latency_ms(ExchangeId.BINANCE, now_ms=1000) == 55

        state = MarketState()
        state.update_quote(make_quote(ExchangeId.BINANCE, bid="100.0", ask="100.1", ts_ms=1000))
        state.update_quote(make_quote(ExchangeId.BYBIT, bid="100.8", ask="100.9", ts_ms=1000))
        state.update_orderbook(make_book(ExchangeId.BINANCE, ts_ms=1000))
        state.update_orderbook(make_book(ExchangeId.BYBIT, ts_ms=1000))

        scheduler = ExecutionScheduler(
            static_model,
            max_pending_orders=1,
            trade_size_usdt=Decimal("25"),
            market_state=state,
        )
        sig = make_signal(buy_price="100.1", sell_price="100.8", ts_ms=1000)
        pending = scheduler.submit(sig, now_ms=1000)
        assert pending is not None
        assert pending.buy_arrival_ms == 1055
        assert scheduler.has_pending_for_pair("SOL/USDT")
        assert scheduler.submit(sig, now_ms=1010) is None  # active pair / queue capacity

        assert scheduler.capture_and_pop_due(1030, state) == []
        # Update market quotes before arrival to simulate real in-flight movement.
        state.update_quote(make_quote(ExchangeId.BINANCE, bid="100.0", ask="100.2", ts_ms=1055))
        settled = scheduler.capture_and_pop_due(1055, state)
        assert len(settled) == 1
        assert settled[0].buy_quote is not None
        assert settled[0].buy_quote.ask_price == Decimal("100.2")
        assert not scheduler.has_pending_for_pair("SOL/USDT")


class TestPaperExecutorAndPortfolio:
    def test_simulated_rest_rate_limiter_faults_and_504_reconciliation(self) -> None:
        limiter = RestRateLimiter(
            limits={ExchangeId.BINANCE: ExchangeRestLimitConfig(max_orders=1, window_ms=1000)}
        )
        assert limiter.try_acquire(ExchangeId.BINANCE, 1000) == (True, None)
        ok, err = limiter.try_acquire(ExchangeId.BINANCE, 1500)
        assert not ok and err is not None
        assert limiter.try_acquire(ExchangeId.BINANCE, 2001) == (True, None)

        timeout_client = SimulatedRestOrderClient(
            order_type=OrderType.LIMIT_IOC,
            timeout_bps=10_000,
            timeout_fill_prob_bps=10_000,
            seed=1,
        )
        ack = timeout_client.dispatch_shadow_order(
            exchange=ExchangeId.BINANCE,
            pair="SOL/USDT",
            side=Side.BUY,
            qty=Decimal("0.25"),
            price=Decimal("100.0"),
            now_ms=3000,
        )
        assert not ack.accepted and ack.http_status == 504 and ack.ambiguous_fill
        assert timeout_client.reconcile_ambiguous_order(ack) is True

    async def test_bidirectional_fill_fee_modes_rules_and_one_leg_unwind(self) -> None:
        rules = ExchangeRulesRegistry()
        for ex in (ExchangeId.BINANCE, ExchangeId.BYBIT):
            rules.update_symbol_rules(
                SymbolTradingRules(
                    exchange=ex,
                    symbol="SOL/USDT",
                    tick_size=Decimal("0.01"),
                    step_size=Decimal("0.01"),
                    min_qty=Decimal("0.01"),
                    min_notional=Decimal("5"),
                )
            )

        executor = PaperExecutor(
            trade_size_usdt="25",
            initial_usdt_balance="1000",
            initial_crypto_balance="10",
            default_taker_fee="0.001",
            exchanges=(ExchangeId.BINANCE, ExchangeId.BYBIT),
            pairs=("SOL/USDT",),
            rules_registry=rules,
            order_type=OrderType.LIMIT_IOC,
            ioc_slippage_bps="10",
            fee_currency_mode=FeeMode.BASE_ON_BUY,
            unwind_one_leg=True,
        )
        sig_rev = make_signal(
            pair="SOL/USDT",
            buy_exchange=ExchangeId.BYBIT,
            sell_exchange=ExchangeId.BINANCE,
            buy_price="100.0",
            sell_price="101.0",
            ts_ms=5000,
        )
        buy_book = make_book(ExchangeId.BYBIT, "SOL/USDT", bids=[("99.9", "10")], asks=[("100.0", "10")], ts_ms=5000)
        sell_book = make_book(
            ExchangeId.BINANCE, "SOL/USDT", bids=[("101.0", "10")], asks=[("101.1", "10")], ts_ms=5000
        )
        res = await executor.execute_arbitrage(sig_rev, buy_book=buy_book, sell_book=sell_book, now_ms=5000)
        assert res.status is ExecutionStatus.FULL_ARBITRAGE
        assert res.success
        assert res.buy_exchange is ExchangeId.BYBIT
        assert res.net_pnl_usdt > Decimal("0")
        # BASE_ON_BUY means buy exchange deducted buy_fee from SOL rather than USDT.
        assert executor.get_balance(ExchangeId.BYBIT, "SOL") < Decimal("10.25")
        assert executor.get_balance(ExchangeId.BYBIT, "SOL") == Decimal("10.24975")

        # Force asymmetric fill (buy fills, sell fails IOC limit) -> deferred unwind & completion.
        thin_sell_book = make_book(
            ExchangeId.BINANCE, "SOL/USDT", bids=[("98.0", "10")], asks=[("101.1", "10")], ts_ms=6000
        )
        ctx = await executor.execute_primary_legs(
            sig_rev,
            buy_book=buy_book,
            sell_book=thin_sell_book,
            now_ms=6000,
            defer_one_leg_unwind=True,
        )
        assert isinstance(ctx, DeferredUnwindContext)
        unwind_res, _consumed = executor.complete_deferred_unwind(
            ctx,
            unwind_book=make_book(
                ExchangeId.BYBIT, "SOL/USDT", bids=[("99.5", "10")], asks=[("99.6", "10")], ts_ms=6100
            ),
            now_ms=6100,
        )
        assert unwind_res.status is ExecutionStatus.ONE_LEG_UNWOUND
        assert not unwind_res.success
        assert unwind_res.error_code == ExecutionErrorCode.ONE_LEG_MARKET_UNWIND

    def test_from_config_lazy_seeding_rebalance_fees_and_mtm_valuation(self) -> None:
        cfg = load_prod_config()
        rules = ExchangeRulesRegistry()
        rules.replace_withdrawal_fee_overrides(cfg.simulation.withdrawal_fee_overrides)
        for pair in cfg.pairs:
            base = pair.split("/")[0]
            for ex in (ExchangeId.BINANCE, ExchangeId.BYBIT):
                rules.update_wallet_rules(
                    CoinTransferRules(
                        exchange=ex,
                        asset=base,
                        networks=(CoinNetworkInfo(base, withdraw_fee=Decimal("0.01")),),
                    )
                )
        executor = PaperExecutor.from_config(cfg, rules_registry=rules)
        for pair in cfg.pairs:
            executor.seed_pair_from_quote(make_quote(ExchangeId.BINANCE, pair, "10", "10.05"))
        snap = executor.get_balances_snapshot()
        assert snap is not None
        total_usdt = executor.get_balance(ExchangeId.BINANCE, "USDT") + executor.get_balance(ExchangeId.BYBIT, "USDT")
        assert total_usdt == Decimal("2000.0")

        # Direct PortfolioLedger test for delayed auto-rebalance and valuation conservation.
        ledger = PortfolioLedger(
            initial_usdt_balance="100",
            initial_crypto_balance="0",
            auto_rebalance=True,
            rebalance_delay_ms=1000,
            rebalance_fee_pct="0.001",
            exchanges=(ExchangeId.BINANCE, ExchangeId.BYBIT),
            pairs=("SOL/USDT",),
        )
        res_bal = ledger.ensure_funds_or_rebalance(
            buy_exchange=ExchangeId.BINANCE,
            sell_exchange=ExchangeId.BYBIT,
            base_asset="SOL",
            quote_asset="USDT",
            required_quote_on_buy=Decimal("150"),
            required_base_on_sell=Decimal("0"),
            now_ms=1000,
        )
        # Neither side has enough single-exchange balance without transferring (total 200 USDT > 150 USDT).
        assert not res_bal.ok
        assert ledger.pending_transfers_count == 1
        assert len(ledger.process_pending_transfers(1500)) == 0
        assert len(ledger.process_pending_transfers(2000)) == 1
        fees = ledger.pop_settled_rebalance_fees()
        assert len(fees) == 1 and fees[0].fee_amount > Decimal("0")

        state = MarketState()
        state.update_quote(make_quote(ExchangeId.BINANCE, "SOL/USDT", "100", "100.1", ts_ms=2000))
        valuation = ledger.compute_portfolio_valuation(state.snapshot(), now_ms=2000)
        assert valuation.total_equity_usdt < valuation.initial_equity_usdt  # rebalance fee deducted
