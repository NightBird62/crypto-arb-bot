"""Dependency wiring builders and OS signal registration helpers for services."""

import asyncio
import signal
from collections.abc import Callable, Sequence
from types import FrameType

from loguru import logger

from arb_bot.adapters.execution.rest_simulator import (
    ExchangeRestLimitConfig,
    RestRateLimiter,
    SimulatedRestOrderClient,
)
from arb_bot.core.config import AppConfig
from arb_bot.core.exchange_rules import (
    ExchangeRulesRegistry,
    parse_wallet_overrides_mapping,
)
from arb_bot.core.interfaces import OrderBookFillModel
from arb_bot.core.latency import (
    ExchangeLatencyProfile,
    HybridLatencyModel,
    LatencyModel,
)
from arb_bot.core.market_impact import (
    DepthAwareSlippageFillModel,
    InstantTopOfBookFillModel,
    RealOrderBookFillModel,
)
from arb_bot.core.types import ExchangeId


def _build_latency_profiles(config: AppConfig) -> dict[ExchangeId, ExchangeLatencyProfile]:
    """Build per-exchange synthetic latency profiles from configuration."""
    return {
        ex_id: ExchangeLatencyProfile(
            base_network_rtt_ms=prof.base_network_rtt_ms,
            base_feed_delay_ms=prof.base_feed_delay_ms,
            order_processing_ms=prof.order_processing_ms,
            fallback_jitter_ms=prof.fallback_jitter_ms,
            base_order_processing_ms=prof.base_order_processing_ms,
        )
        for ex_id, prof in config.simulation.exchanges.items()
    }


def _build_simulation_components(
    config: AppConfig,
) -> tuple[LatencyModel | None, OrderBookFillModel, bool]:
    """Construct latency and order-book fill models for simulation or idealized mode."""
    sim = config.simulation
    if not sim.enabled:
        return None, InstantTopOfBookFillModel(), False

    profiles = _build_latency_profiles(config)
    latency_model = HybridLatencyModel(
        profiles=profiles,
        telemetry_ttl_ms=sim.telemetry_ttl_ms,
        seed=sim.seed,
        latency_mode=sim.latency_mode,
        min_live_rtt_samples=sim.min_live_rtt_samples,
        rtt_window_size=sim.rtt_window_size,
        load_processing_scale_ms=sim.load_processing_scale_ms,
    )
    fill_model: OrderBookFillModel = (
        RealOrderBookFillModel(
            top_of_book_liquidity_ratio=sim.top_of_book_liquidity_ratio,
            min_top_of_book_liquidity_ratio=sim.min_top_of_book_liquidity_ratio,
            queue_haircut_rate_scale=sim.queue_haircut_rate_scale,
        )
        if sim.use_l2_orderbook
        else DepthAwareSlippageFillModel(
            level_step_bps=sim.book_level_step_bps,
            partial_fill_only=sim.partial_fill_only,
            max_depth_multiplier=sim.max_depth_multiplier,
        )
    )
    return latency_model, fill_model, True


def build_populated_rules_registry(config: AppConfig) -> ExchangeRulesRegistry:
    """Instantiate an ExchangeRulesRegistry populated with configured wallet and fee overrides."""
    sim = config.simulation
    _, _, effective_block_suspended = config.resolve_transfer_flags()
    registry = ExchangeRulesRegistry(
        assume_withdraw_matches_deposit_when_unknown=sim.assume_withdraw_matches_deposit_when_unknown,
        default_exchange_withdraw_processing_ms=sim.withdraw_processing_ms,
        block_on_suspended_transfers=effective_block_suspended,
    )
    registry.replace_wallet_overrides(parse_wallet_overrides_mapping(sim.wallet_overrides_raw))
    registry.replace_withdrawal_fee_overrides(sim.withdrawal_fee_overrides)
    return registry


def _build_rules_registry(config: AppConfig) -> ExchangeRulesRegistry | None:
    """Build ExchangeRulesRegistry when `enforce_exchange_rules` is enabled."""
    if not config.simulation.enforce_exchange_rules:
        return None
    return build_populated_rules_registry(config)


def register_shutdown_signals(
    loop: asyncio.AbstractEventLoop,
    on_shutdown: Callable[[signal.Signals], None],
    *,
    signals: Sequence[signal.Signals] = (signal.SIGINT, signal.SIGTERM),
) -> None:
    """Register async event-loop signal handlers with cross-platform `signal.signal` fallback."""

    def _make_sync_handler(
        bound_sig: signal.Signals,
    ) -> Callable[[int, FrameType | None], None]:
        def _handler(_signum: int, _frame: FrameType | None) -> None:
            loop.call_soon_threadsafe(on_shutdown, bound_sig)

        return _handler

    for sig in signals:
        try:
            loop.add_signal_handler(sig, on_shutdown, sig)
        except NotImplementedError:
            try:
                signal.signal(sig, _make_sync_handler(sig))
            except (ValueError, OSError):
                logger.warning("Signal handler registration not supported for {}", sig.name)


def _build_rest_simulator(
    config: AppConfig,
    rules_registry: ExchangeRulesRegistry | None,
) -> tuple[SimulatedRestOrderClient | None, RestRateLimiter | None]:
    """Build simulated REST rate limiter and order acknowledgement client."""
    sim = config.simulation
    if not sim.enabled or not sim.rest_simulation_enabled:
        return None, None

    limits: dict[ExchangeId, ExchangeRestLimitConfig] = {
        ExchangeId.BINANCE: ExchangeRestLimitConfig(max_orders=50, window_ms=10_000),
        ExchangeId.BYBIT: ExchangeRestLimitConfig(max_orders=100, window_ms=5_000),
    }
    for ex_id, prof in sim.exchanges.items():
        limits[ex_id] = ExchangeRestLimitConfig(
            max_orders=prof.rest_max_orders,
            window_ms=prof.rest_window_ms,
        )
    rate_limiter = RestRateLimiter(limits=limits)
    rest_client = SimulatedRestOrderClient(
        rules_registry=rules_registry,
        rate_limiter=rate_limiter,
        order_type=sim.order_type,
        transient_5xx_bps=sim.rest_transient_5xx_bps,
        timeout_bps=sim.rest_timeout_bps,
        timeout_fill_prob_bps=sim.rest_timeout_fill_prob_bps,
        seed=sim.seed,
    )
    return rest_client, rate_limiter
