"""Arbitrage Engine service entry point and modular EngineRuntime."""

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
import os
from pathlib import Path
import signal
import sys
import time
from typing import Any

from loguru import logger
from redis.exceptions import RedisError

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.config_loader import load_app_config, load_raw_config
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.execution.rest_simulator import (
    ExchangeRestLimitConfig,
    RestRateLimiter,
    SimulatedRestOrderClient,
)
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import DomainError, ExecutionErrorCode
from arb_bot.core.exchange_rules import (
    ExchangeRulesRegistry,
    parse_wallet_overrides_mapping,
)
from arb_bot.core.execution_pipeline import (
    ExecutionScheduler,
    SettledArbitrageOrder,
    SettledUnwindOrder,
)
from arb_bot.core.interfaces import (
    ExecutionEngine,
    MessageBus,
    OrderBookFillModel,
    TradeRepository,
)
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
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import (
    ExecutionResult,
    OrderBookSnapshot,
    PortfolioSnapshot,
    Quote,
    TradeSignal,
)
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import HUNDRED, ZERO, ExchangeId, ExecutionStatus
from arb_bot.services.telemetry_sync import TelemetrySyncService

# Re-exported for backwards-compatible imports in existing test suites/CLIs
load_config = load_raw_config

_ENGINE_ERRORS = (OSError, TimeoutError, RedisError, DomainError, ValueError, RuntimeError)


@dataclass(frozen=True, slots=True)
class _LastTradeRecord:
    buy_exchange: ExchangeId
    sell_exchange: ExchangeId
    buy_price: Decimal
    sell_price: Decimal
    timestamp_ms: int


class TradeCooldownTracker:
    """Prevents duplicate-quote trade storms and failing-route DB/log flooding."""

    def __init__(
        self,
        *,
        pair_cooldown_ms: int = 0,
        same_quote_cooldown_ms: int = 0,
        failure_cooldown_ms: int = 0,
    ) -> None:
        if pair_cooldown_ms < 0 or same_quote_cooldown_ms < 0 or failure_cooldown_ms < 0:
            raise ValueError("Cooldown intervals must be non-negative.")
        self._pair_cooldown_ms = pair_cooldown_ms
        self._same_quote_cooldown_ms = same_quote_cooldown_ms
        self._failure_cooldown_ms = failure_cooldown_ms
        self._last_success_by_pair: dict[str, _LastTradeRecord] = {}
        self._last_failure_by_route: dict[tuple[str, ExchangeId, ExchangeId], int] = {}

    def is_in_cooldown(self, signal: TradeSignal, now_ms: int | None = None) -> bool:
        """Return True if `signal` should be suppressed due to per-pair/quote/failure cooldown."""
        ts_ms = now_ms if now_ms is not None else (time.time_ns() // 1_000_000)

        if self._failure_cooldown_ms > 0:
            route_key = (signal.pair, signal.buy_exchange, signal.sell_exchange)
            last_fail_ms = self._last_failure_by_route.get(route_key)
            if last_fail_ms is not None and (ts_ms - last_fail_ms) < self._failure_cooldown_ms:
                return True

        last_ok = self._last_success_by_pair.get(signal.pair)
        if last_ok is None:
            return False

        elapsed_ms = ts_ms - last_ok.timestamp_ms
        if self._pair_cooldown_ms > 0 and elapsed_ms < self._pair_cooldown_ms:
            return True

        same_route_and_standing_leg = (
            last_ok.buy_exchange == signal.buy_exchange
            and last_ok.sell_exchange == signal.sell_exchange
            and (
                last_ok.buy_price == signal.buy_price
                or last_ok.sell_price == signal.sell_price
            )
        )
        if (
            self._same_quote_cooldown_ms > 0
            and same_route_and_standing_leg
            and elapsed_ms < self._same_quote_cooldown_ms
        ):
            return True

        return False

    def record_success(self, signal: TradeSignal, timestamp_ms: int | None = None) -> None:
        """Record a successful trade for pair/same-quote cooldown tracking."""
        ts_ms = timestamp_ms if timestamp_ms is not None else (time.time_ns() // 1_000_000)
        self._last_success_by_pair[signal.pair] = _LastTradeRecord(
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            buy_price=signal.buy_price,
            sell_price=signal.sell_price,
            timestamp_ms=ts_ms,
        )
        self._last_failure_by_route.pop(
            (signal.pair, signal.buy_exchange, signal.sell_exchange),
            None,
        )

    def record_failure(self, signal: TradeSignal, timestamp_ms: int | None = None) -> None:
        """Record a failed execution attempt for route failure cooldown tracking."""
        ts_ms = timestamp_ms if timestamp_ms is not None else (time.time_ns() // 1_000_000)
        self._last_failure_by_route[(signal.pair, signal.buy_exchange, signal.sell_exchange)] = ts_ms

    def reset(self) -> None:
        """Clear all recorded cooldown state."""
        self._last_success_by_pair.clear()
        self._last_failure_by_route.clear()

    def update_intervals(
        self,
        *,
        pair_cooldown_ms: int | None = None,
        same_quote_cooldown_ms: int | None = None,
        failure_cooldown_ms: int | None = None,
    ) -> None:
        """Dynamically update cooldown intervals during live configuration reload."""
        if pair_cooldown_ms is not None:
            if pair_cooldown_ms < 0:
                raise ValueError("pair_cooldown_ms must be non-negative.")
            self._pair_cooldown_ms = pair_cooldown_ms
        if same_quote_cooldown_ms is not None:
            if same_quote_cooldown_ms < 0:
                raise ValueError("same_quote_cooldown_ms must be non-negative.")
            self._same_quote_cooldown_ms = same_quote_cooldown_ms
        if failure_cooldown_ms is not None:
            if failure_cooldown_ms < 0:
                raise ValueError("failure_cooldown_ms must be non-negative.")
            self._failure_cooldown_ms = failure_cooldown_ms


def _format_spread_summary(
    market_state: MarketState,
    strategy: ArbitrageStrategy,
    pairs: Sequence[str],
    exchanges: Sequence[ExchangeId],
    *,
    rules_registry: ExchangeRulesRegistry | None = None,
    enforce_transfers: bool = False,
    require_known_wallets: bool = False,
) -> str:
    """Build a concise per-pair best net spread summary using exact Decimal math."""
    if len(exchanges) < 2:
        return "no-exchanges"
    parts: list[str] = []
    for pair in pairs:
        pair_quotes = market_state.get_pair_quotes(pair)
        if len(pair_quotes) < 2:
            have = ",".join(sorted(ex.value for ex in pair_quotes)) or "none"
            parts.append(f"{pair}:waiting({have})")
            continue
        best_net_pct: Decimal | None = None
        best_route = ""
        best_buy_ex: ExchangeId | None = None
        best_sell_ex: ExchangeId | None = None
        for buy_ex in exchanges:
            bq = pair_quotes.get(buy_ex)
            if bq is None or bq.ask_price <= ZERO:
                continue
            for sell_ex in exchanges:
                if sell_ex == buy_ex:
                    continue
                sq = pair_quotes.get(sell_ex)
                if sq is None or sq.bid_price <= ZERO:
                    continue
                net_pct = (
                    strategy.calculate_net_spread(
                        ask_a=bq.ask_price,
                        bid_b=sq.bid_price,
                        taker_fee_a=strategy.get_taker_fee(buy_ex),
                        taker_fee_b=strategy.get_taker_fee(sell_ex),
                    )
                    * HUNDRED
                )
                if best_net_pct is None or net_pct > best_net_pct:
                    best_net_pct = net_pct
                    best_route = f"{buy_ex}->{sell_ex}"
                    best_buy_ex = buy_ex
                    best_sell_ex = sell_ex
        if best_net_pct is not None:
            blocked_tag = ""
            if (
                enforce_transfers
                and rules_registry is not None
                and best_buy_ex is not None
                and best_sell_ex is not None
            ):
                xfer_res = rules_registry.is_pair_transferable(
                    pair=pair,
                    buy_exchange=best_buy_ex,
                    sell_exchange=best_sell_ex,
                    require_known_wallets=require_known_wallets,
                )
                if not xfer_res.allowed:
                    blocked_tag = "[BLOCKED]"
            parts.append(f"{pair}:{best_route}={best_net_pct:.4f}%{blocked_tag}")
    return " | ".join(parts) if parts else "empty"


def _build_latency_profiles(config: AppConfig) -> dict[ExchangeId, ExchangeLatencyProfile]:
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


def _build_rules_registry(config: AppConfig) -> ExchangeRulesRegistry | None:
    sim = config.simulation
    if not sim.enforce_exchange_rules:
        return None

    _, _, effective_block_suspended = config.resolve_transfer_flags()
    registry = ExchangeRulesRegistry(
        assume_withdraw_matches_deposit_when_unknown=sim.assume_withdraw_matches_deposit_when_unknown,
        default_exchange_withdraw_processing_ms=sim.withdraw_processing_ms,
        block_on_suspended_transfers=effective_block_suspended,
    )
    registry.replace_wallet_overrides(parse_wallet_overrides_mapping(sim.wallet_overrides_raw))
    registry.replace_withdrawal_fee_overrides(sim.withdrawal_fee_overrides)
    return registry


def _build_rest_simulator(
    config: AppConfig,
    rules_registry: ExchangeRulesRegistry | None,
) -> tuple[SimulatedRestOrderClient | None, RestRateLimiter | None]:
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


def _check_route_feeds_ready(
    signal: TradeSignal,
    *,
    latency_model: LatencyModel | None,
    require_live_telemetry: bool,
    max_ws_rtt_ms: int | None,
    now_ms: int,
) -> tuple[bool, str | None]:
    if latency_model is None:
        return True, None
    for ex in (signal.buy_exchange, signal.sell_exchange):
        res = latency_model.is_exchange_ready(
            ex,
            now_ms=now_ms,
            require_live_telemetry=require_live_telemetry,
            max_rtt_ms=max_ws_rtt_ms,
        )
        if not res.ready:
            return False, res.reason
    return True, None


async def _finalize_execution_result(
    result: ExecutionResult,
    *,
    original_signal: TradeSignal,
    risk_manager: RiskManager,
    repository: TradeRepository,
    cooldown_tracker: TradeCooldownTracker | None,
    market_state: MarketState | None = None,
    buy_latency_ms: int | None = None,
    sell_latency_ms: int | None = None,
) -> ExecutionResult:
    """Persist ExecutionResult and update RiskManager/cooldown/book state."""
    await repository.save_trade(result)

    latency_tag = (
        f" | lat_ms={buy_latency_ms}/{sell_latency_ms}"
        if buy_latency_ms is not None and sell_latency_ms is not None
        else ""
    )

    if result.status is ExecutionStatus.FULL_ARBITRAGE:
        risk_manager.commit(result.timestamp_ms)
        if cooldown_tracker is not None:
            cooldown_tracker.record_success(original_signal, result.timestamp_ms)
        if market_state is not None and result.volume > ZERO:
            market_state.consume_liquidity(
                result.buy_exchange,
                original_signal.pair,
                "buy",
                result.volume,
            )
            market_state.consume_liquidity(
                result.sell_exchange,
                original_signal.pair,
                "sell",
                result.volume,
            )
        logger.info(
            "Paper trade executed & saved | status={} | id={} | pair={} | route={}->{} | "
            "vol={} | buy={} | sell={} | fees_usdt={} | net_pnl_usdt={}{}",
            result.status.value,
            result.signal_id,
            original_signal.pair,
            result.buy_exchange,
            result.sell_exchange,
            result.volume,
            result.executed_buy_price,
            result.executed_sell_price,
            result.fees_total_usdt,
            result.net_pnl_usdt,
            latency_tag,
        )
    elif result.status is ExecutionStatus.ONE_LEG_UNWOUND:
        risk_manager.commit(result.timestamp_ms)
        if cooldown_tracker is not None:
            cooldown_tracker.record_failure(original_signal, result.timestamp_ms)
        logger.warning(
            "Paper trade unwound & saved | status={} | id={} | pair={} | route={}->{} | "
            "vol={} | buy={} | sell={} | fees_usdt={} | net_pnl_usdt={}{} | note={}",
            result.status.value,
            result.signal_id,
            original_signal.pair,
            result.buy_exchange,
            result.sell_exchange,
            result.volume,
            result.executed_buy_price,
            result.executed_sell_price,
            result.fees_total_usdt,
            result.net_pnl_usdt,
            latency_tag,
            result.error_message,
        )
    elif result.status is ExecutionStatus.ONE_LEG_FAILED:
        risk_manager.commit(result.timestamp_ms)
        if cooldown_tracker is not None:
            cooldown_tracker.record_failure(original_signal, result.timestamp_ms)
        logger.error(
            "Paper trade unwind FAILED (OPEN EXPOSURE) | status={} | id={} | pair={} | route={}->{} | "
            "vol={} | buy={} | sell={} | fees_usdt={} | net_pnl_usdt={}{} | error={}",
            result.status.value,
            result.signal_id,
            original_signal.pair,
            result.buy_exchange,
            result.sell_exchange,
            result.volume,
            result.executed_buy_price,
            result.executed_sell_price,
            result.fees_total_usdt,
            result.net_pnl_usdt,
            latency_tag,
            result.error_message,
        )
    else:
        if cooldown_tracker is not None:
            cooldown_tracker.record_failure(original_signal, result.timestamp_ms)
        logger.warning(
            "Paper trade rejected pre-trade & recorded | status={} | id={} | pair={} | route={}->{} | "
            "code={} | error={}",
            result.status.value,
            result.signal_id,
            original_signal.pair,
            result.buy_exchange,
            result.sell_exchange,
            result.error_code.value if result.error_code is not None else None,
            result.error_message,
        )
    return result


async def process_quote(
    quote: Quote,
    market_state: MarketState,
    strategy: ArbitrageStrategy,
    risk_manager: RiskManager,
    executor: ExecutionEngine,
    repository: TradeRepository,
    cooldown_tracker: TradeCooldownTracker | None = None,
    scheduler: ExecutionScheduler | None = None,
    orderbook: OrderBookSnapshot | None = None,
    rules_registry: ExchangeRulesRegistry | None = None,
    require_open_transfers: bool = False,
    require_known_wallets: bool = False,
    latency_model: LatencyModel | None = None,
    require_live_feed_health: bool = False,
    max_ws_rtt_ms: int | None = None,
    *,
    now_ms: int | None = None,
) -> ExecutionResult | None:
    """Execute or schedule the processing pipeline for a single incoming market quote."""
    ts_ms = now_ms if now_ms is not None else (time.time_ns() // 1_000_000)
    market_state.update_quote(quote)
    if orderbook is not None:
        market_state.update_orderbook(orderbook, received_at_ms=ts_ms)

    if scheduler is not None and scheduler.has_pending_for_pair(quote.symbol):
        return None

    # Hot-path allocation guard: skip wallet snapshot copy unless a positive spread exists
    if not strategy.has_potential_spread(market_state, quote.symbol, now_ms=ts_ms):
        return None

    balances_snapshot = (
        executor.get_balances_snapshot()
        if strategy.inventory_skew_max_bps > ZERO
        else None
    )
    trade_signal = strategy.evaluate(
        market_state,
        quote.symbol,
        now_ms=ts_ms,
        exchange_balances=balances_snapshot,
    )
    if trade_signal is None:
        return None

    if cooldown_tracker is not None and cooldown_tracker.is_in_cooldown(trade_signal, ts_ms):
        return None

    feeds_ok, feed_reason = _check_route_feeds_ready(
        trade_signal,
        latency_model=latency_model,
        require_live_telemetry=require_live_feed_health,
        max_ws_rtt_ms=max_ws_rtt_ms,
        now_ms=ts_ms,
    )
    if not feeds_ok:
        if cooldown_tracker is not None:
            cooldown_tracker.record_failure(trade_signal, ts_ms)
        logger.warning(
            "TradeSignal blocked (exchange feed unhealthy/stale) | pair={} | route={}->{} | reason={}",
            trade_signal.pair,
            trade_signal.buy_exchange,
            trade_signal.sell_exchange,
            feed_reason,
        )
        return None

    enforce_transfers = require_open_transfers and risk_manager.enforce_wallet_transfer_checks
    if enforce_transfers and rules_registry is not None:
        xfer_check = rules_registry.is_pair_transferable(
            pair=trade_signal.pair,
            buy_exchange=trade_signal.buy_exchange,
            sell_exchange=trade_signal.sell_exchange,
            require_known_wallets=require_known_wallets,
        )
        if not xfer_check.allowed:
            if cooldown_tracker is not None:
                cooldown_tracker.record_failure(trade_signal, ts_ms)
            logger.warning(
                "TradeSignal blocked (wallet transfers suspended) | pair={} | route={}->{} | reason={}",
                trade_signal.pair,
                trade_signal.buy_exchange,
                trade_signal.sell_exchange,
                xfer_check.reason,
            )
            return None

    logger.info(
        "TradeSignal detected | pair={} | route={}->{} | buy={} | sell={} | "
        "spread_net_pct={}% | est_profit_usdt={}",
        trade_signal.pair,
        trade_signal.buy_exchange,
        trade_signal.sell_exchange,
        trade_signal.buy_price,
        trade_signal.sell_price,
        trade_signal.spread_net_pct,
        trade_signal.estimated_profit_usdt,
    )

    eff_min_spread = strategy.get_effective_min_spread_pct(
        trade_signal.pair,
        trade_signal.buy_exchange,
        trade_signal.sell_exchange,
        balances_snapshot,
    )
    risk_check = risk_manager.check(
        trade_signal,
        now_ms=ts_ms,
        effective_min_spread_pct=eff_min_spread,
    )
    if not risk_check.allowed:
        logger.warning("Signal rejected ({}) | {}", risk_check.code, risk_check.reason)
        return None

    if scheduler is not None:
        pending = scheduler.submit(trade_signal, ts_ms, market_state=market_state)
        if pending is not None:
            logger.info(
                "Trade order in-flight | id={} | pair={} | route={}->{} | "
                "buy_lat_ms={} | sell_lat_ms={}",
                pending.order_id,
                trade_signal.pair,
                trade_signal.buy_exchange,
                trade_signal.sell_exchange,
                pending.buy_latency_ms,
                pending.sell_latency_ms,
            )
            return None

    buy_quote = market_state.get_quote(trade_signal.pair, trade_signal.buy_exchange)
    sell_quote = market_state.get_quote(trade_signal.pair, trade_signal.sell_exchange)
    buy_book = market_state.get_orderbook(trade_signal.pair, trade_signal.buy_exchange)
    sell_book = market_state.get_orderbook(trade_signal.pair, trade_signal.sell_exchange)
    result = await executor.execute_arbitrage(
        trade_signal,
        buy_quote=buy_quote,
        sell_quote=sell_quote,
        buy_book=buy_book,
        sell_book=sell_book,
        now_ms=ts_ms,
    )
    return await _finalize_execution_result(
        result,
        original_signal=trade_signal,
        risk_manager=risk_manager,
        repository=repository,
        cooldown_tracker=cooldown_tracker,
        market_state=market_state,
    )


class EngineRuntime:
    """Encapsulates all Arbitrage Engine state, execution loops, MTM snapshots, and reloads."""

    def __init__(
        self,
        config: AppConfig,
        *,
        config_path: Path | None,
        bus: MessageBus,
        owns_bus: bool,
        executor: ExecutionEngine,
        repository: TradeRepository,
        owns_repo: bool,
        stop_event: asyncio.Event,
        latency_model: LatencyModel | None,
        fill_model: OrderBookFillModel,
        simulation_enabled: bool,
        rules_registry: ExchangeRulesRegistry | None,
        rest_client: SimulatedRestOrderClient | None,
        rest_rate_limiter: RestRateLimiter | None,
    ) -> None:
        self._config = config
        self._config_path = config_path
        self._bus = bus
        self._owns_bus = owns_bus
        self._executor = executor
        self._repo = repository
        self._owns_repo = owns_repo
        self._shutdown_event = stop_event
        self._latency_model = latency_model
        self._fill_model = fill_model
        self._simulation_enabled = simulation_enabled
        self._rules_registry = rules_registry
        self._rest_client = rest_client
        self._rest_rate_limiter = rest_rate_limiter

        self._market_state = MarketState()
        self._strategy = ArbitrageStrategy(
            min_spread_pct=config.risk.min_spread_pct,
            max_quote_age_ms=config.risk.max_quote_age_ms,
            trade_size_usdt=config.risk.default_trade_size_usdt,
            default_taker_fee=config.fees.default_taker_fee,
            taker_fees=config.fees.exchanges,
            exchanges=config.exchanges,
            max_quote_skew_ms=config.risk.max_quote_skew_ms,
            min_depth_multiplier=config.risk.min_depth_multiplier,
            inventory_skew_max_bps=config.risk.inventory_skew_max_bps,
            min_profit_threshold_usdt=config.risk.min_profit_threshold_usdt,
            slippage_buffer_bps=config.risk.slippage_buffer_bps,
        )
        enforce_checks, eff_req_open, _ = config.resolve_transfer_flags()
        self._enforce_wallet_transfer_checks = enforce_checks
        self._effective_require_open_transfers = eff_req_open
        self._expect_live_wallet_metadata = (
            simulation_enabled
            and config.simulation.rest_metadata_sync
            and bus.supports_live_wallet_metadata
        )
        self._expect_live_feed_health = (
            simulation_enabled
            and config.simulation.require_healthy_feeds
            and bus.supports_live_telemetry
        )

        self._risk_manager = RiskManager(
            min_spread_pct=config.risk.min_spread_pct,
            max_trades_per_min=config.risk.max_trades_per_min,
            trade_size_usdt=config.risk.default_trade_size_usdt,
            enforce_wallet_transfer_checks=enforce_checks,
            min_profit_threshold_usdt=config.risk.min_profit_threshold_usdt,
        )
        self._cooldown_tracker = TradeCooldownTracker(
            pair_cooldown_ms=config.risk.pair_cooldown_ms,
            same_quote_cooldown_ms=config.risk.same_quote_cooldown_ms,
            failure_cooldown_ms=config.risk.failure_cooldown_ms,
        )
        self._scheduler: ExecutionScheduler | None = (
            ExecutionScheduler(
                latency_model=latency_model,
                default_taker_fee=config.fees.default_taker_fee,
                taker_fees=config.fees.exchanges,
                trade_size_usdt=config.risk.default_trade_size_usdt,
                market_state=self._market_state,
                slippage_buffer_bps=config.risk.slippage_buffer_bps,
            )
            if simulation_enabled and latency_model is not None
            else None
        )
        self._telemetry_sync = TelemetrySyncService(
            bus=bus,
            market_state=self._market_state,
            latency_model=latency_model,
            rules_registry=rules_registry,
            telemetry_sync_interval_ms=config.simulation.telemetry_sync_interval_ms,
        )

        self._cumulative_net_pnl_usdt = ZERO
        self._pending_config_reload = False
        self._in_flight_trade: asyncio.Task[ExecutionResult | None] | None = None
        self._stream_start_id = "$"

    def apply_config(self, reloaded: AppConfig) -> None:
        """Apply reloaded AppConfig across all domain and simulation components."""
        self._config = reloaded
        sim = reloaded.simulation
        risk = reloaded.risk

        (
            self._enforce_wallet_transfer_checks,
            self._effective_require_open_transfers,
            new_block_suspended,
        ) = reloaded.resolve_transfer_flags()
        self._expect_live_wallet_metadata = (
            self._simulation_enabled
            and sim.rest_metadata_sync
            and self._bus.supports_live_wallet_metadata
        )
        self._expect_live_feed_health = (
            self._simulation_enabled
            and sim.require_healthy_feeds
            and self._bus.supports_live_telemetry
        )

        self._fill_model.update_parameters(
            top_of_book_liquidity_ratio=sim.top_of_book_liquidity_ratio,
            min_top_of_book_liquidity_ratio=sim.min_top_of_book_liquidity_ratio,
            queue_haircut_rate_scale=sim.queue_haircut_rate_scale,
        )
        if self._rest_client is not None:
            self._rest_client.update_parameters(
                order_type=sim.order_type,
                transient_5xx_bps=sim.rest_transient_5xx_bps,
                timeout_bps=sim.rest_timeout_bps,
                timeout_fill_prob_bps=sim.rest_timeout_fill_prob_bps,
            )
        if isinstance(self._latency_model, HybridLatencyModel):
            self._latency_model.update_parameters(
                profiles=_build_latency_profiles(reloaded),
                telemetry_ttl_ms=sim.telemetry_ttl_ms,
                latency_mode=sim.latency_mode,
                min_live_rtt_samples=sim.min_live_rtt_samples,
                rtt_window_size=sim.rtt_window_size,
                load_processing_scale_ms=sim.load_processing_scale_ms,
            )

        self._risk_manager.update_parameters(
            min_spread_pct=risk.min_spread_pct,
            max_trades_per_min=risk.max_trades_per_min,
            trade_size_usdt=risk.default_trade_size_usdt,
            enforce_wallet_transfer_checks=self._enforce_wallet_transfer_checks,
            min_profit_threshold_usdt=risk.min_profit_threshold_usdt,
        )
        self._strategy.update_parameters(
            min_spread_pct=risk.min_spread_pct,
            max_quote_age_ms=risk.max_quote_age_ms,
            trade_size_usdt=risk.default_trade_size_usdt,
            default_taker_fee=reloaded.fees.default_taker_fee,
            taker_fees=reloaded.fees.exchanges,
            max_quote_skew_ms=risk.max_quote_skew_ms,
            min_depth_multiplier=risk.min_depth_multiplier,
            inventory_skew_max_bps=risk.inventory_skew_max_bps,
            min_profit_threshold_usdt=risk.min_profit_threshold_usdt,
            slippage_buffer_bps=risk.slippage_buffer_bps,
        )
        if self._scheduler is not None:
            self._scheduler.update_parameters(
                trade_size_usdt=risk.default_trade_size_usdt,
                default_taker_fee=reloaded.fees.default_taker_fee,
                taker_fees=reloaded.fees.exchanges,
                slippage_buffer_bps=risk.slippage_buffer_bps,
            )
        self._cooldown_tracker.update_intervals(
            pair_cooldown_ms=risk.pair_cooldown_ms,
            same_quote_cooldown_ms=risk.same_quote_cooldown_ms,
            failure_cooldown_ms=risk.failure_cooldown_ms,
        )
        if self._rules_registry is not None:
            self._rules_registry.set_block_on_suspended_transfers(new_block_suspended)
            self._rules_registry.replace_wallet_overrides(
                parse_wallet_overrides_mapping(sim.wallet_overrides_raw)
            )
            self._rules_registry.replace_withdrawal_fee_overrides(sim.withdrawal_fee_overrides)

        self._telemetry_sync.update_interval(sim.telemetry_sync_interval_ms)
        self._executor.apply_config(
            reloaded,
            require_open_transfers=self._effective_require_open_transfers,
            require_known_wallets=self._expect_live_wallet_metadata,
        )
        logger.info(
            "Reloaded configuration from {} | min_spread_pct={}% | trade_size_usdt={} | "
            "max_trades_per_min={} | enforce_wallet_transfer_checks={} | require_open_transfers={} | "
            "latency_mode={} | min_live_rtt_samples={}",
            self._config_path,
            risk.min_spread_pct,
            risk.default_trade_size_usdt,
            risk.max_trades_per_min,
            self._enforce_wallet_transfer_checks,
            self._effective_require_open_transfers,
            sim.latency_mode.value,
            sim.min_live_rtt_samples,
        )

    def handle_shutdown(self, sig: signal.Signals) -> None:
        if not self._shutdown_event.is_set():
            logger.info("Received signal {}; shutting down Engine gracefully...", sig.name)
            self._shutdown_event.set()

    def handle_profit_report(self) -> None:
        logger.info(
            "On-demand profit counter | cumulative_net_pnl_usdt={}",
            self._cumulative_net_pnl_usdt,
        )

    def handle_in_memory_reset(self) -> None:
        self._market_state.clear()
        self._risk_manager.reset()
        self._cooldown_tracker.reset()
        if self._scheduler is not None:
            self._scheduler.clear()
        if self._latency_model is not None:
            self._latency_model.reset()
        self._telemetry_sync.reset()
        if self._rest_rate_limiter is not None:
            self._rest_rate_limiter.reset()
        self._executor.reset_balances()
        self._cumulative_net_pnl_usdt = ZERO
        if self._config_path is not None:
            self._pending_config_reload = True
        logger.info(
            "Engine in-memory state and profit counter reset via SIGHUP (cumulative_net_pnl_usdt=0)"
        )

    async def _flush_settled_rebalance_fees(self) -> None:
        for fee in self._executor.pop_settled_rebalance_fees():
            await self._repo.save_rebalance_fee(fee)
            self._cumulative_net_pnl_usdt -= fee.fee_usdt
            logger.info(
                "Rebalance fee accounted | asset={} | from={} | to={} | fee_usdt={} | total_net_pnl_usdt={}",
                fee.asset,
                fee.from_exchange,
                fee.to_exchange,
                fee.fee_usdt,
                self._cumulative_net_pnl_usdt,
            )

    async def _settle_single_order(self, settled: SettledArbitrageOrder) -> ExecutionResult | None:
        eff_signal = settled.effective_signal
        sim = self._config.simulation
        risk_cfg = self._config.risk

        feeds_ok, feed_reason = _check_route_feeds_ready(
            eff_signal,
            latency_model=self._latency_model,
            require_live_telemetry=self._expect_live_feed_health,
            max_ws_rtt_ms=sim.max_ws_rtt_ms,
            now_ms=settled.settled_at_ms,
        )
        if not feeds_ok:
            self._cooldown_tracker.record_failure(settled.original_signal, settled.settled_at_ms)
            logger.warning(
                "In-flight TradeSignal aborted (exchange feed unhealthy) | id={} | pair={} | route={}->{} | reason={}",
                settled.order_id,
                eff_signal.pair,
                eff_signal.buy_exchange,
                eff_signal.sell_exchange,
                feed_reason,
            )
            return None

        for leg_label, leg_quote in (("buy", settled.buy_quote), ("sell", settled.sell_quote)):
            if leg_quote is None or (
                settled.settled_at_ms - self._market_state.normalize_quote_timestamp_ms(leg_quote)
            ) > risk_cfg.max_quote_age_ms:
                age_info = (
                    f"age_ms={settled.settled_at_ms - self._market_state.normalize_quote_timestamp_ms(leg_quote)}"
                    if leg_quote is not None
                    else "missing_quote"
                )
                self._cooldown_tracker.record_failure(settled.original_signal, settled.settled_at_ms)
                logger.warning(
                    "In-flight TradeSignal aborted (stale {} quote on arrival: {} > {}ms) | id={} | pair={}",
                    leg_label,
                    age_info,
                    risk_cfg.max_quote_age_ms,
                    settled.order_id,
                    eff_signal.pair,
                )
                return None

        if self._effective_require_open_transfers and self._rules_registry is not None:
            xfer_check = self._rules_registry.is_pair_transferable(
                pair=eff_signal.pair,
                buy_exchange=eff_signal.buy_exchange,
                sell_exchange=eff_signal.sell_exchange,
                require_known_wallets=self._expect_live_wallet_metadata,
            )
            if not xfer_check.allowed:
                self._cooldown_tracker.record_failure(settled.original_signal, settled.settled_at_ms)
                logger.warning(
                    "In-flight TradeSignal aborted (wallet transfers suspended) | id={} | pair={} | route={}->{} | reason={}",
                    settled.order_id,
                    eff_signal.pair,
                    eff_signal.buy_exchange,
                    eff_signal.sell_exchange,
                    xfer_check.reason,
                )
                return None

        if sim.abort_if_unprofitable_on_arrival and eff_signal.buy_price > ZERO:
            buy_fee_rate = self._strategy.get_taker_fee(eff_signal.buy_exchange)
            sell_fee_rate = self._strategy.get_taker_fee(eff_signal.sell_exchange)
            net_spread = self._strategy.calculate_net_spread(
                ask_a=eff_signal.buy_price,
                bid_b=eff_signal.sell_price,
                taker_fee_a=buy_fee_rate,
                taker_fee_b=sell_fee_rate,
            )
            arrival_net_pct = net_spread * HUNDRED
            arrival_volume = risk_cfg.default_trade_size_usdt / eff_signal.buy_price
            if eff_signal.sell_price > ZERO:
                _, _, arrival_net_pnl = self._strategy.calculate_expected_net_pnl(
                    buy_price=eff_signal.buy_price,
                    sell_price=eff_signal.sell_price,
                    volume=arrival_volume,
                    buy_fee_rate=buy_fee_rate,
                    sell_fee_rate=sell_fee_rate,
                    slippage_buffer_bps=risk_cfg.slippage_buffer_bps,
                )
            else:
                arrival_net_pnl = ZERO
            if (
                eff_signal.sell_price <= eff_signal.buy_price
                or arrival_net_pct < risk_cfg.min_spread_pct
                or arrival_net_pnl <= risk_cfg.min_profit_threshold_usdt
            ):
                evaporated_res = ExecutionResult(
                    signal_id=settled.order_id,
                    pair=eff_signal.pair,
                    buy_exchange=eff_signal.buy_exchange,
                    sell_exchange=eff_signal.sell_exchange,
                    executed_buy_price=eff_signal.buy_price,
                    executed_sell_price=eff_signal.sell_price,
                    volume=ZERO,
                    net_pnl_usdt=ZERO,
                    fees_total_usdt=ZERO,
                    status=ExecutionStatus.REJECTED_PRE_TRADE,
                    error_code=ExecutionErrorCode.SPREAD_EVAPORATED_ON_ARRIVAL,
                    error_message=(
                        f"Spread evaporated on arrival ({arrival_net_pct:.4f}% < {risk_cfg.min_spread_pct}%, "
                        f"net_pnl={arrival_net_pnl:.6f} <= {risk_cfg.min_profit_threshold_usdt})"
                    ),
                    timestamp_ms=settled.settled_at_ms,
                )
                return await _finalize_execution_result(
                    evaporated_res,
                    original_signal=settled.original_signal,
                    risk_manager=self._risk_manager,
                    repository=self._repo,
                    cooldown_tracker=self._cooldown_tracker,
                    buy_latency_ms=settled.buy_latency_ms,
                    sell_latency_ms=settled.sell_latency_ms,
                )

        update_rate = self._market_state.get_l2_update_rate(
            eff_signal.pair,
            now_ms=settled.settled_at_ms,
        )
        if (
            sim.delayed_one_leg_unwind
            and self._scheduler is not None
            and self._executor.supports_deferred_unwind
        ):
            result, deferred_ctx = await self._executor.execute_primary_legs(
                eff_signal,
                buy_quote=settled.buy_quote,
                sell_quote=settled.sell_quote,
                buy_book=settled.buy_book,
                sell_book=settled.sell_book,
                submitted_buy_price=settled.original_signal.buy_price,
                submitted_sell_price=settled.original_signal.sell_price,
                now_ms=settled.settled_at_ms,
                defer_one_leg_unwind=True,
                update_rate=update_rate,
            )
            if deferred_ctx is not None:
                if deferred_ctx.buy_vol > ZERO:
                    self._market_state.consume_liquidity(
                        eff_signal.buy_exchange,
                        eff_signal.pair,
                        "buy",
                        deferred_ctx.buy_vol,
                    )
                if deferred_ctx.sell_vol > ZERO:
                    self._market_state.consume_liquidity(
                        eff_signal.sell_exchange,
                        eff_signal.pair,
                        "sell",
                        deferred_ctx.sell_vol,
                    )
                pending_unwind = self._scheduler.schedule_unwind(
                    order_id=settled.order_id,
                    pair=eff_signal.pair,
                    exchange=deferred_ctx.unwind_exchange,
                    side=deferred_ctx.unwind_side,
                    volume=deferred_ctx.unwind_target_vol,
                    original_signal=settled.original_signal,
                    buy_arrival_ms=settled.buy_arrival_ms or (settled.submitted_at_ms + settled.buy_latency_ms),
                    sell_arrival_ms=settled.sell_arrival_ms or (settled.submitted_at_ms + settled.sell_latency_ms),
                    buy_latency_ms=settled.buy_latency_ms,
                    sell_latency_ms=settled.sell_latency_ms,
                    context=deferred_ctx,
                    now_ms=settled.settled_at_ms,
                    market_state=self._market_state,
                )
                logger.warning(
                    "Delayed one-leg unwind scheduled | id={} | pair={} | exchange={} | side={} | "
                    "vol={} | resp_half_rtt_ms={} | unwind_leg_ms={} | arrival_ms={}",
                    pending_unwind.order_id,
                    pending_unwind.pair,
                    pending_unwind.exchange,
                    pending_unwind.side,
                    pending_unwind.volume,
                    pending_unwind.response_half_rtt_ms,
                    pending_unwind.unwind_leg_latency_ms,
                    pending_unwind.unwind_arrival_ms,
                )
                return None
            assert result is not None
        else:
            result = await self._executor.execute_arbitrage(
                eff_signal,
                buy_quote=settled.buy_quote,
                sell_quote=settled.sell_quote,
                buy_book=settled.buy_book,
                sell_book=settled.sell_book,
                submitted_buy_price=settled.original_signal.buy_price,
                submitted_sell_price=settled.original_signal.sell_price,
                now_ms=settled.settled_at_ms,
                update_rate=update_rate,
            )

        finalized = await _finalize_execution_result(
            result,
            original_signal=settled.original_signal,
            risk_manager=self._risk_manager,
            repository=self._repo,
            cooldown_tracker=self._cooldown_tracker,
            market_state=self._market_state,
            buy_latency_ms=settled.buy_latency_ms,
            sell_latency_ms=settled.sell_latency_ms,
        )
        await self._flush_settled_rebalance_fees()
        if finalized.is_executed:
            self._cumulative_net_pnl_usdt += finalized.net_pnl_usdt
            logger.info(
                "Cumulative net profit | total_net_pnl_usdt={}",
                self._cumulative_net_pnl_usdt,
            )
        return finalized

    async def _settle_single_unwind(self, settled_unwind: SettledUnwindOrder) -> ExecutionResult | None:
        unwind_rate = self._market_state.get_l2_update_rate(
            settled_unwind.pair,
            now_ms=settled_unwind.settled_at_ms,
        )
        result, unwind_vol = self._executor.complete_deferred_unwind(
            settled_unwind.context,
            unwind_quote=settled_unwind.unwind_quote,
            unwind_book=settled_unwind.unwind_book,
            now_ms=settled_unwind.settled_at_ms,
            update_rate=unwind_rate,
        )
        if unwind_vol > ZERO:
            self._market_state.consume_liquidity(
                settled_unwind.exchange,
                settled_unwind.pair,
                settled_unwind.side,
                unwind_vol,
            )
        finalized = await _finalize_execution_result(
            result,
            original_signal=settled_unwind.original_signal,
            risk_manager=self._risk_manager,
            repository=self._repo,
            cooldown_tracker=self._cooldown_tracker,
            market_state=None,
            buy_latency_ms=settled_unwind.buy_latency_ms,
            sell_latency_ms=settled_unwind.sell_latency_ms,
        )
        await self._flush_settled_rebalance_fees()
        if finalized.is_executed:
            self._cumulative_net_pnl_usdt += finalized.net_pnl_usdt
            logger.info(
                "Cumulative net profit | total_net_pnl_usdt={}",
                self._cumulative_net_pnl_usdt,
            )
        return finalized

    async def _settle_due_orders(self, now_ms: int, *, force_flush: bool = False) -> None:
        self._executor.process_pending_transfers(now_ms)
        await self._flush_settled_rebalance_fees()
        if self._scheduler is None:
            return
        for settled in self._scheduler.capture_and_pop_due(
            now_ms,
            self._market_state,
            force_flush=force_flush,
        ):
            await self._settle_single_order(settled)
        for settled_unwind in self._scheduler.capture_and_pop_due_unwinds(
            now_ms,
            self._market_state,
            force_flush=force_flush,
        ):
            await self._settle_single_unwind(settled_unwind)

    def _all_wallets_and_rules_synced(self) -> bool:
        if self._rules_registry is None:
            return True
        if not self._rules_registry.list_symbol_rules():
            return False
        expected_assets = {"USDT"} | {
            p.split("/", 1)[0].strip().upper()
            for p in self._config.pairs
            if "/" in p
        }
        return all(
            self._rules_registry.get_wallet_rules(ex, asset) is not None
            for ex in self._config.exchanges
            for asset in expected_assets
        )

    async def _process_pending_config_reload(self) -> None:
        if not self._pending_config_reload:
            return
        self._pending_config_reload = False
        if self._config_path is None:
            return
        try:
            exists = await asyncio.to_thread(self._config_path.exists)
            if not exists:
                return
            reloaded = await asyncio.to_thread(load_app_config, self._config_path)
            self.apply_config(reloaded)
        except (OSError, ValueError, DomainError) as exc:
            logger.error("Failed to reload configuration from {}: {}", self._config_path, exc)

    async def _bootstrap_market_state(self) -> None:
        try:
            bootstrap_events, latest_stream_id = await self._bus.fetch_latest_market_events(count=500)
            now_ms = time.time_ns() // 1_000_000
            loaded_count = 0
            for cached_quote, cached_book in bootstrap_events:
                if self._market_state.is_quote_fresh(
                    cached_quote,
                    self._config.risk.max_quote_age_ms,
                    now_ms=now_ms,
                ):
                    self._market_state.update_quote(cached_quote)
                    if cached_book is not None:
                        self._market_state.update_orderbook(cached_book, received_at_ms=now_ms)
                    loaded_count += 1
            if latest_stream_id is not None:
                self._stream_start_id = latest_stream_id
            if loaded_count > 0:
                logger.info(
                    "Bootstrapped MarketState with {} fresh quotes from Redis (resume_id={})",
                    loaded_count,
                    self._stream_start_id,
                )
        except _ENGINE_ERRORS as exc:
            logger.warning("Redis MarketState bootstrap failed; starting empty: {}", exc)

    async def quote_loop(self) -> None:
        """Main async market-event loop driving strategy, scheduling, and settlement."""
        last_spread_summary_ms = 0
        await self._telemetry_sync.sync(time.time_ns() // 1_000_000, force=True)
        if (
            self._rules_registry is not None
            and self._bus.supports_live_wallet_metadata
            and not self._all_wallets_and_rules_synced()
        ):
            for _ in range(20):
                if self._shutdown_event.is_set():
                    break
                await asyncio.sleep(0.5)
                await self._telemetry_sync.sync(time.time_ns() // 1_000_000, force=True)
                if self._all_wallets_and_rules_synced():
                    break

        event_iter = self._bus.subscribe_market_events(start_id=self._stream_start_id)
        next_event_task: asyncio.Task[tuple[Quote, OrderBookSnapshot | None]] | None = None
        try:
            while not self._shutdown_event.is_set():
                await self._process_pending_config_reload()
                now_ms = time.time_ns() // 1_000_000
                await self._settle_due_orders(now_ms)
                await self._telemetry_sync.sync(now_ms)
                if now_ms - last_spread_summary_ms >= 15_000:
                    last_spread_summary_ms = now_ms
                    logger.info(
                        "Spread evaluation | min_net={}% | {}",
                        self._config.risk.min_spread_pct,
                        _format_spread_summary(
                            self._market_state,
                            self._strategy,
                            self._config.pairs,
                            self._config.exchanges,
                            rules_registry=self._rules_registry,
                            enforce_transfers=self._effective_require_open_transfers,
                            require_known_wallets=self._expect_live_wallet_metadata,
                        ),
                    )

                if next_event_task is None:
                    next_event_task = asyncio.create_task(anext(event_iter))

                deadline_ms = self._scheduler.next_deadline_ms() if self._scheduler is not None else None
                try:
                    if deadline_ms is not None:
                        timeout_s = max(0.0, (deadline_ms - (time.time_ns() // 1_000_000)) / 1000.0)
                        done, _ = await asyncio.wait({next_event_task}, timeout=timeout_s)
                        if not done:
                            continue
                    else:
                        await next_event_task

                    quote, orderbook = next_event_task.result()
                except StopAsyncIteration:
                    next_event_task = None
                    break
                finally:
                    if next_event_task is not None and next_event_task.done():
                        next_event_task = None

                await self._process_pending_config_reload()
                event_now_ms = time.time_ns() // 1_000_000
                self._in_flight_trade = asyncio.create_task(
                    process_quote(
                        quote=quote,
                        market_state=self._market_state,
                        strategy=self._strategy,
                        risk_manager=self._risk_manager,
                        executor=self._executor,
                        repository=self._repo,
                        cooldown_tracker=self._cooldown_tracker,
                        scheduler=self._scheduler,
                        orderbook=orderbook,
                        rules_registry=self._rules_registry,
                        require_open_transfers=self._effective_require_open_transfers,
                        require_known_wallets=self._expect_live_wallet_metadata,
                        latency_model=self._latency_model,
                        require_live_feed_health=self._expect_live_feed_health,
                        max_ws_rtt_ms=self._config.simulation.max_ws_rtt_ms,
                        now_ms=event_now_ms,
                    )
                )
                try:
                    await asyncio.shield(self._in_flight_trade)
                    await self._flush_settled_rebalance_fees()
                    if not self._in_flight_trade.cancelled():
                        trade_result = self._in_flight_trade.result()
                        if trade_result is not None and trade_result.is_executed:
                            self._cumulative_net_pnl_usdt += trade_result.net_pnl_usdt
                            logger.info(
                                "Cumulative net profit | total_net_pnl_usdt={}",
                                self._cumulative_net_pnl_usdt,
                            )
                except asyncio.CancelledError:
                    raise
                except _ENGINE_ERRORS as exc:
                    logger.exception(
                        "Unhandled error processing quote for {} ({}): {}",
                        quote.symbol,
                        quote.exchange,
                        exc,
                    )
                finally:
                    self._in_flight_trade = None
                if self._shutdown_event.is_set():
                    break
        finally:
            if next_event_task is not None and not next_event_task.done():
                next_event_task.cancel()
                try:
                    await next_event_task
                except (asyncio.CancelledError, StopAsyncIteration):
                    pass
            if (
                self._scheduler is not None
                and self._scheduler.pending_count > 0
                and not self._shutdown_event.is_set()
            ):
                await self._settle_due_orders(time.time_ns() // 1_000_000, force_flush=True)
            aclose_fn = event_iter.aclose  # type: ignore[attr-defined]
            await aclose_fn()

    async def persist_mtm_snapshot(self, now_ms: int) -> None:
        """Compute and persist Mark-to-Market snapshot from immutable MarketSnapshot."""
        try:
            market_snap = self._market_state.snapshot()
            valuation = self._executor.compute_portfolio_valuation(
                market_snap,
                max_quote_age_ms=self._config.risk.max_quote_age_ms,
                now_ms=now_ms,
            )
            if valuation is None:
                return
            summary = await self._repo.get_profit_summary()
            realized_arb_pnl = summary.realized_arb_pnl_usdt
            rebalance_fees = summary.rebalance_fees_usdt
            unrealized_pnl = (
                valuation.total_equity_usdt - valuation.initial_equity_usdt
            ) - (realized_arb_pnl - rebalance_fees)
            snapshot = PortfolioSnapshot(
                timestamp_ms=valuation.timestamp_ms,
                total_equity_usdt=valuation.total_equity_usdt,
                initial_equity_usdt=valuation.initial_equity_usdt,
                realized_arb_pnl_usdt=realized_arb_pnl,
                rebalance_fees_usdt=rebalance_fees,
                unrealized_inventory_pnl_usdt=unrealized_pnl,
            )
            await asyncio.shield(self._repo.save_portfolio_snapshot(snapshot))
            logger.debug(
                "Persisted MTM portfolio snapshot | equity={} | initial={} | realized={} | reb_fees={} | unrealized={} | unpriced={}",
                snapshot.total_equity_usdt,
                snapshot.initial_equity_usdt,
                snapshot.realized_arb_pnl_usdt,
                snapshot.rebalance_fees_usdt,
                snapshot.unrealized_inventory_pnl_usdt,
                valuation.unpriced_assets,
            )
        except asyncio.CancelledError:
            raise
        except _ENGINE_ERRORS as exc:
            logger.debug("MTM portfolio snapshot skipped: {}", exc)

    async def mtm_snapshot_loop(self) -> None:
        try:
            while not self._shutdown_event.is_set():
                try:
                    await asyncio.wait_for(
                        self._shutdown_event.wait(),
                        timeout=float(self._config.simulation.mtm_snapshot_interval_sec),
                    )
                    break
                except TimeoutError:
                    await self.persist_mtm_snapshot(time.time_ns() // 1_000_000)
        except asyncio.CancelledError:
            raise

    async def _shutdown_watcher(self, target_tasks: list[asyncio.Task[None]]) -> None:
        await self._shutdown_event.wait()
        for target_task in target_tasks:
            if not target_task.done():
                target_task.cancel()

    async def run(self, *, register_signals: bool) -> None:
        """Initialize repository, bootstrap market state, run loops, and shut down cleanly."""
        await self._repo.initialize()
        startup_summary = await self._repo.get_profit_summary()
        self._cumulative_net_pnl_usdt = startup_summary.total_net_pnl_usdt

        if register_signals:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    loop.add_signal_handler(sig, self.handle_shutdown, sig)
                except NotImplementedError:
                    try:
                        signal.signal(
                            sig,
                            lambda _signum, _frame, s=sig: loop.call_soon_threadsafe(
                                self.handle_shutdown, s
                            ),
                        )
                    except (ValueError, OSError):
                        logger.warning("Signal handler registration not supported for {}", sig.name)
            if hasattr(signal, "SIGUSR1"):
                try:
                    loop.add_signal_handler(signal.SIGUSR1, self.handle_profit_report)
                except (NotImplementedError, ValueError):
                    pass
            if hasattr(signal, "SIGHUP"):
                try:
                    loop.add_signal_handler(signal.SIGHUP, self.handle_in_memory_reset)
                except (NotImplementedError, ValueError):
                    pass

        await self._bootstrap_market_state()

        logger.info(
            "Engine started (Shadow Mode) | exchanges={} | pairs={} | min_spread_pct={}% | "
            "trade_size_usdt={} | max_trades_per_min={} | enforce_wallet_transfer_checks={} | stream={} | db={}",
            [ex.value for ex in self._config.exchanges],
            list(self._config.pairs),
            self._config.risk.min_spread_pct,
            self._config.risk.default_trade_size_usdt,
            self._config.risk.max_trades_per_min,
            self._enforce_wallet_transfer_checks,
            self._config.redis.stream,
            self._config.storage.db_path,
        )

        try:
            async with asyncio.TaskGroup() as tg:
                consumer_task = tg.create_task(self.quote_loop(), name="engine-quote-consumer")
                mtm_task = tg.create_task(self.mtm_snapshot_loop(), name="engine-mtm-snapshot")
                watcher_task = tg.create_task(
                    self._shutdown_watcher([consumer_task, mtm_task]),
                    name="engine-shutdown-watcher",
                )

                def _on_consumer_done(_t: asyncio.Task[None]) -> None:
                    if not mtm_task.done():
                        mtm_task.cancel()
                    if not watcher_task.done():
                        watcher_task.cancel()

                consumer_task.add_done_callback(_on_consumer_done)
        except* asyncio.CancelledError:
            logger.info("Engine quote stream cancelled during shutdown")
        finally:
            if self._in_flight_trade is not None:
                if not self._in_flight_trade.done():
                    logger.info("Awaiting in-flight paper trade persistence before exit...")
                try:
                    await self._in_flight_trade
                except asyncio.CancelledError:
                    pass
                except _ENGINE_ERRORS as exc:
                    logger.exception("In-flight paper trade failed during shutdown: {}", exc)
            if self._owns_repo:
                await self._repo.close()
            if self._owns_bus:
                await self._bus.close()
            logger.info("Engine shut down cleanly")


async def run_engine(
    config: AppConfig | Mapping[str, Any],
    *,
    config_path: str | Path | None = None,
    redis_bus: MessageBus | None = None,
    executor: ExecutionEngine | None = None,
    repository: TradeRepository | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Subscribe to `market:quotes` and run the arbitrage engine until shutdown."""
    app_cfg = config if isinstance(config, AppConfig) else AppConfig.from_mapping(config)
    db_path = os.environ.get("DB_PATH") or app_cfg.storage.db_path
    redis_url = os.environ.get("REDIS_URL") or app_cfg.redis.url

    owns_bus = redis_bus is None
    bus: MessageBus = (
        redis_bus
        if redis_bus is not None
        else RedisBus(redis_url=redis_url, stream=app_cfg.redis.stream)
    )
    owns_repo = repository is None
    repo: TradeRepository = (
        repository if repository is not None else SqliteRepository(db_path=db_path)
    )

    latency_model, fill_model, simulation_enabled = _build_simulation_components(app_cfg)
    rules_registry = _build_rules_registry(app_cfg)
    rest_client, rest_rate_limiter = _build_rest_simulator(app_cfg, rules_registry)

    _, effective_require_open_transfers, _ = app_cfg.resolve_transfer_flags()
    expect_live_wallet_metadata = (
        simulation_enabled
        and app_cfg.simulation.rest_metadata_sync
        and bus.supports_live_wallet_metadata
    )

    exec_engine: ExecutionEngine = (
        executor
        if executor is not None
        else PaperExecutor(
            trade_size_usdt=app_cfg.risk.default_trade_size_usdt,
            initial_usdt_balance=app_cfg.paper.initial_usdt_balance,
            initial_crypto_balance=app_cfg.paper.initial_crypto_balance,
            initial_crypto_value_usdt=app_cfg.paper.initial_crypto_value_usdt,
            default_taker_fee=app_cfg.fees.default_taker_fee,
            taker_fees=app_cfg.fees.exchanges,
            exchanges=app_cfg.exchanges,
            pairs=app_cfg.pairs,
            auto_rebalance=app_cfg.paper.auto_rebalance,
            fill_model=fill_model,
            rebalance_delay_ms=app_cfg.paper.rebalance_delay_ms,
            rebalance_fee_pct=app_cfg.paper.rebalance_fee_pct,
            unwind_one_leg=app_cfg.simulation.unwind_one_leg,
            rules_registry=rules_registry,
            rest_client=rest_client,
            order_type=app_cfg.simulation.order_type,
            ioc_slippage_bps=app_cfg.simulation.ioc_slippage_bps,
            fee_currency_mode=app_cfg.simulation.fee_currency_mode,
            require_open_transfers=effective_require_open_transfers,
            require_known_wallets=expect_live_wallet_metadata,
        )
    )

    resolved_config_path: Path | None = (
        Path(config_path)
        if config_path is not None
        else (
            Path(os.environ.get("CONFIG_PATH", "config/config.yaml"))
            if stop_event is None
            else None
        )
    )

    runtime = EngineRuntime(
        app_cfg,
        config_path=resolved_config_path,
        bus=bus,
        owns_bus=owns_bus,
        executor=exec_engine,
        repository=repo,
        owns_repo=owns_repo,
        stop_event=stop_event if stop_event is not None else asyncio.Event(),
        latency_model=latency_model,
        fill_model=fill_model,
        simulation_enabled=simulation_enabled,
        rules_registry=rules_registry,
        rest_client=rest_client,
        rest_rate_limiter=rest_rate_limiter,
    )
    await runtime.run(register_signals=(stop_event is None))


def main() -> None:
    """CLI entry point for the Arbitrage Engine service."""
    if sys.platform != "win32":
        try:
            import uvloop  # type: ignore[import-not-found]

            uvloop.install()
        except ImportError:
            pass
    config_path = os.environ.get("CONFIG_PATH", "config/config.yaml")
    app_config = load_app_config(config_path)
    try:
        asyncio.run(run_engine(app_config, config_path=config_path))
    except KeyboardInterrupt:
        logger.info("Engine interrupted via keyboard")


if __name__ == "__main__":
    main()
