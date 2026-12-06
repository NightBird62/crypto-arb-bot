"""Arbitrage Engine service entry point (Shadow Mode / Paper Trading)."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal
import inspect
import os
from pathlib import Path
import signal
import sys
import time
from typing import Any

from loguru import logger
import yaml

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import PortfolioSnapshot, SqliteRepository
from arb_bot.core.exchange_rules import CoinTransferRules, ExchangeRulesRegistry
from arb_bot.core.execution_pipeline import (
    ExecutionScheduler,
    SettledArbitrageOrder,
    SettledUnwindOrder,
)
from arb_bot.core.interfaces import ExecutionEngine, MessageBus, TradeRepository
from arb_bot.core.latency import (
    ExchangeLatencyProfile,
    HybridLatencyModel,
    LatencyModel,
)
from arb_bot.core.market_impact import (
    DepthAwareSlippageFillModel,
    InstantTopOfBookFillModel,
    OrderBookFillModel,
    RealOrderBookFillModel,
)
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExecutionResult, OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.rest_simulator import (
    ExchangeRestLimitConfig,
    RestRateLimiter,
    SimulatedRestOrderClient,
)
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy


@dataclass(frozen=True)
class _LastTradeRecord:
    buy_exchange: str
    sell_exchange: str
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
        self._last_failure_by_route: dict[tuple[str, str, str], int] = {}

    def is_in_cooldown(self, signal: TradeSignal, now_ms: int | None = None) -> bool:
        """Return True if `signal` should be suppressed due to per-pair/quote/failure cooldown."""
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)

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
        ts_ms = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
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
        ts_ms = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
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


def _parse_config_decimal(value: Any, field_name: str) -> Decimal:
    """Parse configuration monetary/spread fields into Decimal without float drift."""
    if isinstance(value, (float, bool)):
        msg = (
            f"Configuration field '{field_name}' must be a string or Decimal in YAML, "
            f"got {type(value).__name__}."
        )
        raise ValueError(msg)
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (str, int)):
        return Decimal(value)
    raise TypeError(f"Unsupported type {type(value).__name__} for '{field_name}'.")


def load_config(config_path: str | Path) -> dict[str, Any]:
    """Load YAML configuration from disk (called before starting the event loop)."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as file:
        data = yaml.safe_load(file)
    if not isinstance(data, dict):
        raise ValueError(f"Invalid configuration format in {path}")
    return data


def _format_spread_summary(
    market_state: MarketState,
    strategy: ArbitrageStrategy,
    pairs: list[str],
    exchanges: list[str],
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
            have = ",".join(sorted(pair_quotes.keys())) or "none"
            parts.append(f"{pair}:waiting({have})")
            continue
        best_net_pct: Decimal | None = None
        best_route = ""
        best_buy_ex = ""
        best_sell_ex = ""
        for buy_ex in exchanges:
            bq = pair_quotes.get(buy_ex)
            if bq is None or bq.ask_price <= Decimal("0"):
                continue
            for sell_ex in exchanges:
                if sell_ex == buy_ex:
                    continue
                sq = pair_quotes.get(sell_ex)
                if sq is None or sq.bid_price <= Decimal("0"):
                    continue
                net_pct = (
                    strategy.calculate_net_spread(
                        ask_a=bq.ask_price,
                        bid_b=sq.bid_price,
                        taker_fee_a=strategy.get_taker_fee(buy_ex),
                        taker_fee_b=strategy.get_taker_fee(sell_ex),
                    )
                    * Decimal("100")
                )
                if best_net_pct is None or net_pct > best_net_pct:
                    best_net_pct = net_pct
                    best_route = f"{buy_ex}->{sell_ex}"
                    best_buy_ex = buy_ex
                    best_sell_ex = sell_ex
        if best_net_pct is not None:
            blocked_tag = ""
            if enforce_transfers and rules_registry is not None and best_buy_ex and best_sell_ex:
                ok_xfer, _ = rules_registry.is_pair_transferable(
                    pair=pair,
                    buy_exchange=best_buy_ex,
                    sell_exchange=best_sell_ex,
                    require_known_wallets=require_known_wallets,
                )
                if not ok_xfer:
                    blocked_tag = "[BLOCKED]"
            parts.append(f"{pair}:{best_route}={best_net_pct:.4f}%{blocked_tag}")
    return " | ".join(parts) if parts else "empty"


def _parse_latency_profiles(sim_cfg: dict[str, Any]) -> dict[str, ExchangeLatencyProfile]:
    """Parse per-exchange latency profiles from `simulation.exchanges` config."""
    profiles: dict[str, ExchangeLatencyProfile] = {}
    for ex_name, raw_prof in dict(sim_cfg.get("exchanges", {})).items():
        prof_cfg = dict(raw_prof) if isinstance(raw_prof, dict) else {}
        base_proc_raw = prof_cfg.get("base_order_processing_ms")
        base_order_processing_ms = (
            _parse_config_decimal(
                base_proc_raw,
                f"simulation.exchanges.{ex_name}.base_order_processing_ms",
            )
            if base_proc_raw is not None
            else None
        )
        profiles[str(ex_name).lower()] = ExchangeLatencyProfile(
            base_network_rtt_ms=int(prof_cfg.get("base_network_rtt_ms", 50)),
            base_feed_delay_ms=int(prof_cfg.get("base_feed_delay_ms", 15)),
            order_processing_ms=int(prof_cfg.get("order_processing_ms", 25)),
            fallback_jitter_ms=int(prof_cfg.get("fallback_jitter_ms", 16)),
            base_order_processing_ms=base_order_processing_ms,
        )
    return profiles


def _build_simulation_components(
    config: dict[str, Any],
) -> tuple[LatencyModel | None, OrderBookFillModel, bool]:
    """Build latency and order-book impact models from `simulation` config."""
    sim_cfg: dict[str, Any] = dict(config.get("simulation", {}))
    enabled = bool(sim_cfg.get("enabled", False))
    if not enabled:
        return None, InstantTopOfBookFillModel(), False

    telemetry_ttl_ms = int(sim_cfg.get("telemetry_ttl_ms", 60_000))
    latency_mode = str(sim_cfg.get("latency_mode", "live")).strip().lower()
    min_live_rtt_samples = max(1, int(sim_cfg.get("min_live_rtt_samples", 5)))
    rtt_window_size = max(1, int(sim_cfg.get("rtt_window_size", 25)))
    _ = max(1, int(sim_cfg.get("clock_offset_window_size", 9)))
    load_processing_scale_ms = _parse_config_decimal(
        sim_cfg.get("load_processing_scale_ms", "0"),
        "simulation.load_processing_scale_ms",
    )
    top_of_book_liquidity_ratio = _parse_config_decimal(
        sim_cfg.get("top_of_book_liquidity_ratio", "1"),
        "simulation.top_of_book_liquidity_ratio",
    )
    min_top_of_book_liquidity_ratio = _parse_config_decimal(
        sim_cfg.get("min_top_of_book_liquidity_ratio", "0.10"),
        "simulation.min_top_of_book_liquidity_ratio",
    )
    queue_haircut_rate_scale = _parse_config_decimal(
        sim_cfg.get("queue_haircut_rate_scale", "0"),
        "simulation.queue_haircut_rate_scale",
    )
    level_step_bps = _parse_config_decimal(
        sim_cfg.get("book_level_step_bps", "2"),
        "simulation.book_level_step_bps",
    )
    partial_fill_only = bool(sim_cfg.get("partial_fill_only", False))
    max_depth_multiplier = _parse_config_decimal(
        sim_cfg.get("max_depth_multiplier", "20"),
        "simulation.max_depth_multiplier",
    )
    seed_raw = sim_cfg.get("seed")
    seed = int(seed_raw) if seed_raw is not None else None

    profiles = _parse_latency_profiles(sim_cfg)

    latency_model = HybridLatencyModel(
        profiles=profiles,
        telemetry_ttl_ms=telemetry_ttl_ms,
        seed=seed,
        latency_mode=latency_mode,
        min_live_rtt_samples=min_live_rtt_samples,
        rtt_window_size=rtt_window_size,
        load_processing_scale_ms=load_processing_scale_ms,
    )
    use_l2_orderbook = bool(sim_cfg.get("use_l2_orderbook", True))
    fill_model: OrderBookFillModel = (
        RealOrderBookFillModel(
            top_of_book_liquidity_ratio=top_of_book_liquidity_ratio,
            min_top_of_book_liquidity_ratio=min_top_of_book_liquidity_ratio,
            queue_haircut_rate_scale=queue_haircut_rate_scale,
        )
        if use_l2_orderbook
        else DepthAwareSlippageFillModel(
            level_step_bps=level_step_bps,
            partial_fill_only=partial_fill_only,
            max_depth_multiplier=max_depth_multiplier,
        )
    )
    return latency_model, fill_model, True


def _parse_wallet_overrides(sim_cfg: dict[str, Any]) -> list[CoinTransferRules]:
    """Parse static wallet deposit/withdrawal overrides from `simulation.wallet_overrides`."""
    parsed: list[CoinTransferRules] = []
    overrides = sim_cfg.get("wallet_overrides")
    if isinstance(overrides, dict):
        for ex_name, assets_map in overrides.items():
            if not isinstance(assets_map, dict):
                continue
            for asset_name, flags in assets_map.items():
                if not isinstance(flags, dict):
                    continue
                parsed.append(
                    CoinTransferRules(
                        exchange=str(ex_name).lower(),
                        asset=str(asset_name).upper(),
                        deposit_enabled=bool(flags.get("deposit", True)),
                        withdraw_enabled=bool(flags.get("withdraw", True)),
                        withdraw_status_known=True,
                    )
                )
    return parsed


def _resolve_transfer_flags(config: dict[str, Any]) -> tuple[bool, bool, bool]:
    """Resolve `(enforce_wallet_transfer_checks, effective_require_open, effective_block_suspended)`."""
    mode = str(config.get("mode", "shadow")).lower()
    risk_cfg = dict(config.get("risk", {}))
    sim_cfg = dict(config.get("simulation", {}))

    require_open_transfers = bool(sim_cfg.get("require_open_transfers", True))
    if "enforce_wallet_transfer_checks" in risk_cfg:
        enforce_wallet_transfer_checks = bool(risk_cfg["enforce_wallet_transfer_checks"])
    else:
        enforce_wallet_transfer_checks = require_open_transfers
    if mode != "shadow":
        enforce_wallet_transfer_checks = True

    effective_require_open = require_open_transfers and enforce_wallet_transfer_checks
    effective_block_suspended = (
        bool(sim_cfg.get("block_on_suspended_transfers", True))
        and enforce_wallet_transfer_checks
    )
    return enforce_wallet_transfer_checks, effective_require_open, effective_block_suspended


def _parse_withdrawal_fee_overrides(
    sim_cfg: dict[str, Any],
) -> dict[tuple[str, str, str], Decimal]:
    """Parse flat withdrawal fee overrides (`exchange -> asset -> network -> fee_str`)."""
    parsed: dict[tuple[str, str, str], Decimal] = {}
    raw_overrides = sim_cfg.get("withdrawal_fee_overrides")
    if not isinstance(raw_overrides, dict):
        return parsed
    for ex_name, assets_map in raw_overrides.items():
        if not isinstance(assets_map, dict):
            continue
        for asset_name, nets_map in assets_map.items():
            if not isinstance(nets_map, dict):
                continue
            for net_name, fee_val in nets_map.items():
                parsed[(str(ex_name).lower(), str(asset_name).upper(), str(net_name).upper())] = (
                    _parse_config_decimal(
                        fee_val,
                        f"simulation.withdrawal_fee_overrides.{ex_name}.{asset_name}.{net_name}",
                    )
                )
    return parsed


def _build_rules_registry(config: dict[str, Any]) -> ExchangeRulesRegistry | None:
    """Build ExchangeRulesRegistry from `simulation` config when realism features are active."""
    sim_cfg: dict[str, Any] = dict(config.get("simulation", {}))
    enabled = bool(sim_cfg.get("enabled", False))
    use_exchange_rules = bool(sim_cfg.get("enforce_exchange_rules", enabled))
    if not use_exchange_rules:
        return None

    _, _, effective_block_suspended = _resolve_transfer_flags(config)
    registry = ExchangeRulesRegistry(
        assume_withdraw_matches_deposit_when_unknown=bool(
            sim_cfg.get("assume_withdraw_matches_deposit_when_unknown", True)
        ),
        default_exchange_withdraw_processing_ms=int(
            sim_cfg.get("withdraw_processing_ms", 90_000)
        ),
        block_on_suspended_transfers=effective_block_suspended,
    )
    registry.replace_wallet_overrides(_parse_wallet_overrides(sim_cfg))
    registry.replace_withdrawal_fee_overrides(_parse_withdrawal_fee_overrides(sim_cfg))
    return registry


def _build_rest_simulator(
    config: dict[str, Any],
    rules_registry: ExchangeRulesRegistry | None,
) -> tuple[SimulatedRestOrderClient | None, RestRateLimiter | None]:
    """Build Shadow Mode REST order dispatcher and per-exchange rate limiter."""
    sim_cfg: dict[str, Any] = dict(config.get("simulation", {}))
    if not bool(sim_cfg.get("enabled", False)):
        return None, None
    if not bool(sim_cfg.get("rest_simulation_enabled", False)):
        return None, None

    order_type = str(sim_cfg.get("order_type", "limit_ioc")).strip().lower()
    limits: dict[str, ExchangeRestLimitConfig] = {
        "binance": ExchangeRestLimitConfig(max_orders=50, window_ms=10_000),
        "bybit": ExchangeRestLimitConfig(max_orders=100, window_ms=5_000),
    }
    for ex_name, raw_prof in dict(sim_cfg.get("exchanges", {})).items():
        if not isinstance(raw_prof, dict):
            continue
        ex_key = str(ex_name).lower()
        base_cfg = limits.get(ex_key, ExchangeRestLimitConfig())
        limits[ex_key] = ExchangeRestLimitConfig(
            max_orders=int(raw_prof.get("rest_max_orders", base_cfg.max_orders)),
            window_ms=int(raw_prof.get("rest_window_ms", base_cfg.window_ms)),
        )

    rate_limiter = RestRateLimiter(limits=limits)
    seed_raw = sim_cfg.get("seed")
    seed = int(seed_raw) if seed_raw is not None else None
    rest_client = SimulatedRestOrderClient(
        rules_registry=rules_registry,
        rate_limiter=rate_limiter,
        order_type=order_type,
        transient_5xx_bps=int(sim_cfg.get("rest_transient_5xx_bps", 0)),
        timeout_bps=int(sim_cfg.get("rest_timeout_bps", 0)),
        timeout_fill_prob_bps=int(sim_cfg.get("rest_timeout_fill_prob_bps", 5_000)),
        seed=seed,
    )
    return rest_client, rate_limiter


async def _execute_with_optional_quotes(
    executor: ExecutionEngine,
    signal: TradeSignal,
    *,
    buy_quote: Quote | None = None,
    sell_quote: Quote | None = None,
    buy_book: OrderBookSnapshot | None = None,
    sell_book: OrderBookSnapshot | None = None,
    submitted_buy_price: Decimal | None = None,
    submitted_sell_price: Decimal | None = None,
    now_ms: int | None = None,
    update_rate: Decimal | None = None,
) -> ExecutionResult:
    """Invoke `execute_arbitrage` passing arrival quotes/books if supported."""
    execute_fn = executor.execute_arbitrage
    try:
        params = inspect.signature(execute_fn).parameters
        kwargs: dict[str, Any] = {}
        if "buy_quote" in params:
            kwargs["buy_quote"] = buy_quote
        if "sell_quote" in params:
            kwargs["sell_quote"] = sell_quote
        if "buy_book" in params:
            kwargs["buy_book"] = buy_book
        if "sell_book" in params:
            kwargs["sell_book"] = sell_book
        if "submitted_buy_price" in params and submitted_buy_price is not None:
            kwargs["submitted_buy_price"] = submitted_buy_price
        if "submitted_sell_price" in params and submitted_sell_price is not None:
            kwargs["submitted_sell_price"] = submitted_sell_price
        if "now_ms" in params and now_ms is not None:
            kwargs["now_ms"] = now_ms
        if "update_rate" in params and update_rate is not None:
            kwargs["update_rate"] = update_rate
        if kwargs:
            return await execute_fn(signal, **kwargs)
    except (TypeError, ValueError):
        pass
    return await execute_fn(signal)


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

    if result.success:
        risk_manager.record_trade(result.timestamp_ms)
        if cooldown_tracker is not None:
            cooldown_tracker.record_success(original_signal, result.timestamp_ms)
        if market_state is not None and result.volume > Decimal("0"):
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
        latency_tag = (
            f" | lat_ms={buy_latency_ms}/{sell_latency_ms}"
            if buy_latency_ms is not None and sell_latency_ms is not None
            else ""
        )
        logger.info(
            "Paper trade executed & saved | id={} | pair={} | route={}->{} | "
            "vol={} | buy={} | sell={} | fees_usdt={} | net_pnl_usdt={}{}",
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
    else:
        if cooldown_tracker is not None:
            cooldown_tracker.record_failure(original_signal, result.timestamp_ms)
        logger.warning(
            "Paper trade failed & recorded | id={} | pair={} | route={}->{} | error={}",
            result.signal_id,
            original_signal.pair,
            result.buy_exchange,
            result.sell_exchange,
            result.error_message,
        )
    return result


def _check_route_feeds_ready(
    signal: TradeSignal,
    *,
    latency_model: LatencyModel | None,
    require_live_telemetry: bool,
    max_ws_rtt_ms: int | None,
    now_ms: int,
) -> tuple[bool, str | None]:
    """Verify both buy and sell exchange feeds are healthy and within RTT limits."""
    if latency_model is None:
        return True, None
    for ex in (signal.buy_exchange, signal.sell_exchange):
        ready, reason = latency_model.is_exchange_ready(
            ex,
            now_ms=now_ms,
            require_live_telemetry=require_live_telemetry,
            max_rtt_ms=max_ws_rtt_ms,
        )
        if not ready:
            return False, reason
    return True, None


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
) -> ExecutionResult | None:
    """Execute or schedule the processing pipeline for a single incoming market quote."""
    market_state.update_quote(quote)
    if orderbook is not None:
        market_state.update_orderbook(orderbook)
    now_ms = int(time.time() * 1000)

    if scheduler is not None and scheduler.has_pending_for_pair(quote.symbol):
        return None

    get_balances_fn = getattr(executor, "get_balances", None)
    exchange_balances = get_balances_fn() if callable(get_balances_fn) else None
    eval_params = inspect.signature(strategy.evaluate).parameters
    if "exchange_balances" in eval_params:
        trade_signal = strategy.evaluate(
            market_state,
            quote.symbol,
            exchange_balances=exchange_balances,
        )
    else:
        trade_signal = strategy.evaluate(market_state, quote.symbol)
    if trade_signal is None:
        return None

    if cooldown_tracker is not None and cooldown_tracker.is_in_cooldown(trade_signal, now_ms):
        return None

    feeds_ok, feed_reason = _check_route_feeds_ready(
        trade_signal,
        latency_model=latency_model,
        require_live_telemetry=require_live_feed_health,
        max_ws_rtt_ms=max_ws_rtt_ms,
        now_ms=now_ms,
    )
    if not feeds_ok:
        if cooldown_tracker is not None:
            cooldown_tracker.record_failure(trade_signal, now_ms)
        logger.warning(
            "TradeSignal blocked (exchange feed unhealthy/stale) | pair={} | route={}->{} | reason={}",
            trade_signal.pair,
            trade_signal.buy_exchange,
            trade_signal.sell_exchange,
            feed_reason,
        )
        return None

    enforce_transfers = require_open_transfers and getattr(
        risk_manager, "enforce_wallet_transfer_checks", True
    )
    if enforce_transfers and rules_registry is not None:
        transferable, block_reason = rules_registry.is_pair_transferable(
            pair=trade_signal.pair,
            buy_exchange=trade_signal.buy_exchange,
            sell_exchange=trade_signal.sell_exchange,
            require_known_wallets=require_known_wallets,
        )
        if not transferable:
            if cooldown_tracker is not None:
                cooldown_tracker.record_failure(trade_signal, now_ms)
            logger.warning(
                "TradeSignal blocked (wallet transfers suspended) | pair={} | route={}->{} | reason={}",
                trade_signal.pair,
                trade_signal.buy_exchange,
                trade_signal.sell_exchange,
                block_reason,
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

    eff_min_spread: Decimal | None = None
    eff_spread_fn = getattr(strategy, "get_effective_min_spread_pct", None)
    if callable(eff_spread_fn):
        eff_min_spread = eff_spread_fn(
            trade_signal.pair,
            trade_signal.buy_exchange,
            trade_signal.sell_exchange,
            exchange_balances,
        )
    val_params = inspect.signature(risk_manager.validate).parameters
    if "effective_min_spread_pct" in val_params and eff_min_spread is not None:
        if not risk_manager.validate(
            trade_signal,
            record_trade=False,
            effective_min_spread_pct=eff_min_spread,
        ):
            return None
    elif not risk_manager.validate(trade_signal, record_trade=False):
        return None

    if scheduler is not None:
        pending = scheduler.submit(trade_signal, now_ms, market_state=market_state)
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
    result = await _execute_with_optional_quotes(
        executor,
        trade_signal,
        buy_quote=buy_quote,
        sell_quote=sell_quote,
        buy_book=buy_book,
        sell_book=sell_book,
        now_ms=now_ms,
    )
    return await _finalize_execution_result(
        result,
        original_signal=trade_signal,
        risk_manager=risk_manager,
        repository=repository,
        cooldown_tracker=cooldown_tracker,
        market_state=market_state,
    )


async def run_engine(
    config: dict[str, Any],
    *,
    config_path: str | Path | None = None,
    redis_bus: MessageBus | None = None,
    executor: ExecutionEngine | None = None,
    repository: TradeRepository | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Subscribe to `market:quotes` and run the arbitrage engine until shutdown."""
    mode = str(config.get("mode", "shadow")).lower()
    if mode != "shadow":
        raise ValueError(
            f"Unsupported execution mode '{mode}'. v0.1 strictly enforces 'shadow' mode."
        )

    exchanges: list[str] = [str(ex).lower() for ex in config.get("exchanges", ["binance", "bybit"])]
    pairs: list[str] = [str(p) for p in config.get("pairs", ["SOL/USDT", "LINK/USDT", "ARB/USDT"])]

    risk_cfg: dict[str, Any] = dict(config.get("risk", {}))
    min_spread_pct = _parse_config_decimal(
        risk_cfg.get("min_spread_pct", "0.05"),
        "risk.min_spread_pct",
    )
    inventory_skew_max_bps = _parse_config_decimal(
        risk_cfg.get("inventory_skew_max_bps", "0"),
        "risk.inventory_skew_max_bps",
    )
    max_quote_age_ms = int(risk_cfg.get("max_quote_age_ms", 2000))
    max_quote_skew_raw = risk_cfg.get("max_quote_skew_ms")
    max_quote_skew_ms = int(max_quote_skew_raw) if max_quote_skew_raw is not None else None
    min_depth_multiplier = _parse_config_decimal(
        risk_cfg.get("min_depth_multiplier", "1"),
        "risk.min_depth_multiplier",
    )
    max_trades_per_min = int(risk_cfg.get("max_trades_per_min", 10))
    trade_size_usdt = _parse_config_decimal(
        risk_cfg.get("default_trade_size_usdt", "50.0"),
        "risk.default_trade_size_usdt",
    )
    pair_cooldown_ms = int(risk_cfg.get("pair_cooldown_ms", 0))
    same_quote_cooldown_ms = int(risk_cfg.get("same_quote_cooldown_ms", 0))
    failure_cooldown_ms = int(risk_cfg.get("failure_cooldown_ms", 0))

    paper_cfg: dict[str, Any] = dict(config.get("paper", {}))
    initial_usdt_balance = _parse_config_decimal(
        paper_cfg.get("initial_usdt_balance", "1000"),
        "paper.initial_usdt_balance",
    )
    initial_crypto_balance = _parse_config_decimal(
        paper_cfg.get("initial_crypto_balance", "1000"),
        "paper.initial_crypto_balance",
    )
    initial_crypto_value_raw = paper_cfg.get("initial_crypto_value_usdt")
    initial_crypto_value_usdt = (
        _parse_config_decimal(initial_crypto_value_raw, "paper.initial_crypto_value_usdt")
        if initial_crypto_value_raw is not None
        else None
    )
    auto_rebalance = bool(paper_cfg.get("auto_rebalance", False))
    rebalance_delay_ms = int(paper_cfg.get("rebalance_delay_ms", 0))
    rebalance_fee_pct = _parse_config_decimal(
        paper_cfg.get("rebalance_fee_pct", "0"),
        "paper.rebalance_fee_pct",
    )

    sim_cfg: dict[str, Any] = dict(config.get("simulation", {}))
    telemetry_sync_interval_ms = int(sim_cfg.get("telemetry_sync_interval_ms", 1000))
    mtm_snapshot_interval_sec = max(1, int(sim_cfg.get("mtm_snapshot_interval_sec", 60)))
    max_ws_rtt_ms = max(100, int(sim_cfg.get("max_ws_rtt_ms", 1500)))
    abort_if_unprofitable_on_arrival = bool(
        sim_cfg.get("abort_if_unprofitable_on_arrival", False)
    )
    unwind_one_leg = bool(sim_cfg.get("unwind_one_leg", False))
    delayed_one_leg_unwind = bool(sim_cfg.get("delayed_one_leg_unwind", False))
    (
        enforce_wallet_transfer_checks,
        effective_require_open_transfers,
        _,
    ) = _resolve_transfer_flags(config)
    order_type = str(sim_cfg.get("order_type", "market")).strip().lower()
    ioc_slippage_bps = _parse_config_decimal(
        sim_cfg.get("ioc_slippage_bps", "0"),
        "simulation.ioc_slippage_bps",
    )
    fee_currency_mode = str(sim_cfg.get("fee_currency_mode", "quote_always")).strip().lower()
    latency_model, fill_model, simulation_enabled = _build_simulation_components(config)
    rules_registry = _build_rules_registry(config)
    rest_client, rest_rate_limiter = _build_rest_simulator(config, rules_registry)

    fees_cfg: dict[str, Any] = dict(config.get("fees", {}))
    default_taker_fee = _parse_config_decimal(
        fees_cfg.get("default_taker_fee", "0.001"),
        "fees.default_taker_fee",
    )
    exchange_fees: dict[str, Decimal] = {
        str(ex).lower(): _parse_config_decimal(val, f"fees.exchanges.{ex}")
        for ex, val in dict(fees_cfg.get("exchanges", {})).items()
    }

    storage_cfg: dict[str, Any] = dict(config.get("storage", {}))
    db_path = os.environ.get("DB_PATH") or str(storage_cfg.get("db_path", "data/trades.db"))

    redis_cfg: dict[str, Any] = dict(config.get("redis", {}))
    redis_url = os.environ.get("REDIS_URL") or str(
        redis_cfg.get("url", "redis://localhost:6379/0")
    )
    stream_name = str(redis_cfg.get("stream", "market:quotes"))

    owns_bus = redis_bus is None
    bus: MessageBus = (
        redis_bus
        if redis_bus is not None
        else RedisBus(redis_url=redis_url, stream=stream_name)
    )
    fetch_latencies_fn = getattr(bus, "fetch_exchange_latencies", None)
    fetch_rules_fn = getattr(bus, "fetch_exchange_rules", None)
    fetch_wallets_fn = getattr(bus, "fetch_wallet_statuses", None)
    expect_live_wallet_metadata = (
        simulation_enabled
        and bool(sim_cfg.get("rest_metadata_sync", True))
        and callable(fetch_wallets_fn)
    )
    expect_live_feed_health = (
        simulation_enabled
        and bool(sim_cfg.get("require_healthy_feeds", True))
        and callable(fetch_latencies_fn)
    )

    owns_repo = repository is None
    repo: TradeRepository = (
        repository
        if repository is not None
        else SqliteRepository(db_path=db_path)
    )
    if isinstance(repo, SqliteRepository):
        await repo.initialize()

    cumulative_net_pnl_usdt = Decimal("0")
    if isinstance(repo, SqliteRepository):
        startup_summary = await repo.get_profit_summary()
        cumulative_net_pnl_usdt = startup_summary.total_net_pnl_usdt

    exec_engine: ExecutionEngine = (
        executor
        if executor is not None
        else PaperExecutor(
            trade_size_usdt=trade_size_usdt,
            initial_usdt_balance=initial_usdt_balance,
            initial_crypto_balance=initial_crypto_balance,
            initial_crypto_value_usdt=initial_crypto_value_usdt,
            default_taker_fee=default_taker_fee,
            taker_fees=exchange_fees,
            exchanges=exchanges,
            pairs=pairs,
            auto_rebalance=auto_rebalance,
            fill_model=fill_model,
            rebalance_delay_ms=rebalance_delay_ms,
            rebalance_fee_pct=rebalance_fee_pct,
            unwind_one_leg=unwind_one_leg,
            rules_registry=rules_registry,
            rest_client=rest_client,
            order_type=order_type,
            ioc_slippage_bps=ioc_slippage_bps,
            fee_currency_mode=fee_currency_mode,
            require_open_transfers=effective_require_open_transfers,
            require_known_wallets=expect_live_wallet_metadata,
        )
    )

    market_state = MarketState()
    strategy = ArbitrageStrategy(
        min_spread_pct=min_spread_pct,
        max_quote_age_ms=max_quote_age_ms,
        trade_size_usdt=trade_size_usdt,
        default_taker_fee=default_taker_fee,
        taker_fees=exchange_fees,
        exchanges=exchanges,
        max_quote_skew_ms=max_quote_skew_ms,
        min_depth_multiplier=min_depth_multiplier,
        inventory_skew_max_bps=inventory_skew_max_bps,
    )
    risk_manager = RiskManager(
        min_spread_pct=min_spread_pct,
        max_trades_per_min=max_trades_per_min,
        trade_size_usdt=trade_size_usdt,
        enforce_wallet_transfer_checks=enforce_wallet_transfer_checks,
    )
    cooldown_tracker = TradeCooldownTracker(
        pair_cooldown_ms=pair_cooldown_ms,
        same_quote_cooldown_ms=same_quote_cooldown_ms,
        failure_cooldown_ms=failure_cooldown_ms,
    )
    scheduler = (
        ExecutionScheduler(
            latency_model=latency_model,
            default_taker_fee=default_taker_fee,
            taker_fees=exchange_fees,
            trade_size_usdt=trade_size_usdt,
            market_state=market_state,
        )
        if simulation_enabled and latency_model is not None
        else None
    )

    shutdown_event = stop_event if stop_event is not None else asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handle_shutdown(sig: signal.Signals) -> None:
        if not shutdown_event.is_set():
            logger.info("Received signal {}; shutting down Engine gracefully...", sig.name)
            shutdown_event.set()

    def _handle_profit_report() -> None:
        logger.info(
            "On-demand profit counter | cumulative_net_pnl_usdt={}",
            cumulative_net_pnl_usdt,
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
    pending_config_reload = False
    last_rest_updated_by_ex: dict[str, int] = {}

    def _apply_reloaded_config(reloaded: dict[str, Any]) -> None:
        nonlocal min_spread_pct, max_quote_age_ms, max_trades_per_min, trade_size_usdt
        nonlocal telemetry_sync_interval_ms, max_ws_rtt_ms, abort_if_unprofitable_on_arrival
        nonlocal delayed_one_leg_unwind, mtm_snapshot_interval_sec
        nonlocal enforce_wallet_transfer_checks, effective_require_open_transfers
        nonlocal expect_live_wallet_metadata, expect_live_feed_health

        new_mode = str(reloaded.get("mode", "shadow")).lower()
        if new_mode != "shadow":
            logger.error("Rejected config reload: unsupported mode '{}'", new_mode)
            return

        r_cfg = dict(reloaded.get("risk", {}))
        p_cfg = dict(reloaded.get("paper", {}))
        s_cfg = dict(reloaded.get("simulation", {}))
        f_cfg = dict(reloaded.get("fees", {}))

        min_spread_pct = _parse_config_decimal(
            r_cfg.get("min_spread_pct", "0.05"),
            "risk.min_spread_pct",
        )
        new_inventory_skew_max_bps = _parse_config_decimal(
            r_cfg.get("inventory_skew_max_bps", "0"),
            "risk.inventory_skew_max_bps",
        )
        max_quote_age_ms = int(r_cfg.get("max_quote_age_ms", 2000))
        new_skew_raw = r_cfg.get("max_quote_skew_ms")
        new_max_quote_skew_ms = int(new_skew_raw) if new_skew_raw is not None else None
        new_min_depth_multiplier = _parse_config_decimal(
            r_cfg.get("min_depth_multiplier", "1"),
            "risk.min_depth_multiplier",
        )
        max_trades_per_min = int(r_cfg.get("max_trades_per_min", 10))
        trade_size_usdt = _parse_config_decimal(
            r_cfg.get("default_trade_size_usdt", "50.0"),
            "risk.default_trade_size_usdt",
        )
        telemetry_sync_interval_ms = int(s_cfg.get("telemetry_sync_interval_ms", 1000))
        mtm_snapshot_interval_sec = max(1, int(s_cfg.get("mtm_snapshot_interval_sec", 60)))
        max_ws_rtt_ms = max(100, int(s_cfg.get("max_ws_rtt_ms", 1500)))
        abort_if_unprofitable_on_arrival = bool(
            s_cfg.get("abort_if_unprofitable_on_arrival", False)
        )
        delayed_one_leg_unwind = bool(s_cfg.get("delayed_one_leg_unwind", False))
        new_top_ratio = _parse_config_decimal(
            s_cfg.get("top_of_book_liquidity_ratio", "1"),
            "simulation.top_of_book_liquidity_ratio",
        )
        new_min_top_ratio = _parse_config_decimal(
            s_cfg.get("min_top_of_book_liquidity_ratio", "0.10"),
            "simulation.min_top_of_book_liquidity_ratio",
        )
        new_queue_rate_scale = _parse_config_decimal(
            s_cfg.get("queue_haircut_rate_scale", "0"),
            "simulation.queue_haircut_rate_scale",
        )
        update_fill_fn = getattr(fill_model, "update_parameters", None)
        if callable(update_fill_fn):
            update_fill_fn(
                top_of_book_liquidity_ratio=new_top_ratio,
                min_top_of_book_liquidity_ratio=new_min_top_ratio,
                queue_haircut_rate_scale=new_queue_rate_scale,
            )
        if rest_client is not None:
            rest_client.update_parameters(
                order_type=str(s_cfg.get("order_type", "limit_ioc")).strip().lower(),
                transient_5xx_bps=int(s_cfg.get("rest_transient_5xx_bps", 0)),
                timeout_bps=int(s_cfg.get("rest_timeout_bps", 0)),
                timeout_fill_prob_bps=int(s_cfg.get("rest_timeout_fill_prob_bps", 5_000)),
            )
        new_latency_mode = str(s_cfg.get("latency_mode", "live")).strip().lower()
        new_min_live_rtt_samples = max(1, int(s_cfg.get("min_live_rtt_samples", 5)))
        new_rtt_window_size = max(1, int(s_cfg.get("rtt_window_size", 25)))
        _ = max(1, int(s_cfg.get("clock_offset_window_size", 9)))
        new_telemetry_ttl_ms = int(s_cfg.get("telemetry_ttl_ms", 60_000))
        new_load_processing_scale_ms = _parse_config_decimal(
            s_cfg.get("load_processing_scale_ms", "0"),
            "simulation.load_processing_scale_ms",
        )
        new_latency_profiles = _parse_latency_profiles(s_cfg)
        update_latency_fn = getattr(latency_model, "update_parameters", None)
        if latency_model is not None and callable(update_latency_fn):
            update_latency_fn(
                profiles=new_latency_profiles,
                telemetry_ttl_ms=new_telemetry_ttl_ms,
                latency_mode=new_latency_mode,
                min_live_rtt_samples=new_min_live_rtt_samples,
                rtt_window_size=new_rtt_window_size,
                load_processing_scale_ms=new_load_processing_scale_ms,
            )
        new_default_fee = _parse_config_decimal(
            f_cfg.get("default_taker_fee", "0.001"),
            "fees.default_taker_fee",
        )
        new_ex_fees: dict[str, Decimal] = {
            str(ex).lower(): _parse_config_decimal(val, f"fees.exchanges.{ex}")
            for ex, val in dict(f_cfg.get("exchanges", {})).items()
        }

        (
            enforce_wallet_transfer_checks,
            effective_require_open_transfers,
            new_block_suspended,
        ) = _resolve_transfer_flags(reloaded)
        expect_live_wallet_metadata = (
            simulation_enabled
            and bool(s_cfg.get("rest_metadata_sync", True))
            and callable(fetch_wallets_fn)
        )
        expect_live_feed_health = (
            simulation_enabled
            and bool(s_cfg.get("require_healthy_feeds", True))
            and callable(fetch_latencies_fn)
        )

        risk_manager.update_parameters(
            min_spread_pct=min_spread_pct,
            max_trades_per_min=max_trades_per_min,
            trade_size_usdt=trade_size_usdt,
            enforce_wallet_transfer_checks=enforce_wallet_transfer_checks,
        )
        update_strat_fn = getattr(strategy, "update_parameters", None)
        if callable(update_strat_fn):
            update_strat_fn(
                min_spread_pct=min_spread_pct,
                max_quote_age_ms=max_quote_age_ms,
                trade_size_usdt=trade_size_usdt,
                default_taker_fee=new_default_fee,
                taker_fees=new_ex_fees,
                max_quote_skew_ms=new_max_quote_skew_ms,
                min_depth_multiplier=new_min_depth_multiplier,
                inventory_skew_max_bps=new_inventory_skew_max_bps,
            )
        cooldown_tracker.update_intervals(
            pair_cooldown_ms=int(r_cfg.get("pair_cooldown_ms", 0)),
            same_quote_cooldown_ms=int(r_cfg.get("same_quote_cooldown_ms", 0)),
            failure_cooldown_ms=int(r_cfg.get("failure_cooldown_ms", 0)),
        )
        if rules_registry is not None:
            rules_registry.set_block_on_suspended_transfers(new_block_suspended)
            rules_registry.replace_wallet_overrides(_parse_wallet_overrides(s_cfg))
            rules_registry.replace_withdrawal_fee_overrides(
                _parse_withdrawal_fee_overrides(s_cfg)
            )

        update_exec_fn = getattr(exec_engine, "update_parameters", None)
        if callable(update_exec_fn):
            update_exec_fn(
                trade_size_usdt=trade_size_usdt,
                default_taker_fee=new_default_fee,
                taker_fees=new_ex_fees,
                auto_rebalance=bool(p_cfg.get("auto_rebalance", False)),
                rebalance_delay_ms=int(p_cfg.get("rebalance_delay_ms", 0)),
                rebalance_fee_pct=_parse_config_decimal(
                    p_cfg.get("rebalance_fee_pct", "0"),
                    "paper.rebalance_fee_pct",
                ),
                unwind_one_leg=bool(s_cfg.get("unwind_one_leg", False)),
                order_type=str(s_cfg.get("order_type", "market")).strip().lower(),
                ioc_slippage_bps=_parse_config_decimal(
                    s_cfg.get("ioc_slippage_bps", "0"),
                    "simulation.ioc_slippage_bps",
                ),
                fee_currency_mode=str(
                    s_cfg.get("fee_currency_mode", "quote_always")
                ).strip().lower(),
                require_open_transfers=effective_require_open_transfers,
                require_known_wallets=expect_live_wallet_metadata,
            )

        logger.info(
            "Reloaded configuration from {} | min_spread_pct={}% | trade_size_usdt={} | "
            "max_trades_per_min={} | enforce_wallet_transfer_checks={} | require_open_transfers={} | "
            "latency_mode={} | min_live_rtt_samples={}",
            resolved_config_path,
            min_spread_pct,
            trade_size_usdt,
            max_trades_per_min,
            enforce_wallet_transfer_checks,
            effective_require_open_transfers,
            new_latency_mode,
            new_min_live_rtt_samples,
        )

    def _handle_in_memory_reset() -> None:
        nonlocal cumulative_net_pnl_usdt, pending_config_reload
        market_state.clear()
        risk_manager.reset()
        cooldown_tracker.reset()
        if scheduler is not None:
            scheduler.clear()
        if latency_model is not None:
            latency_model.reset()
        last_rest_updated_by_ex.clear()
        if rest_rate_limiter is not None:
            rest_rate_limiter.reset()
        reset_balances_fn = getattr(exec_engine, "reset_balances", None)
        if callable(reset_balances_fn):
            reset_balances_fn()
        cumulative_net_pnl_usdt = Decimal("0")
        if resolved_config_path is not None:
            pending_config_reload = True
        logger.info(
            "Engine in-memory state and profit counter reset via SIGHUP (cumulative_net_pnl_usdt=0)"
        )

    if stop_event is None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handle_shutdown, sig)
            except NotImplementedError:
                try:
                    signal.signal(
                        sig,
                        lambda _signum, _frame, s=sig: loop.call_soon_threadsafe(
                            _handle_shutdown, s
                        ),
                    )
                except (ValueError, OSError):
                    logger.warning("Signal handler registration not supported for {}", sig.name)
        for sig, handler in (
            (getattr(signal, "SIGUSR1", None), _handle_profit_report),
            (getattr(signal, "SIGHUP", None), _handle_in_memory_reset),
        ):
            if sig is not None:
                try:
                    loop.add_signal_handler(sig, handler)
                except (NotImplementedError, ValueError):
                    pass

    in_flight_trade: asyncio.Task[ExecutionResult | None] | None = None
    stream_start_id = "$"

    fetch_events_fn = getattr(bus, "fetch_latest_market_events", None)
    fetch_latest_fn = getattr(bus, "fetch_latest_quotes", None)
    if callable(fetch_events_fn):
        try:
            bootstrap_events, latest_stream_id = await fetch_events_fn(count=500)
            loaded_count = 0
            for cached_quote, cached_book in bootstrap_events:
                if market_state.is_quote_fresh(cached_quote, max_quote_age_ms):
                    market_state.update_quote(cached_quote)
                    if cached_book is not None:
                        market_state.update_orderbook(cached_book)
                    loaded_count += 1
            if latest_stream_id is not None:
                stream_start_id = latest_stream_id
            if loaded_count > 0:
                logger.info(
                    "Bootstrapped MarketState with {} fresh quotes from Redis (resume_id={})",
                    loaded_count,
                    stream_start_id,
                )
        except Exception as exc:
            logger.warning("Redis MarketState bootstrap failed; starting empty: {}", exc)
    elif callable(fetch_latest_fn):
        try:
            bootstrap_quotes, latest_stream_id = await fetch_latest_fn(count=500)
            loaded_count = 0
            for cached_quote in bootstrap_quotes:
                if market_state.is_quote_fresh(cached_quote, max_quote_age_ms):
                    market_state.update_quote(cached_quote)
                    loaded_count += 1
            if latest_stream_id is not None:
                stream_start_id = latest_stream_id
            if loaded_count > 0:
                logger.info(
                    "Bootstrapped MarketState with {} fresh quotes from Redis (resume_id={})",
                    loaded_count,
                    stream_start_id,
                )
        except Exception as exc:
            logger.warning("Redis MarketState bootstrap failed; starting empty: {}", exc)

    def _open_market_subscription() -> tuple[Any, bool]:
        events_fn = getattr(bus, "subscribe_market_events", None)
        if callable(events_fn):
            try:
                sig = inspect.signature(events_fn)
                if "start_id" in sig.parameters:
                    return events_fn(start_id=stream_start_id), True
            except (TypeError, ValueError):
                pass
            return events_fn(), True

        subscribe_fn = bus.subscribe_quotes
        try:
            sig = inspect.signature(subscribe_fn)
            if "start_id" in sig.parameters:
                return subscribe_fn(start_id=stream_start_id), False
        except (TypeError, ValueError):
            pass
        return subscribe_fn(), False

    last_telemetry_sync_ms = 0
    process_transfers_fn = getattr(exec_engine, "process_pending_transfers", None)
    pop_rebalance_fees_fn = getattr(exec_engine, "pop_settled_rebalance_fees", None)
    save_rebalance_fee_fn = getattr(repo, "save_rebalance_fee", None)

    async def _flush_settled_rebalance_fees() -> None:
        nonlocal cumulative_net_pnl_usdt
        if not callable(pop_rebalance_fees_fn):
            return
        settled_fees = pop_rebalance_fees_fn()
        for fee in settled_fees:
            if callable(save_rebalance_fee_fn):
                await save_rebalance_fee_fn(
                    timestamp_ms=fee.timestamp_ms,
                    asset=fee.asset,
                    from_exchange=fee.from_exchange,
                    to_exchange=fee.to_exchange,
                    fee_amount=fee.fee_amount,
                    fee_usdt=fee.fee_usdt,
                )
            cumulative_net_pnl_usdt -= fee.fee_usdt
            logger.info(
                "Rebalance fee accounted | asset={} | from={} | to={} | fee_usdt={} | total_net_pnl_usdt={}",
                fee.asset,
                fee.from_exchange,
                fee.to_exchange,
                fee.fee_usdt,
                cumulative_net_pnl_usdt,
            )

    async def _sync_latency_telemetry(now_ms: int, *, force: bool = False) -> None:
        nonlocal last_telemetry_sync_ms
        effective_interval = telemetry_sync_interval_ms
        if rules_registry is not None and (
            not rules_registry.list_symbol_rules() or not rules_registry.list_wallet_rules()
        ):
            effective_interval = min(telemetry_sync_interval_ms, 500)
        if not force and (now_ms - last_telemetry_sync_ms) < effective_interval:
            return
        last_telemetry_sync_ms = now_ms

        if callable(fetch_latencies_fn):
            try:
                telemetry_map = await fetch_latencies_fn()
                for ex_name, metrics in telemetry_map.items():
                    if not isinstance(metrics, dict):
                        continue
                    clock_offset_raw = metrics.get("clock_offset_ms")
                    if clock_offset_raw is not None and not isinstance(clock_offset_raw, bool):
                        market_state.set_clock_offset(ex_name, int(clock_offset_raw))

                    if latency_model is None:
                        continue
                    rtt_raw = metrics.get("network_rtt_ms")
                    feed_raw = metrics.get("feed_delay_ms")
                    rest_rtt_raw = metrics.get("rest_rtt_ms")
                    rest_samples_raw = metrics.get("rest_rtt_samples")
                    updated_raw = metrics.get("updated_at_ms")
                    rest_updated_raw = metrics.get("rest_updated_at_ms")
                    healthy_raw = metrics.get("healthy")
                    unhealthy_reason_raw = metrics.get("unhealthy_reason")

                    parsed_rest_samples: list[int] | None = None
                    if isinstance(rest_samples_raw, list):
                        parsed_rest_samples = [
                            int(s)
                            for s in rest_samples_raw
                            if not isinstance(s, bool) and isinstance(s, (int, str))
                        ]

                    ex_key = ex_name.lower()
                    rest_ts = int(rest_updated_raw) if rest_updated_raw is not None else None
                    scalar_rest_rtt = int(rest_rtt_raw) if rest_rtt_raw is not None else None
                    if parsed_rest_samples is None and scalar_rest_rtt is not None and rest_ts is not None:
                        if last_rest_updated_by_ex.get(ex_key) == rest_ts:
                            scalar_rest_rtt = None
                        else:
                            last_rest_updated_by_ex[ex_key] = rest_ts
                    elif rest_ts is not None:
                        last_rest_updated_by_ex[ex_key] = rest_ts

                    latency_model.record_measurement(
                        ex_name,
                        network_rtt_ms=int(rtt_raw) if rtt_raw is not None else None,
                        feed_delay_ms=int(feed_raw) if feed_raw is not None else None,
                        rest_rtt_ms=scalar_rest_rtt,
                        rest_rtt_samples=parsed_rest_samples,
                        timestamp_ms=int(updated_raw) if updated_raw is not None else now_ms,
                        rest_timestamp_ms=rest_ts,
                        healthy=bool(healthy_raw) if healthy_raw is not None else None,
                        unhealthy_reason=(
                            str(unhealthy_reason_raw)
                            if unhealthy_reason_raw is not None
                            else None
                        ),
                    )
            except Exception as exc:
                logger.debug("Redis latency telemetry sync skipped: {}", exc)

        if rules_registry is not None and callable(fetch_rules_fn):
            try:
                fetched_rules = await fetch_rules_fn()
                for rule in fetched_rules:
                    rules_registry.update_symbol_rules(rule)
            except Exception as exc:
                logger.debug("Redis exchange rules sync skipped: {}", exc)

        if rules_registry is not None and callable(fetch_wallets_fn):
            try:
                fetched_wallets = await fetch_wallets_fn()
                for wallet_rule in fetched_wallets:
                    rules_registry.update_wallet_rules(wallet_rule)
            except Exception as exc:
                logger.debug("Redis wallet status sync skipped: {}", exc)

    async def _settle_single_order(settled: SettledArbitrageOrder) -> ExecutionResult | None:
        nonlocal cumulative_net_pnl_usdt
        eff_signal = settled.effective_signal

        feeds_ok, feed_reason = _check_route_feeds_ready(
            eff_signal,
            latency_model=latency_model,
            require_live_telemetry=expect_live_feed_health,
            max_ws_rtt_ms=max_ws_rtt_ms,
            now_ms=settled.settled_at_ms,
        )
        if not feeds_ok:
            cooldown_tracker.record_failure(settled.original_signal, settled.settled_at_ms)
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
                settled.settled_at_ms - market_state.normalize_quote_timestamp_ms(leg_quote)
            ) > max_quote_age_ms:
                age_info = (
                    f"age_ms={settled.settled_at_ms - market_state.normalize_quote_timestamp_ms(leg_quote)}"
                    if leg_quote is not None
                    else "missing_quote"
                )
                cooldown_tracker.record_failure(settled.original_signal, settled.settled_at_ms)
                logger.warning(
                    "In-flight TradeSignal aborted (stale {} quote on arrival: {} > {}ms) | id={} | pair={}",
                    leg_label,
                    age_info,
                    max_quote_age_ms,
                    settled.order_id,
                    eff_signal.pair,
                )
                return None
        if effective_require_open_transfers and rules_registry is not None:
            transferable, block_reason = rules_registry.is_pair_transferable(
                pair=eff_signal.pair,
                buy_exchange=eff_signal.buy_exchange,
                sell_exchange=eff_signal.sell_exchange,
                require_known_wallets=expect_live_wallet_metadata,
            )
            if not transferable:
                cooldown_tracker.record_failure(settled.original_signal, settled.settled_at_ms)
                logger.warning(
                    "In-flight TradeSignal aborted (wallet transfers suspended) | id={} | pair={} | route={}->{} | reason={}",
                    settled.order_id,
                    eff_signal.pair,
                    eff_signal.buy_exchange,
                    eff_signal.sell_exchange,
                    block_reason,
                )
                return None
        if abort_if_unprofitable_on_arrival and eff_signal.buy_price > Decimal("0"):
            net_spread = strategy.calculate_net_spread(
                ask_a=eff_signal.buy_price,
                bid_b=eff_signal.sell_price,
                taker_fee_a=strategy.get_taker_fee(eff_signal.buy_exchange),
                taker_fee_b=strategy.get_taker_fee(eff_signal.sell_exchange),
            )
            arrival_net_pct = net_spread * Decimal("100")
            if arrival_net_pct < min_spread_pct:
                evaporated_res = ExecutionResult(
                    signal_id=settled.order_id,
                    buy_exchange=eff_signal.buy_exchange,
                    sell_exchange=eff_signal.sell_exchange,
                    executed_buy_price=eff_signal.buy_price,
                    executed_sell_price=eff_signal.sell_price,
                    volume=Decimal("0"),
                    net_pnl_usdt=Decimal("0"),
                    fees_total_usdt=Decimal("0"),
                    success=False,
                    error_message=(
                        f"Spread evaporated on arrival ({arrival_net_pct:.4f}% < {min_spread_pct}%)"
                    ),
                    timestamp_ms=settled.settled_at_ms,
                )
                return await _finalize_execution_result(
                    evaporated_res,
                    original_signal=settled.original_signal,
                    risk_manager=risk_manager,
                    repository=repo,
                    cooldown_tracker=cooldown_tracker,
                    buy_latency_ms=settled.buy_latency_ms,
                    sell_latency_ms=settled.sell_latency_ms,
                )

        update_rate = market_state.get_l2_update_rate(
            eff_signal.pair,
            now_ms=settled.settled_at_ms,
        )
        execute_primary_fn = getattr(exec_engine, "execute_primary_legs", None)
        if delayed_one_leg_unwind and scheduler is not None and callable(execute_primary_fn):
            result, deferred_ctx = await execute_primary_fn(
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
                if deferred_ctx.buy_vol > Decimal("0"):
                    market_state.consume_liquidity(
                        eff_signal.buy_exchange,
                        eff_signal.pair,
                        "buy",
                        deferred_ctx.buy_vol,
                    )
                if deferred_ctx.sell_vol > Decimal("0"):
                    market_state.consume_liquidity(
                        eff_signal.sell_exchange,
                        eff_signal.pair,
                        "sell",
                        deferred_ctx.sell_vol,
                    )
                pending_unwind = scheduler.schedule_unwind(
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
                    market_state=market_state,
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
            result = await _execute_with_optional_quotes(
                exec_engine,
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
            risk_manager=risk_manager,
            repository=repo,
            cooldown_tracker=cooldown_tracker,
            market_state=market_state,
            buy_latency_ms=settled.buy_latency_ms,
            sell_latency_ms=settled.sell_latency_ms,
        )
        await _flush_settled_rebalance_fees()
        if finalized.success:
            cumulative_net_pnl_usdt += finalized.net_pnl_usdt
            logger.info(
                "Cumulative net profit | total_net_pnl_usdt={}",
                cumulative_net_pnl_usdt,
            )
        return finalized

    async def _settle_single_unwind(settled_unwind: SettledUnwindOrder) -> ExecutionResult | None:
        nonlocal cumulative_net_pnl_usdt
        complete_fn = getattr(exec_engine, "complete_deferred_unwind", None)
        if not callable(complete_fn) or settled_unwind.context is None:
            return None
        unwind_rate = market_state.get_l2_update_rate(
            settled_unwind.pair,
            now_ms=settled_unwind.settled_at_ms,
        )
        result, unwind_vol = complete_fn(
            settled_unwind.context,
            unwind_quote=settled_unwind.unwind_quote,
            unwind_book=settled_unwind.unwind_book,
            now_ms=settled_unwind.settled_at_ms,
            update_rate=unwind_rate,
        )
        if unwind_vol > Decimal("0"):
            market_state.consume_liquidity(
                settled_unwind.exchange,
                settled_unwind.pair,
                settled_unwind.side,
                unwind_vol,
            )
        finalized = await _finalize_execution_result(
            result,
            original_signal=settled_unwind.original_signal,
            risk_manager=risk_manager,
            repository=repo,
            cooldown_tracker=cooldown_tracker,
            market_state=None,
            buy_latency_ms=settled_unwind.buy_latency_ms,
            sell_latency_ms=settled_unwind.sell_latency_ms,
        )
        await _flush_settled_rebalance_fees()
        if finalized.success:
            cumulative_net_pnl_usdt += finalized.net_pnl_usdt
            logger.info(
                "Cumulative net profit | total_net_pnl_usdt={}",
                cumulative_net_pnl_usdt,
            )
        return finalized

    async def _settle_due_orders(now_ms: int, *, force_flush: bool = False) -> None:
        if callable(process_transfers_fn):
            process_transfers_fn(now_ms)
            await _flush_settled_rebalance_fees()
        if scheduler is None:
            return
        settled_orders = scheduler.capture_and_pop_due(
            now_ms,
            market_state,
            force_flush=force_flush,
        )
        for settled in settled_orders:
            await _settle_single_order(settled)
        settled_unwinds = scheduler.capture_and_pop_due_unwinds(
            now_ms,
            market_state,
            force_flush=force_flush,
        )
        for settled_unwind in settled_unwinds:
            await _settle_single_unwind(settled_unwind)

    def _all_wallets_and_rules_synced() -> bool:
        if rules_registry is None:
            return True
        if not rules_registry.list_symbol_rules():
            return False
        expected_assets = {"USDT"} | {
            p.split("/", 1)[0].strip().upper()
            for p in pairs
            if "/" in p
        }
        return all(
            rules_registry.get_wallet_rules(ex, asset) is not None
            for ex in exchanges
            for asset in expected_assets
        )

    async def _process_pending_config_reload() -> None:
        nonlocal pending_config_reload
        if not pending_config_reload:
            return
        pending_config_reload = False
        if resolved_config_path is None:
            return
        try:
            exists = await asyncio.to_thread(resolved_config_path.exists)
            if not exists:
                return
            reloaded = await asyncio.to_thread(load_config, resolved_config_path)
            _apply_reloaded_config(reloaded)
        except Exception as exc:
            logger.error("Failed to reload configuration from {}: {}", resolved_config_path, exc)

    async def _quote_loop() -> None:
        nonlocal in_flight_trade, cumulative_net_pnl_usdt
        last_spread_summary_ms = 0
        await _sync_latency_telemetry(int(time.time() * 1000), force=True)
        if (
            rules_registry is not None
            and callable(fetch_rules_fn)
            and callable(fetch_wallets_fn)
            and not _all_wallets_and_rules_synced()
        ):
            for _ in range(20):
                if shutdown_event.is_set():
                    break
                await asyncio.sleep(0.5)
                await _sync_latency_telemetry(int(time.time() * 1000), force=True)
                if _all_wallets_and_rules_synced():
                    break
        quote_iter, is_market_events = _open_market_subscription()
        next_quote_task: asyncio.Task[Any] | None = None
        try:
            while not shutdown_event.is_set():
                await _process_pending_config_reload()
                now_ms = int(time.time() * 1000)
                await _settle_due_orders(now_ms)
                await _sync_latency_telemetry(now_ms)
                if now_ms - last_spread_summary_ms >= 15_000:
                    last_spread_summary_ms = now_ms
                    logger.info(
                        "Spread evaluation | min_net={}% | {}",
                        min_spread_pct,
                        _format_spread_summary(
                            market_state,
                            strategy,
                            pairs,
                            exchanges,
                            rules_registry=rules_registry,
                            enforce_transfers=effective_require_open_transfers,
                            require_known_wallets=expect_live_wallet_metadata,
                        ),
                    )

                if next_quote_task is None:
                    next_quote_task = asyncio.create_task(anext(quote_iter))

                deadline_ms = scheduler.next_deadline_ms() if scheduler is not None else None
                try:
                    if deadline_ms is not None:
                        timeout_s = max(0.0, (deadline_ms - int(time.time() * 1000)) / 1000.0)
                        done, _ = await asyncio.wait({next_quote_task}, timeout=timeout_s)
                        if not done:
                            continue
                    else:
                        await next_quote_task

                    event = next_quote_task.result()
                except StopAsyncIteration:
                    next_quote_task = None
                    break
                finally:
                    if next_quote_task is not None and next_quote_task.done():
                        next_quote_task = None

                if is_market_events:
                    quote, orderbook = event
                else:
                    quote, orderbook = event, None

                await _process_pending_config_reload()
                in_flight_trade = asyncio.create_task(
                    process_quote(
                        quote=quote,
                        market_state=market_state,
                        strategy=strategy,
                        risk_manager=risk_manager,
                        executor=exec_engine,
                        repository=repo,
                        cooldown_tracker=cooldown_tracker,
                        scheduler=scheduler,
                        orderbook=orderbook,
                        rules_registry=rules_registry,
                        require_open_transfers=effective_require_open_transfers,
                        require_known_wallets=expect_live_wallet_metadata,
                        latency_model=latency_model,
                        require_live_feed_health=expect_live_feed_health,
                        max_ws_rtt_ms=max_ws_rtt_ms,
                    )
                )
                try:
                    await asyncio.shield(in_flight_trade)
                    await _flush_settled_rebalance_fees()
                    if not in_flight_trade.cancelled():
                        trade_result = in_flight_trade.result()
                        if trade_result is not None and trade_result.success:
                            cumulative_net_pnl_usdt += trade_result.net_pnl_usdt
                            logger.info(
                                "Cumulative net profit | total_net_pnl_usdt={}",
                                cumulative_net_pnl_usdt,
                            )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.exception(
                        "Unhandled error processing quote for {} ({}): {}",
                        quote.symbol,
                        quote.exchange,
                        exc,
                    )
                finally:
                    in_flight_trade = None
                if shutdown_event.is_set():
                    break
        finally:
            if next_quote_task is not None and not next_quote_task.done():
                next_quote_task.cancel()
                try:
                    await next_quote_task
                except (asyncio.CancelledError, StopAsyncIteration):
                    pass
            if scheduler is not None and scheduler.pending_count > 0 and not shutdown_event.is_set():
                await _settle_due_orders(int(time.time() * 1000), force_flush=True)
            aclose_fn = getattr(quote_iter, "aclose", None)
            if callable(aclose_fn):
                await aclose_fn()

    async def _persist_mtm_snapshot(now_ms: int) -> None:
        compute_val_fn = getattr(exec_engine, "compute_portfolio_valuation", None)
        save_snap_fn = getattr(repo, "save_portfolio_snapshot", None)
        if not callable(compute_val_fn) or not callable(save_snap_fn):
            return
        try:
            valuation = compute_val_fn(
                market_state,
                max_quote_age_ms=max_quote_age_ms,
                now_ms=now_ms,
            )
            realized_arb_pnl = Decimal("0")
            rebalance_fees = Decimal("0")
            get_summary_fn = getattr(repo, "get_profit_summary", None)
            if callable(get_summary_fn):
                summary = await get_summary_fn()
                realized_arb_pnl = getattr(summary, "realized_arb_pnl_usdt", summary.total_net_pnl_usdt)
                rebalance_fees = getattr(summary, "rebalance_fees_usdt", Decimal("0"))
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
            await asyncio.shield(save_snap_fn(snapshot))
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
        except Exception as exc:
            logger.debug("MTM portfolio snapshot skipped: {}", exc)

    async def _mtm_snapshot_loop() -> None:
        try:
            while not shutdown_event.is_set():
                try:
                    await asyncio.wait_for(
                        shutdown_event.wait(),
                        timeout=float(mtm_snapshot_interval_sec),
                    )
                    break
                except TimeoutError:
                    await _persist_mtm_snapshot(int(time.time() * 1000))
        except asyncio.CancelledError:
            raise

    async def _shutdown_watcher(target_tasks: list[asyncio.Task[None]]) -> None:
        await shutdown_event.wait()
        for target_task in target_tasks:
            if not target_task.done():
                target_task.cancel()

    logger.info(
        "Engine started (Shadow Mode) | exchanges={} | pairs={} | min_spread_pct={}% | "
        "trade_size_usdt={} | max_trades_per_min={} | enforce_wallet_transfer_checks={} | stream={} | db={}",
        exchanges,
        pairs,
        min_spread_pct,
        trade_size_usdt,
        max_trades_per_min,
        enforce_wallet_transfer_checks,
        stream_name,
        db_path,
    )

    try:
        async with asyncio.TaskGroup() as tg:
            consumer_task = tg.create_task(_quote_loop(), name="engine-quote-consumer")
            mtm_task = tg.create_task(_mtm_snapshot_loop(), name="engine-mtm-snapshot")
            watcher_task = tg.create_task(
                _shutdown_watcher([consumer_task, mtm_task]),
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
        if in_flight_trade is not None:
            if not in_flight_trade.done():
                logger.info("Awaiting in-flight paper trade persistence before exit...")
            try:
                await in_flight_trade
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                logger.exception("In-flight paper trade failed during shutdown: {}", exc)
        if owns_repo and isinstance(repo, SqliteRepository):
            await repo.close()
        if owns_bus and isinstance(bus, RedisBus):
            await bus.close()
        logger.info("Engine shut down cleanly")


def main() -> None:
    """CLI entry point for the Arbitrage Engine service."""
    if sys.platform != "win32":
        try:
            import uvloop  # type: ignore[import-not-found]

            uvloop.install()
        except ImportError:
            pass
    config_path = os.environ.get("CONFIG_PATH", "config/config.yaml")
    config = load_config(config_path)
    try:
        asyncio.run(run_engine(config, config_path=config_path))
    except KeyboardInterrupt:
        logger.info("Engine interrupted via keyboard")


if __name__ == "__main__":
    main()
