"""Strongly-typed immutable configuration schema (pure stdlib + Decimal)."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from types import MappingProxyType
from typing import Any

from arb_bot.core.errors import ConfigValidationError
from arb_bot.core.types import (
    ZERO,
    ExchangeId,
    FeeMode,
    LatencyMode,
    OrderType,
    normalize_pair,
    to_strict_decimal,
    to_strict_int,
)


def _cfg_decimal(value: Any, field_name: str) -> Decimal:
    try:
        return to_strict_decimal(value, field_name, require_finite=True)
    except ValueError as exc:
        raise ConfigValidationError(str(exc)) from exc


def _cfg_int(value: Any, field_name: str) -> int:
    try:
        return to_strict_int(value, field_name)
    except ValueError as exc:
        raise ConfigValidationError(str(exc)) from exc


def _cfg_bool(value: Any, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigValidationError(f"Configuration field '{field_name}' must be bool.")
    return value


@dataclass(frozen=True, slots=True)
class ExchangeSimProfileConfig:
    """Per-exchange latency and REST rate-limit simulation profile."""

    base_network_rtt_ms: int = 50
    base_feed_delay_ms: int = 15
    order_processing_ms: int = 25
    fallback_jitter_ms: int = 16
    base_order_processing_ms: Decimal | None = None
    rest_max_orders: int = 50
    rest_window_ms: int = 10_000


@dataclass(frozen=True, slots=True)
class RiskConfig:
    """Risk gates, sizing, and anti-storm cooldown intervals."""

    min_spread_pct: Decimal = Decimal("0.05")
    min_profit_threshold_usdt: Decimal = ZERO
    slippage_buffer_bps: Decimal = ZERO
    inventory_skew_max_bps: Decimal = ZERO
    max_quote_age_ms: int = 2000
    max_quote_skew_ms: int | None = None
    min_depth_multiplier: Decimal = Decimal("1")
    max_trades_per_min: int = 10
    default_trade_size_usdt: Decimal = Decimal("50.0")
    pair_cooldown_ms: int = 0
    same_quote_cooldown_ms: int = 0
    failure_cooldown_ms: int = 0
    enforce_wallet_transfer_checks: bool = True


@dataclass(frozen=True, slots=True)
class PaperConfig:
    """Virtual wallet balances and inter-exchange rebalance settings."""

    initial_usdt_balance: Decimal = Decimal("1000")
    initial_crypto_balance: Decimal = Decimal("1000")
    initial_crypto_value_usdt: Decimal | None = None
    auto_rebalance: bool = False
    rebalance_delay_ms: int = 0
    rebalance_fee_pct: Decimal = ZERO


@dataclass(frozen=True, slots=True)
class SimulationConfig:
    """Market realism simulation parameters."""

    enabled: bool = False
    latency_mode: LatencyMode = LatencyMode.LIVE
    min_live_rtt_samples: int = 5
    rtt_window_size: int = 25
    clock_offset_window_size: int = 9
    load_processing_scale_ms: Decimal = ZERO
    use_l2_orderbook: bool = True
    binance_depth_update_ms: int = 100
    binance_realtime_bbo_overlay: bool = False
    top_of_book_liquidity_ratio: Decimal = Decimal("1")
    min_top_of_book_liquidity_ratio: Decimal = Decimal("0.10")
    queue_haircut_rate_scale: Decimal = ZERO
    unwind_one_leg: bool = False
    delayed_one_leg_unwind: bool = False
    enforce_exchange_rules: bool = False
    rest_metadata_sync: bool = True
    rest_metadata_sync_interval_s: int = 60
    rest_rtt_probe_interval_s: int = 15
    rest_simulation_enabled: bool = False
    rest_transient_5xx_bps: int = 0
    rest_timeout_bps: int = 0
    rest_timeout_fill_prob_bps: int = 5_000
    order_type: OrderType = OrderType.MARKET
    ioc_slippage_bps: Decimal = ZERO
    fee_currency_mode: FeeMode = FeeMode.QUOTE_ALWAYS
    block_on_suspended_transfers: bool = True
    require_open_transfers: bool = True
    assume_withdraw_matches_deposit_when_unknown: bool = True
    withdraw_processing_ms: int = 90_000
    quote_refresh_interval_ms: int = 0
    max_ws_rtt_ms: int = 1500
    require_healthy_feeds: bool = True
    telemetry_sync_interval_ms: int = 1000
    telemetry_ttl_ms: int = 60_000
    mtm_snapshot_interval_sec: int = 60
    book_level_step_bps: Decimal = Decimal("2")
    partial_fill_only: bool = False
    max_depth_multiplier: Decimal = Decimal("20")
    abort_if_unprofitable_on_arrival: bool = False
    seed: int | None = None
    wallet_overrides_raw: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))
    withdrawal_fee_overrides: Mapping[tuple[ExchangeId, str, str], Decimal] = field(
        default_factory=lambda: MappingProxyType({})
    )
    exchanges: Mapping[ExchangeId, ExchangeSimProfileConfig] = field(
        default_factory=lambda: MappingProxyType({})
    )


@dataclass(frozen=True, slots=True)
class FeesConfig:
    """Exchange taker fee configuration."""

    default_taker_fee: Decimal = Decimal("0.001")
    exchanges: Mapping[ExchangeId, Decimal] = field(
        default_factory=lambda: MappingProxyType({})
    )


@dataclass(frozen=True, slots=True)
class StorageConfig:
    """Trade persistence configuration."""

    db_path: str = "data/trades.db"


@dataclass(frozen=True, slots=True)
class RedisConfig:
    """Redis message bus configuration."""

    url: str = "redis://localhost:6379/0"
    stream: str = "market:quotes"


@dataclass(frozen=True, slots=True)
class AppConfig:
    """Validated top-level application configuration."""

    mode: str = "shadow"
    exchanges: tuple[ExchangeId, ...] = (ExchangeId.BINANCE, ExchangeId.BYBIT)
    pairs: tuple[str, ...] = ("SOL/USDT", "LINK/USDT", "ARB/USDT")
    risk: RiskConfig = field(default_factory=RiskConfig)
    paper: PaperConfig = field(default_factory=PaperConfig)
    simulation: SimulationConfig = field(default_factory=SimulationConfig)
    fees: FeesConfig = field(default_factory=FeesConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    redis: RedisConfig = field(default_factory=RedisConfig)

    def resolve_transfer_flags(self) -> tuple[bool, bool, bool]:
        """Return `(enforce_wallet_transfer_checks, effective_require_open, effective_block_suspended)`."""
        enforce_checks = self.risk.enforce_wallet_transfer_checks
        if self.mode != "shadow":
            enforce_checks = True
        effective_require_open = self.simulation.require_open_transfers and enforce_checks
        effective_block_suspended = self.simulation.block_on_suspended_transfers and enforce_checks
        return enforce_checks, effective_require_open, effective_block_suspended

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> "AppConfig":
        """Parse and strictly validate a raw YAML dict into an AppConfig."""
        if not isinstance(raw, Mapping):
            raise ConfigValidationError("Root configuration must be a mapping.")

        mode = str(raw.get("mode", "shadow")).strip().lower()
        if mode != "shadow":
            raise ConfigValidationError(
                f"Unsupported execution mode '{mode}'. v0.1 strictly enforces 'shadow' mode."
            )

        raw_exchanges = raw.get("exchanges", ["binance", "bybit"])
        try:
            exchanges = tuple(ExchangeId.parse(str(ex)) for ex in raw_exchanges)
        except ValueError as exc:
            raise ConfigValidationError(str(exc)) from exc

        raw_pairs = raw.get("pairs", ["SOL/USDT", "LINK/USDT", "ARB/USDT"])
        try:
            pairs = tuple(normalize_pair(str(p)) for p in raw_pairs)
        except ValueError as exc:
            raise ConfigValidationError(str(exc)) from exc

        risk_raw = dict(raw.get("risk", {}))
        sim_raw = dict(raw.get("simulation", {}))
        paper_raw = dict(raw.get("paper", {}))
        fees_raw = dict(raw.get("fees", {}))
        storage_raw = dict(raw.get("storage", {}))
        redis_raw = dict(raw.get("redis", {}))

        require_open_transfers = _cfg_bool(
            sim_raw.get("require_open_transfers", True),
            "simulation.require_open_transfers",
        )
        enforce_wallet_checks = (
            _cfg_bool(
                risk_raw["enforce_wallet_transfer_checks"],
                "risk.enforce_wallet_transfer_checks",
            )
            if "enforce_wallet_transfer_checks" in risk_raw
            else require_open_transfers
        )
        max_skew_raw = risk_raw.get("max_quote_skew_ms")
        risk = RiskConfig(
            min_spread_pct=_cfg_decimal(risk_raw.get("min_spread_pct", "0.05"), "risk.min_spread_pct"),
            min_profit_threshold_usdt=_cfg_decimal(
                risk_raw.get("min_profit_threshold_usdt", "0"),
                "risk.min_profit_threshold_usdt",
            ),
            slippage_buffer_bps=_cfg_decimal(
                risk_raw.get("slippage_buffer_bps", "0"),
                "risk.slippage_buffer_bps",
            ),
            inventory_skew_max_bps=_cfg_decimal(
                risk_raw.get("inventory_skew_max_bps", "0"),
                "risk.inventory_skew_max_bps",
            ),
            max_quote_age_ms=_cfg_int(risk_raw.get("max_quote_age_ms", 2000), "risk.max_quote_age_ms"),
            max_quote_skew_ms=(
                _cfg_int(max_skew_raw, "risk.max_quote_skew_ms")
                if max_skew_raw is not None
                else None
            ),
            min_depth_multiplier=_cfg_decimal(
                risk_raw.get("min_depth_multiplier", "1"),
                "risk.min_depth_multiplier",
            ),
            max_trades_per_min=_cfg_int(
                risk_raw.get("max_trades_per_min", 10),
                "risk.max_trades_per_min",
            ),
            default_trade_size_usdt=_cfg_decimal(
                risk_raw.get("default_trade_size_usdt", "50.0"),
                "risk.default_trade_size_usdt",
            ),
            pair_cooldown_ms=_cfg_int(risk_raw.get("pair_cooldown_ms", 0), "risk.pair_cooldown_ms"),
            same_quote_cooldown_ms=_cfg_int(
                risk_raw.get("same_quote_cooldown_ms", 0),
                "risk.same_quote_cooldown_ms",
            ),
            failure_cooldown_ms=_cfg_int(
                risk_raw.get("failure_cooldown_ms", 0),
                "risk.failure_cooldown_ms",
            ),
            enforce_wallet_transfer_checks=enforce_wallet_checks,
        )

        init_crypto_val_raw = paper_raw.get("initial_crypto_value_usdt")
        paper = PaperConfig(
            initial_usdt_balance=_cfg_decimal(
                paper_raw.get("initial_usdt_balance", "1000"),
                "paper.initial_usdt_balance",
            ),
            initial_crypto_balance=_cfg_decimal(
                paper_raw.get("initial_crypto_balance", "1000"),
                "paper.initial_crypto_balance",
            ),
            initial_crypto_value_usdt=(
                _cfg_decimal(init_crypto_val_raw, "paper.initial_crypto_value_usdt")
                if init_crypto_val_raw is not None
                else None
            ),
            auto_rebalance=_cfg_bool(
                paper_raw.get("auto_rebalance", False),
                "paper.auto_rebalance",
            ),
            rebalance_delay_ms=_cfg_int(
                paper_raw.get("rebalance_delay_ms", 0),
                "paper.rebalance_delay_ms",
            ),
            rebalance_fee_pct=_cfg_decimal(
                paper_raw.get("rebalance_fee_pct", "0"),
                "paper.rebalance_fee_pct",
            ),
        )

        sim_enabled = _cfg_bool(sim_raw.get("enabled", False), "simulation.enabled")
        try:
            latency_mode = LatencyMode.parse(str(sim_raw.get("latency_mode", "live")))
            default_order_type = "limit_ioc" if sim_enabled else "market"
            order_type = OrderType.parse(str(sim_raw.get("order_type", default_order_type)))
            fee_mode = FeeMode.parse(str(sim_raw.get("fee_currency_mode", "quote_always")))
        except ValueError as exc:
            raise ConfigValidationError(str(exc)) from exc

        sim_exchanges: dict[ExchangeId, ExchangeSimProfileConfig] = {}
        raw_sim_ex = sim_raw.get("exchanges", {})
        if isinstance(raw_sim_ex, Mapping):
            default_rest_max = {ExchangeId.BINANCE: 50, ExchangeId.BYBIT: 100}
            default_rest_win = {ExchangeId.BINANCE: 10_000, ExchangeId.BYBIT: 5_000}
            for ex_name, prof_val in raw_sim_ex.items():
                try:
                    ex_id = ExchangeId.parse(str(ex_name))
                except ValueError as exc:
                    raise ConfigValidationError(str(exc)) from exc
                prof = dict(prof_val) if isinstance(prof_val, Mapping) else {}
                base_proc_raw = prof.get("base_order_processing_ms")
                sim_exchanges[ex_id] = ExchangeSimProfileConfig(
                    base_network_rtt_ms=_cfg_int(
                        prof.get("base_network_rtt_ms", 50),
                        f"simulation.exchanges.{ex_id}.base_network_rtt_ms",
                    ),
                    base_feed_delay_ms=_cfg_int(
                        prof.get("base_feed_delay_ms", 15),
                        f"simulation.exchanges.{ex_id}.base_feed_delay_ms",
                    ),
                    order_processing_ms=_cfg_int(
                        prof.get("order_processing_ms", 25),
                        f"simulation.exchanges.{ex_id}.order_processing_ms",
                    ),
                    fallback_jitter_ms=_cfg_int(
                        prof.get("fallback_jitter_ms", 16),
                        f"simulation.exchanges.{ex_id}.fallback_jitter_ms",
                    ),
                    base_order_processing_ms=(
                        _cfg_decimal(
                            base_proc_raw,
                            f"simulation.exchanges.{ex_id}.base_order_processing_ms",
                        )
                        if base_proc_raw is not None
                        else None
                    ),
                    rest_max_orders=_cfg_int(
                        prof.get("rest_max_orders", default_rest_max.get(ex_id, 50)),
                        f"simulation.exchanges.{ex_id}.rest_max_orders",
                    ),
                    rest_window_ms=_cfg_int(
                        prof.get("rest_window_ms", default_rest_win.get(ex_id, 10_000)),
                        f"simulation.exchanges.{ex_id}.rest_window_ms",
                    ),
                )

        fee_overrides: dict[tuple[ExchangeId, str, str], Decimal] = {}
        raw_fee_ov = sim_raw.get("withdrawal_fee_overrides")
        if isinstance(raw_fee_ov, Mapping):
            for ex_name, assets_map in raw_fee_ov.items():
                if not isinstance(assets_map, Mapping):
                    continue
                ex_id = ExchangeId.parse(str(ex_name))
                for asset_name, nets_map in assets_map.items():
                    if not isinstance(nets_map, Mapping):
                        continue
                    for net_name, fee_val in nets_map.items():
                        fee_overrides[
                            (ex_id, str(asset_name).upper(), str(net_name).upper())
                        ] = _cfg_decimal(
                            fee_val,
                            f"simulation.withdrawal_fee_overrides.{ex_name}.{asset_name}.{net_name}",
                        )

        seed_raw = sim_raw.get("seed")
        raw_wallet_ov = sim_raw.get("wallet_overrides")
        simulation = SimulationConfig(
            enabled=sim_enabled,
            latency_mode=latency_mode,
            min_live_rtt_samples=max(
                1, _cfg_int(sim_raw.get("min_live_rtt_samples", 5), "simulation.min_live_rtt_samples")
            ),
            rtt_window_size=max(
                1, _cfg_int(sim_raw.get("rtt_window_size", 25), "simulation.rtt_window_size")
            ),
            clock_offset_window_size=max(
                1,
                _cfg_int(
                    sim_raw.get("clock_offset_window_size", 9),
                    "simulation.clock_offset_window_size",
                ),
            ),
            load_processing_scale_ms=_cfg_decimal(
                sim_raw.get("load_processing_scale_ms", "0"),
                "simulation.load_processing_scale_ms",
            ),
            use_l2_orderbook=_cfg_bool(
                sim_raw.get("use_l2_orderbook", True),
                "simulation.use_l2_orderbook",
            ),
            binance_depth_update_ms=_cfg_int(
                sim_raw.get("binance_depth_update_ms", 100),
                "simulation.binance_depth_update_ms",
            ),
            binance_realtime_bbo_overlay=_cfg_bool(
                sim_raw.get("binance_realtime_bbo_overlay", False),
                "simulation.binance_realtime_bbo_overlay",
            ),
            top_of_book_liquidity_ratio=_cfg_decimal(
                sim_raw.get("top_of_book_liquidity_ratio", "1"),
                "simulation.top_of_book_liquidity_ratio",
            ),
            min_top_of_book_liquidity_ratio=_cfg_decimal(
                sim_raw.get("min_top_of_book_liquidity_ratio", "0.10"),
                "simulation.min_top_of_book_liquidity_ratio",
            ),
            queue_haircut_rate_scale=_cfg_decimal(
                sim_raw.get("queue_haircut_rate_scale", "0"),
                "simulation.queue_haircut_rate_scale",
            ),
            unwind_one_leg=_cfg_bool(
                sim_raw.get("unwind_one_leg", False),
                "simulation.unwind_one_leg",
            ),
            delayed_one_leg_unwind=_cfg_bool(
                sim_raw.get("delayed_one_leg_unwind", False),
                "simulation.delayed_one_leg_unwind",
            ),
            enforce_exchange_rules=_cfg_bool(
                sim_raw.get("enforce_exchange_rules", sim_enabled),
                "simulation.enforce_exchange_rules",
            ),
            rest_metadata_sync=_cfg_bool(
                sim_raw.get("rest_metadata_sync", True),
                "simulation.rest_metadata_sync",
            ),
            rest_metadata_sync_interval_s=max(
                10,
                _cfg_int(
                    sim_raw.get("rest_metadata_sync_interval_s", 60),
                    "simulation.rest_metadata_sync_interval_s",
                ),
            ),
            rest_rtt_probe_interval_s=max(
                5,
                _cfg_int(
                    sim_raw.get("rest_rtt_probe_interval_s", 15),
                    "simulation.rest_rtt_probe_interval_s",
                ),
            ),
            rest_simulation_enabled=_cfg_bool(
                sim_raw.get("rest_simulation_enabled", False),
                "simulation.rest_simulation_enabled",
            ),
            rest_transient_5xx_bps=_cfg_int(
                sim_raw.get("rest_transient_5xx_bps", 0),
                "simulation.rest_transient_5xx_bps",
            ),
            rest_timeout_bps=_cfg_int(
                sim_raw.get("rest_timeout_bps", 0),
                "simulation.rest_timeout_bps",
            ),
            rest_timeout_fill_prob_bps=_cfg_int(
                sim_raw.get("rest_timeout_fill_prob_bps", 5_000),
                "simulation.rest_timeout_fill_prob_bps",
            ),
            order_type=order_type,
            ioc_slippage_bps=_cfg_decimal(
                sim_raw.get("ioc_slippage_bps", "0"),
                "simulation.ioc_slippage_bps",
            ),
            fee_currency_mode=fee_mode,
            block_on_suspended_transfers=_cfg_bool(
                sim_raw.get("block_on_suspended_transfers", True),
                "simulation.block_on_suspended_transfers",
            ),
            require_open_transfers=require_open_transfers,
            assume_withdraw_matches_deposit_when_unknown=_cfg_bool(
                sim_raw.get("assume_withdraw_matches_deposit_when_unknown", True),
                "simulation.assume_withdraw_matches_deposit_when_unknown",
            ),
            withdraw_processing_ms=_cfg_int(
                sim_raw.get("withdraw_processing_ms", 90_000),
                "simulation.withdraw_processing_ms",
            ),
            quote_refresh_interval_ms=max(
                0,
                _cfg_int(
                    sim_raw.get("quote_refresh_interval_ms", 0),
                    "simulation.quote_refresh_interval_ms",
                ),
            ),
            max_ws_rtt_ms=max(
                100,
                _cfg_int(sim_raw.get("max_ws_rtt_ms", 1500), "simulation.max_ws_rtt_ms"),
            ),
            require_healthy_feeds=_cfg_bool(
                sim_raw.get("require_healthy_feeds", True),
                "simulation.require_healthy_feeds",
            ),
            telemetry_sync_interval_ms=_cfg_int(
                sim_raw.get("telemetry_sync_interval_ms", 1000),
                "simulation.telemetry_sync_interval_ms",
            ),
            telemetry_ttl_ms=_cfg_int(
                sim_raw.get("telemetry_ttl_ms", 60_000),
                "simulation.telemetry_ttl_ms",
            ),
            mtm_snapshot_interval_sec=max(
                1,
                _cfg_int(
                    sim_raw.get("mtm_snapshot_interval_sec", 60),
                    "simulation.mtm_snapshot_interval_sec",
                ),
            ),
            book_level_step_bps=_cfg_decimal(
                sim_raw.get("book_level_step_bps", "2"),
                "simulation.book_level_step_bps",
            ),
            partial_fill_only=_cfg_bool(
                sim_raw.get("partial_fill_only", False),
                "simulation.partial_fill_only",
            ),
            max_depth_multiplier=_cfg_decimal(
                sim_raw.get("max_depth_multiplier", "20"),
                "simulation.max_depth_multiplier",
            ),
            abort_if_unprofitable_on_arrival=_cfg_bool(
                sim_raw.get("abort_if_unprofitable_on_arrival", False),
                "simulation.abort_if_unprofitable_on_arrival",
            ),
            seed=_cfg_int(seed_raw, "simulation.seed") if seed_raw is not None else None,
            wallet_overrides_raw=MappingProxyType(
                dict(raw_wallet_ov) if isinstance(raw_wallet_ov, Mapping) else {}
            ),
            withdrawal_fee_overrides=MappingProxyType(fee_overrides),
            exchanges=MappingProxyType(sim_exchanges),
        )

        fees_ex: dict[ExchangeId, Decimal] = {}
        for ex_name, val in dict(fees_raw.get("exchanges", {})).items():
            fees_ex[ExchangeId.parse(str(ex_name))] = _cfg_decimal(val, f"fees.exchanges.{ex_name}")
        fees = FeesConfig(
            default_taker_fee=_cfg_decimal(
                fees_raw.get("default_taker_fee", "0.001"),
                "fees.default_taker_fee",
            ),
            exchanges=MappingProxyType(fees_ex),
        )

        storage = StorageConfig(db_path=str(storage_raw.get("db_path", "data/trades.db")))
        redis_cfg = RedisConfig(
            url=str(redis_raw.get("url", "redis://localhost:6379/0")),
            stream=str(redis_raw.get("stream", "market:quotes")),
        )

        return cls(
            mode=mode,
            exchanges=exchanges,
            pairs=pairs,
            risk=risk,
            paper=paper,
            simulation=simulation,
            fees=fees,
            storage=storage,
            redis=redis_cfg,
        )
