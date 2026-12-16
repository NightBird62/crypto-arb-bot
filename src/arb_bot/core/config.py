"""Pydantic v2 configuration schema enforcing strict Decimal precision."""

from collections.abc import Mapping
from decimal import Decimal
from types import MappingProxyType
from typing import Annotated, Any, Literal, Self

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

from arb_bot.core.errors import ConfigValidationError
from arb_bot.core.types import (
    ONE,
    ZERO,
    ExchangeId,
    FeeMode,
    LatencyMode,
    OrderType,
    normalize_pair,
    to_strict_decimal,
    to_strict_int,
)


def _validate_decimal(value: Any, info: ValidationInfo) -> Decimal:
    return to_strict_decimal(value, f"config.{info.field_name or 'field'}", require_finite=True)


def _validate_int(value: Any, info: ValidationInfo) -> int:
    return to_strict_int(value, f"config.{info.field_name or 'field'}")


def _validate_bool(value: Any, info: ValidationInfo) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"Configuration field '{info.field_name or 'field'}' must be bool.")
    return value


def _validate_exchange(value: Any) -> ExchangeId:
    return ExchangeId.parse(value if isinstance(value, ExchangeId) else str(value))


def _clamp_min(minimum: int) -> AfterValidator:
    return AfterValidator(lambda v: max(minimum, v))


StrictDecimal = Annotated[Decimal, BeforeValidator(_validate_decimal)]
StrictInt = Annotated[int, BeforeValidator(_validate_int)]
StrictBool = Annotated[bool, BeforeValidator(_validate_bool)]
ParsedExchangeId = Annotated[ExchangeId, BeforeValidator(_validate_exchange)]
NormalizedPair = Annotated[str, BeforeValidator(lambda v: normalize_pair(str(v)))]
ParsedLatencyMode = Annotated[LatencyMode, BeforeValidator(lambda v: LatencyMode.parse(str(v)))]
ParsedOrderType = Annotated[OrderType, BeforeValidator(lambda v: OrderType.parse(str(v)))]
ParsedFeeMode = Annotated[FeeMode, BeforeValidator(lambda v: FeeMode.parse(str(v)))]

_DEFAULT_REST_MAX_ORDERS: dict[ExchangeId, int] = {
    ExchangeId.BINANCE: 50,
    ExchangeId.BYBIT: 100,
}
_DEFAULT_REST_WINDOW_MS: dict[ExchangeId, int] = {
    ExchangeId.BINANCE: 10_000,
    ExchangeId.BYBIT: 5_000,
}


class _StrictConfigModel(BaseModel):
    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        populate_by_name=True,
        arbitrary_types_allowed=True,
    )


class ExchangeSimProfileConfig(_StrictConfigModel):
    base_network_rtt_ms: StrictInt = Field(default=50, ge=0)
    base_feed_delay_ms: StrictInt = Field(default=15, ge=0)
    order_processing_ms: StrictInt = Field(default=25, ge=0)
    fallback_jitter_ms: StrictInt = Field(default=16, ge=0)
    base_order_processing_ms: StrictDecimal | None = Field(default=None, ge=ZERO)
    rest_max_orders: StrictInt = Field(default=50, ge=0)
    rest_window_ms: StrictInt = Field(default=10_000, gt=0)


class RiskConfig(_StrictConfigModel):
    min_spread_pct: StrictDecimal = Decimal("0.05")
    min_profit_threshold_usdt: StrictDecimal = Field(default=ZERO, ge=ZERO)
    slippage_buffer_bps: StrictDecimal = Field(default=ZERO, ge=ZERO)
    inventory_skew_max_bps: StrictDecimal = Field(default=ZERO, ge=ZERO)
    max_quote_age_ms: StrictInt = Field(default=2000, ge=0)
    max_quote_skew_ms: StrictInt | None = Field(default=None, ge=0)
    min_depth_multiplier: StrictDecimal = Field(default=ONE, ge=ONE)
    max_trades_per_min: StrictInt = Field(default=10, ge=0)
    default_trade_size_usdt: StrictDecimal = Field(default=Decimal("50.0"), gt=ZERO)
    pair_cooldown_ms: StrictInt = Field(default=0, ge=0)
    same_quote_cooldown_ms: StrictInt = Field(default=0, ge=0)
    failure_cooldown_ms: StrictInt = Field(default=0, ge=0)
    enforce_wallet_transfer_checks: StrictBool = True


class PaperConfig(_StrictConfigModel):
    initial_usdt_balance: StrictDecimal = Field(default=Decimal("1000"), ge=ZERO)
    initial_crypto_balance: StrictDecimal = Field(default=Decimal("1000"), ge=ZERO)
    initial_crypto_value_usdt: StrictDecimal | None = Field(default=None, ge=ZERO)
    auto_rebalance: StrictBool = False
    rebalance_delay_ms: StrictInt = Field(default=0, ge=0)
    rebalance_fee_pct: StrictDecimal = Field(default=ZERO, ge=ZERO, lt=ONE)


class SimulationConfig(_StrictConfigModel):
    enabled: StrictBool = False
    latency_mode: ParsedLatencyMode = LatencyMode.LIVE
    min_live_rtt_samples: Annotated[StrictInt, _clamp_min(1)] = 5
    rtt_window_size: Annotated[StrictInt, _clamp_min(1)] = 25
    clock_offset_window_size: Annotated[StrictInt, _clamp_min(1)] = 9
    load_processing_scale_ms: StrictDecimal = Field(default=ZERO, ge=ZERO)
    binance_depth_update_ms: StrictInt = Field(default=100, ge=0)
    binance_realtime_bbo_overlay: StrictBool = False
    top_of_book_liquidity_ratio: StrictDecimal = Field(default=ONE, gt=ZERO, le=ONE)
    min_top_of_book_liquidity_ratio: StrictDecimal = Field(
        default=Decimal("0.10"), gt=ZERO, le=ONE
    )
    queue_haircut_rate_scale: StrictDecimal = Field(default=ZERO, ge=ZERO)
    unwind_one_leg: StrictBool = False
    delayed_one_leg_unwind: StrictBool = False
    enforce_exchange_rules: StrictBool = False
    rest_metadata_sync: StrictBool = True
    rest_metadata_sync_interval_s: Annotated[StrictInt, _clamp_min(10)] = 60
    rest_probe_interval_ms: Annotated[StrictInt, _clamp_min(100)] = 2000
    rest_probe_window_size: Annotated[StrictInt, _clamp_min(1)] = 15
    rest_probe_timeout_ms: Annotated[StrictInt, _clamp_min(100)] = 1500
    rest_simulation_enabled: StrictBool = False
    rest_transient_5xx_bps: StrictInt = Field(default=0, ge=0, le=10_000)
    rest_timeout_bps: StrictInt = Field(default=0, ge=0, le=10_000)
    rest_timeout_fill_prob_bps: StrictInt = Field(default=5_000, ge=0, le=10_000)
    order_type: ParsedOrderType = OrderType.MARKET
    ioc_slippage_bps: StrictDecimal = Field(default=ZERO, ge=ZERO)
    fee_currency_mode: ParsedFeeMode = FeeMode.QUOTE_ALWAYS
    block_on_suspended_transfers: StrictBool = True
    require_open_transfers: StrictBool = True
    assume_withdraw_matches_deposit_when_unknown: StrictBool = True
    withdraw_processing_ms: StrictInt = Field(default=90_000, ge=0)
    max_ws_rtt_ms: Annotated[StrictInt, _clamp_min(100)] = 1500
    require_healthy_feeds: StrictBool = True
    telemetry_sync_interval_ms: StrictInt = Field(default=1000, gt=0)
    telemetry_ttl_ms: StrictInt = Field(default=60_000, gt=0)
    mtm_snapshot_interval_sec: Annotated[StrictInt, _clamp_min(1)] = 60
    seed: StrictInt | None = None
    wallet_overrides_raw: Mapping[str, Any] = Field(
        default_factory=lambda: MappingProxyType({}),
        alias="wallet_overrides",
    )
    withdrawal_fee_overrides: Mapping[tuple[ExchangeId, str, str], Decimal] = Field(
        default_factory=lambda: MappingProxyType({})
    )
    exchanges: Mapping[ExchangeId, ExchangeSimProfileConfig] = Field(
        default_factory=lambda: MappingProxyType({})
    )

    @model_validator(mode="before")
    @classmethod
    def _apply_enabled_defaults(cls, raw: Any) -> Any:
        if not isinstance(raw, Mapping):
            return raw
        data = dict(raw)
        sim_enabled = data.get("enabled", False)
        if not isinstance(sim_enabled, bool):
            raise ValueError("Configuration field 'simulation.enabled' must be bool.")
        if "order_type" not in data:
            data["order_type"] = "limit_ioc" if sim_enabled else "market"
        if "enforce_exchange_rules" not in data:
            data["enforce_exchange_rules"] = sim_enabled
        return data

    @field_validator("wallet_overrides_raw", mode="before")
    @classmethod
    def _freeze_wallet_overrides(cls, value: Any) -> Mapping[str, Any]:
        if value is None:
            return MappingProxyType({})
        if not isinstance(value, Mapping):
            raise ValueError("Configuration field 'simulation.wallet_overrides' must be a mapping.")
        return MappingProxyType(dict(value))

    @field_validator("withdrawal_fee_overrides", mode="before")
    @classmethod
    def _parse_withdrawal_fee_overrides(
        cls, value: Any
    ) -> Mapping[tuple[ExchangeId, str, str], Decimal]:
        if value is None:
            return MappingProxyType({})
        if not isinstance(value, Mapping):
            raise ValueError(
                "Configuration field 'simulation.withdrawal_fee_overrides' must be a mapping."
            )
        parsed: dict[tuple[ExchangeId, str, str], Decimal] = {}
        for key, entry in value.items():
            if isinstance(key, tuple) and len(key) == 3:
                ex_id = _validate_exchange(key[0])
                fee = to_strict_decimal(entry, f"simulation.withdrawal_fee_overrides.{key}")
                if fee < ZERO:
                    raise ValueError(
                        f"simulation.withdrawal_fee_overrides.{key} must be non-negative, got {fee}."
                    )
                parsed[(ex_id, str(key[1]).upper(), str(key[2]).upper())] = fee
                continue
            if not isinstance(entry, Mapping):
                raise ValueError(
                    f"simulation.withdrawal_fee_overrides.{key} must be a mapping."
                )
            ex_id = _validate_exchange(key)
            for asset_name, nets_map in entry.items():
                if not isinstance(nets_map, Mapping):
                    raise ValueError(
                        f"simulation.withdrawal_fee_overrides.{key}.{asset_name} must be a mapping."
                    )
                for net_name, fee_val in nets_map.items():
                    fee = to_strict_decimal(
                        fee_val,
                        f"simulation.withdrawal_fee_overrides.{key}.{asset_name}.{net_name}",
                    )
                    if fee < ZERO:
                        raise ValueError(
                            f"simulation.withdrawal_fee_overrides.{key}.{asset_name}.{net_name} "
                            f"must be non-negative, got {fee}."
                        )
                    parsed[(ex_id, str(asset_name).upper(), str(net_name).upper())] = fee
        return MappingProxyType(parsed)

    @field_validator("exchanges", mode="before")
    @classmethod
    def _parse_exchange_profiles(
        cls, value: Any
    ) -> Mapping[ExchangeId, ExchangeSimProfileConfig]:
        if value is None:
            return MappingProxyType({})
        if not isinstance(value, Mapping):
            raise ValueError("Configuration field 'simulation.exchanges' must be a mapping.")
        profiles: dict[ExchangeId, ExchangeSimProfileConfig] = {}
        for ex_name, prof_val in value.items():
            ex_id = _validate_exchange(ex_name)
            if isinstance(prof_val, ExchangeSimProfileConfig):
                profiles[ex_id] = prof_val
                continue
            if prof_val is None:
                prof_dict: dict[str, Any] = {}
            elif isinstance(prof_val, Mapping):
                prof_dict = dict(prof_val)
            else:
                raise ValueError(
                    f"Configuration field 'simulation.exchanges.{ex_name}' must be a mapping."
                )
            prof_dict.setdefault("rest_max_orders", _DEFAULT_REST_MAX_ORDERS.get(ex_id, 50))
            prof_dict.setdefault("rest_window_ms", _DEFAULT_REST_WINDOW_MS.get(ex_id, 10_000))
            profiles[ex_id] = ExchangeSimProfileConfig.model_validate(prof_dict)
        return MappingProxyType(profiles)

    @model_validator(mode="after")
    def _validate_cross_field_invariants(self) -> "SimulationConfig":
        if self.min_top_of_book_liquidity_ratio > self.top_of_book_liquidity_ratio:
            raise ValueError(
                "simulation.min_top_of_book_liquidity_ratio cannot exceed "
                "simulation.top_of_book_liquidity_ratio."
            )
        if self.latency_mode is LatencyMode.LIVE:
            effective_window = min(self.rtt_window_size, self.rest_probe_window_size)
            if self.min_live_rtt_samples > effective_window:
                raise ValueError(
                    f"simulation.min_live_rtt_samples ({self.min_live_rtt_samples}) cannot exceed "
                    f"min(rtt_window_size={self.rtt_window_size}, "
                    f"rest_probe_window_size={self.rest_probe_window_size}) in live latency mode."
                )
        return self


class FeesConfig(_StrictConfigModel):
    default_taker_fee: StrictDecimal = Field(default=Decimal("0.001"), ge=ZERO)
    exchanges: Mapping[ExchangeId, Decimal] = Field(
        default_factory=lambda: MappingProxyType({})
    )

    @field_validator("exchanges", mode="before")
    @classmethod
    def _parse_fee_overrides(cls, value: Any) -> Mapping[ExchangeId, Decimal]:
        if value is None:
            return MappingProxyType({})
        if not isinstance(value, Mapping):
            raise ValueError("Configuration field 'fees.exchanges' must be a mapping.")
        parsed: dict[ExchangeId, Decimal] = {}
        for ex_name, val in value.items():
            fee = to_strict_decimal(val, f"fees.exchanges.{ex_name}")
            if fee < ZERO:
                raise ValueError(f"fees.exchanges.{ex_name} must be non-negative, got {fee}.")
            parsed[_validate_exchange(ex_name)] = fee
        return MappingProxyType(parsed)


class StorageConfig(_StrictConfigModel):
    db_path: str = "data/trades.db"


class RedisConfig(_StrictConfigModel):
    url: str = "redis://localhost:6379/0"
    stream: str = "market:quotes"
    consumer_group: str | None = "arb-engine"
    consumer_name: str = "engine-0"


class AppConfig(_StrictConfigModel):
    mode: Annotated[
        Literal["shadow"],
        BeforeValidator(lambda v: str(v).strip().lower()),
    ] = "shadow"
    exchanges: tuple[ParsedExchangeId, ...] = (ExchangeId.BINANCE, ExchangeId.BYBIT)
    pairs: tuple[NormalizedPair, ...] = ("SOL/USDT", "LINK/USDT", "ARB/USDT")
    risk: RiskConfig = Field(default_factory=RiskConfig)
    paper: PaperConfig = Field(default_factory=PaperConfig)
    simulation: SimulationConfig = Field(default_factory=SimulationConfig)
    fees: FeesConfig = Field(default_factory=FeesConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    redis: RedisConfig = Field(default_factory=RedisConfig)

    @model_validator(mode="before")
    @classmethod
    def _link_risk_and_simulation_defaults(cls, raw: Any) -> Any:
        if not isinstance(raw, Mapping):
            return raw
        data = dict(raw)
        sim_raw = data.get("simulation")
        risk_raw = data.get("risk")
        req_open = (
            sim_raw.get("require_open_transfers", True)
            if isinstance(sim_raw, Mapping)
            else True
        )
        if not isinstance(req_open, bool):
            raise ValueError("Configuration field 'simulation.require_open_transfers' must be bool.")
        if isinstance(risk_raw, Mapping) and "enforce_wallet_transfer_checks" not in risk_raw:
            risk_copy = dict(risk_raw)
            risk_copy["enforce_wallet_transfer_checks"] = req_open
            data["risk"] = risk_copy
        elif risk_raw is None and req_open is not True:
            data["risk"] = {"enforce_wallet_transfer_checks": req_open}
        return data

    def resolve_transfer_flags(self) -> tuple[bool, bool, bool]:
        """Return `(enforce_wallet_transfer_checks, effective_require_open, effective_block_suspended)`."""
        enforce_checks = self.risk.enforce_wallet_transfer_checks
        effective_require_open = self.simulation.require_open_transfers and enforce_checks
        effective_block_suspended = self.simulation.block_on_suspended_transfers and enforce_checks
        return enforce_checks, effective_require_open, effective_block_suspended

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any]) -> Self:
        if not isinstance(raw, Mapping):
            raise ConfigValidationError("Root configuration must be a mapping.")
        try:
            return cls.model_validate(raw)
        except (ValidationError, ValueError, TypeError) as exc:
            raise ConfigValidationError(str(exc)) from exc
