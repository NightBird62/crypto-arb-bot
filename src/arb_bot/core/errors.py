"""Explicit domain exceptions, rejection codes, and typed error variants."""

from dataclasses import dataclass
from enum import StrEnum


class DomainError(ValueError):
    pass


class ModelValidationError(DomainError):
    pass


class ConfigValidationError(DomainError):
    pass


class LatencyWarmupError(DomainError):
    pass


class BusError(DomainError):
    pass


class RepositoryError(DomainError):
    pass


class RiskRejectionCode(StrEnum):
    SPREAD_BELOW_THRESHOLD = "spread_below_threshold"
    NON_POSITIVE_PRICES = "non_positive_prices"
    ZERO_OR_NEGATIVE_SPREAD = "zero_or_negative_spread"
    PROFIT_BELOW_THRESHOLD = "profit_below_threshold"
    INVALID_TRADE_SIZE = "invalid_trade_size"
    RATE_LIMIT_EXCEEDED = "rate_limit_exceeded"


@dataclass(frozen=True, slots=True)
class RiskCheckResult:
    allowed: bool
    code: RiskRejectionCode | None = None
    reason: str | None = None

    def __bool__(self) -> bool:
        return self.allowed


class ExecutionErrorCode(StrEnum):
    INVALID_PAIR = "invalid_pair"
    INVALID_PRICE = "invalid_price"
    ZERO_OR_NEGATIVE_SPREAD = "zero_or_negative_spread"
    EXCHANGE_RULE_VIOLATION = "exchange_rule_violation"
    ZERO_VOLUME = "zero_volume"
    TRANSFERS_SUSPENDED = "transfers_suspended"
    INSUFFICIENT_BALANCE = "insufficient_balance"
    REBALANCE_IN_TRANSIT = "rebalance_in_transit"
    REST_ORDER_REJECTED = "rest_order_rejected"
    ZERO_BOOK_LIQUIDITY = "zero_book_liquidity"
    ONE_LEG_MARKET_UNWIND = "one_leg_market_unwind"
    ONE_LEG_UNWIND_FAILED = "one_leg_unwind_failed"


class TransferBlockCode(StrEnum):
    WALLET_NOT_SYNCED = "wallet_not_synced"
    WITHDRAW_SUSPENDED = "withdraw_suspended"
    DEPOSIT_SUSPENDED = "deposit_suspended"
    BELOW_MIN_WITHDRAW = "below_min_withdraw"
    NO_COMMON_NETWORK = "no_common_network"
    INVALID_PAIR = "invalid_pair"


class ExchangeReadinessCode(StrEnum):
    FEED_UNHEALTHY = "feed_unhealthy"
    WARMUP_INCOMPLETE = "warmup_incomplete"
    TELEMETRY_STALE = "telemetry_stale"
    WS_RTT_EXCEEDED = "ws_rtt_exceeded"
    REST_RTT_EXCEEDED = "rest_rtt_exceeded"


@dataclass(frozen=True, slots=True)
class ExchangeReadinessResult:
    ready: bool
    code: ExchangeReadinessCode | None = None
    reason: str | None = None

    def __bool__(self) -> bool:
        return self.ready
