"""Explicit domain exceptions, rejection codes, and typed error variants."""

from dataclasses import dataclass
from enum import StrEnum


class DomainError(ValueError):
    """Base exception for domain invariant and validation violations."""


class ModelValidationError(DomainError):
    """Raised when a core domain entity fails invariant validation."""


class ConfigValidationError(DomainError):
    """Raised when application configuration violates schema or Decimal rules."""


class LatencyWarmupError(DomainError):
    """Raised when live latency sampling is requested before warm-up completes."""


class BusError(DomainError):
    """Raised when the message bus transport fails."""


class RepositoryError(DomainError):
    """Raised when the trade persistence repository fails."""


class RiskRejectionCode(StrEnum):
    """Typed rejection reasons emitted by RiskManager.check."""

    SPREAD_BELOW_THRESHOLD = "spread_below_threshold"
    NON_POSITIVE_PRICES = "non_positive_prices"
    ZERO_OR_NEGATIVE_SPREAD = "zero_or_negative_spread"
    PROFIT_BELOW_THRESHOLD = "profit_below_threshold"
    INVALID_TRADE_SIZE = "invalid_trade_size"
    RATE_LIMIT_EXCEEDED = "rate_limit_exceeded"


@dataclass(frozen=True, slots=True)
class RiskCheckResult:
    """Pure outcome of evaluating a TradeSignal against RiskManager rules."""

    allowed: bool
    code: RiskRejectionCode | None = None
    reason: str | None = None

    def __bool__(self) -> bool:
        return self.allowed


class ExecutionErrorCode(StrEnum):
    """Typed failure and unwind outcome codes for arbitrage execution."""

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
    SPREAD_EVAPORATED_ON_ARRIVAL = "spread_evaporated_on_arrival"
    ONE_LEG_MARKET_UNWIND = "one_leg_market_unwind"
    ONE_LEG_UNWIND_FAILED = "one_leg_unwind_failed"


class TransferBlockCode(StrEnum):
    """Typed reasons why a cross-exchange transfer or route is blocked."""

    WALLET_NOT_SYNCED = "wallet_not_synced"
    WITHDRAW_SUSPENDED = "withdraw_suspended"
    DEPOSIT_SUSPENDED = "deposit_suspended"
    BELOW_MIN_WITHDRAW = "below_min_withdraw"
    NO_COMMON_NETWORK = "no_common_network"
    INVALID_PAIR = "invalid_pair"


class ExchangeReadinessCode(StrEnum):
    """Typed reasons why an exchange feed/telemetry fails readiness checks."""

    FEED_UNHEALTHY = "feed_unhealthy"
    WARMUP_INCOMPLETE = "warmup_incomplete"
    TELEMETRY_STALE = "telemetry_stale"
    WS_RTT_EXCEEDED = "ws_rtt_exceeded"
    REST_RTT_EXCEEDED = "rest_rtt_exceeded"


@dataclass(frozen=True, slots=True)
class ExchangeReadinessResult:
    """Outcome of checking exchange feed health and telemetry freshness."""

    ready: bool
    code: ExchangeReadinessCode | None = None
    reason: str | None = None

    def __bool__(self) -> bool:
        return self.ready
