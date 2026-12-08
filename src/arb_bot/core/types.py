"""Core domain constants, enums, and pure-Decimal conversion helpers."""

from collections.abc import Sequence
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any, Self

ZERO = Decimal("0")
ONE = Decimal("1")
TWO = Decimal("2")
HUNDRED = Decimal("100")
THOUSAND = Decimal("1000")
TEN_THOUSAND = Decimal("10000")
VOLUME_QUANTIZE = Decimal("0.00000001")
PRICE_QUANTIZE = Decimal("0.000000000001")


class ExchangeId(StrEnum):
    """Canonical spot exchange identifiers."""

    BINANCE = "binance"
    BYBIT = "bybit"
    OKX = "okx"

    @classmethod
    def parse(cls, value: Self | str) -> Self:
        """Parse an exchange name case-insensitively into ExchangeId."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(f"Exchange identifier must be str or ExchangeId, got {type(value).__name__}.")
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            raise ValueError(f"Unsupported exchange '{value}'.") from exc


class Side(StrEnum):
    """Order execution side."""

    BUY = "buy"
    SELL = "sell"

    @classmethod
    def parse(cls, value: Self | str) -> Self:
        """Parse an order side case-insensitively into Side."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(f"Side must be str or Side, got {type(value).__name__}.")
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            raise ValueError(f"Invalid side '{value}'; expected 'buy' or 'sell'.") from exc


class OrderType(StrEnum):
    """Supported execution order types."""

    MARKET = "market"
    LIMIT_IOC = "limit_ioc"

    @classmethod
    def parse(cls, value: Self | str) -> Self:
        """Parse an order type case-insensitively into OrderType."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(f"OrderType must be str or OrderType, got {type(value).__name__}.")
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            raise ValueError(
                f"Unsupported order_type '{value}'; expected 'market' or 'limit_ioc'."
            ) from exc


class FeeMode(StrEnum):
    """Trading fee currency settlement convention."""

    QUOTE_ALWAYS = "quote_always"
    BASE_ON_BUY = "base_on_buy"

    @classmethod
    def parse(cls, value: Self | str) -> Self:
        """Parse a fee currency mode case-insensitively into FeeMode."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(f"FeeMode must be str or FeeMode, got {type(value).__name__}.")
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            raise ValueError(
                f"Unsupported fee_currency_mode '{value}'; expected 'quote_always' or 'base_on_buy'."
            ) from exc


class ExecutionStatus(StrEnum):
    """Explicit outcome variants for arbitrage execution."""

    FULL_ARBITRAGE = "full_arbitrage"
    ONE_LEG_UNWOUND = "one_leg_unwound"
    ONE_LEG_FAILED = "one_leg_failed"
    REJECTED_PRE_TRADE = "rejected_pre_trade"

    @property
    def is_full_success(self) -> bool:
        """Return True only when both legs filled cleanly without emergency unwind."""
        return self is ExecutionStatus.FULL_ARBITRAGE

    @property
    def is_executed(self) -> bool:
        """Return True when at least one order leg executed and generated realized PnL/fees."""
        return self in (
            ExecutionStatus.FULL_ARBITRAGE,
            ExecutionStatus.ONE_LEG_UNWOUND,
            ExecutionStatus.ONE_LEG_FAILED,
        )

    @classmethod
    def parse(cls, value: Self | str) -> Self:
        """Parse an execution status case-insensitively into ExecutionStatus."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(
                f"ExecutionStatus must be str or ExecutionStatus, got {type(value).__name__}."
            )
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            raise ValueError(f"Unsupported execution status '{value}'.") from exc


class LatencyMode(StrEnum):
    """Latency simulation operating mode."""

    LIVE = "live"
    HYBRID = "hybrid"
    STATIC = "static"

    @classmethod
    def parse(cls, value: Self | str) -> Self:
        """Parse a latency mode case-insensitively into LatencyMode."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(f"LatencyMode must be str or LatencyMode, got {type(value).__name__}.")
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            raise ValueError(
                f"Invalid latency_mode '{value}'; expected 'live', 'hybrid', or 'static'."
            ) from exc


class LatencyLeg(StrEnum):
    """Latency sampling leg type."""

    ORDER = "order"
    FEED = "feed"

    @classmethod
    def parse(cls, value: Self | str) -> Self:
        """Parse a latency leg case-insensitively into LatencyLeg."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(f"LatencyLeg must be str or LatencyLeg, got {type(value).__name__}.")
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            raise ValueError(f"Invalid latency leg '{value}'; expected 'order' or 'feed'.") from exc


def to_strict_decimal(
    value: Any,
    field_name: str,
    *,
    require_finite: bool = True,
) -> Decimal:
    """Convert Decimal/str/int to Decimal while strictly rejecting float, bool, and non-finite values."""
    if isinstance(value, (float, bool)):
        raise ValueError(
            f"Float and boolean values are strictly forbidden for {field_name}; "
            "use decimal.Decimal or str."
        )
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, (str, int)):
        try:
            result = Decimal(value)
        except InvalidOperation as exc:
            raise ValueError(f"Invalid decimal value for {field_name}: {value!r}.") from exc
    else:
        raise ValueError(f"Unsupported type {type(value).__name__} for {field_name}.")

    if require_finite and not result.is_finite():
        raise ValueError(f"{field_name} must be a finite Decimal, got {result}.")
    return result


def to_strict_int(value: Any, field_name: str) -> int:
    """Convert int/str to int while strictly rejecting bool and float."""
    if isinstance(value, (bool, float)):
        raise ValueError(f"{field_name} must be an integer, got {type(value).__name__}.")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError as exc:
            raise ValueError(f"Invalid integer value for {field_name}: {value!r}.") from exc
    raise ValueError(f"Unsupported type {type(value).__name__} for {field_name}.")


def split_pair(pair: str) -> tuple[str, str]:
    """Split and validate a `BASE/QUOTE` symbol into uppercase `(base, quote)` assets."""
    if not isinstance(pair, str):
        raise ValueError(f"Trading pair must be str, got {type(pair).__name__}.")
    parts = pair.split("/")
    if len(parts) != 2 or not parts[0].strip() or not parts[1].strip():
        raise ValueError(f"Invalid trading pair format '{pair}'; expected BASE/QUOTE.")
    return parts[0].strip().upper(), parts[1].strip().upper()


def normalize_pair(raw_pair: str) -> str:
    """Normalize a raw pair such as `sol/usdt` or `SOLUSDT` into `BASE/QUOTE`."""
    cleaned = raw_pair.strip().upper()
    if "/" in cleaned:
        base, quote = split_pair(cleaned)
        return f"{base}/{quote}"
    if cleaned.endswith("USDT") and len(cleaned) > 4:
        return f"{cleaned[:-4]}/USDT"
    raise ValueError(f"Invalid trading pair format '{raw_pair}'; expected BASE/QUOTE.")


def to_exchange_symbol(pair: str) -> str:
    """Convert canonical `BASE/QUOTE` pair into exchange concatenated symbol `BASEQUOTE`."""
    base, quote = split_pair(pair)
    return f"{base}{quote}"


def median_int(values: Sequence[int]) -> int:
    """Compute exact integer median of a non-empty sequence without using floats."""
    if not values:
        raise ValueError("median_int requires at least one value.")
    ordered = sorted(values)
    n = len(ordered)
    mid = n // 2
    if n % 2 == 1:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) // 2
