"""Pure stdlib immutable domain models with construction-time invariant checks.

CRITICAL RULE: All prices, volumes, fees, spreads, and PnL values strictly use
decimal.Decimal. Float/boolean/non-finite inputs are rejected on construction.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal

from arb_bot.core.errors import ExecutionErrorCode, ModelValidationError
from arb_bot.core.types import (
    ZERO,
    ExchangeId,
    ExecutionStatus,
    split_pair,
    to_strict_decimal,
    to_strict_int,
)

OrderBookLevel = tuple[Decimal, Decimal]


def _coerce_decimal_field(value: object, field_name: str) -> Decimal:
    try:
        return to_strict_decimal(value, field_name, require_finite=True)
    except ValueError as exc:
        raise ModelValidationError(str(exc)) from exc


def _coerce_exchange(value: ExchangeId | str, field_name: str) -> ExchangeId:
    try:
        return ExchangeId.parse(value)
    except ValueError as exc:
        raise ModelValidationError(f"{field_name}: {exc}") from exc


def _coerce_pair(value: str, field_name: str) -> str:
    try:
        base, quote = split_pair(value)
    except ValueError as exc:
        raise ModelValidationError(f"{field_name}: {exc}") from exc
    return f"{base}/{quote}"


def _coerce_timestamp_ms(value: int, field_name: str = "timestamp_ms") -> int:
    try:
        ts = to_strict_int(value, field_name)
    except ValueError as exc:
        raise ModelValidationError(str(exc)) from exc
    if ts <= 0:
        raise ModelValidationError(f"{field_name} must be strictly positive, got {ts}.")
    return ts


def _coerce_book_levels(
    raw_levels: Sequence[tuple[object, object]],
    *,
    side_label: str,
    descending: bool,
) -> tuple[OrderBookLevel, ...]:
    levels: list[OrderBookLevel] = []
    prev_price: Decimal | None = None
    for idx, entry in enumerate(raw_levels):
        if not isinstance(entry, (tuple, list)) or len(entry) != 2:
            raise ModelValidationError(
                f"{side_label}[{idx}] must be a (price, volume) 2-tuple."
            )
        price = _coerce_decimal_field(entry[0], f"{side_label}[{idx}].price")
        volume = _coerce_decimal_field(entry[1], f"{side_label}[{idx}].volume")
        if price <= ZERO:
            raise ModelValidationError(f"{side_label}[{idx}].price must be positive, got {price}.")
        if volume <= ZERO:
            raise ModelValidationError(f"{side_label}[{idx}].volume must be positive, got {volume}.")
        if prev_price is not None:
            if descending and price >= prev_price:
                raise ModelValidationError(
                    f"{side_label} prices must be strictly descending: {price} >= {prev_price}."
                )
            if not descending and price <= prev_price:
                raise ModelValidationError(
                    f"{side_label} prices must be strictly ascending: {price} <= {prev_price}."
                )
        prev_price = price
        levels.append((price, volume))
    return tuple(levels)


@dataclass(frozen=True, slots=True)
class Quote:
    """Normalized uncrossed top-of-book quote from an exchange."""

    exchange: ExchangeId
    symbol: str
    bid_price: Decimal
    bid_volume: Decimal
    ask_price: Decimal
    ask_volume: Decimal
    timestamp_ms: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "exchange", _coerce_exchange(self.exchange, "exchange"))
        object.__setattr__(self, "symbol", _coerce_pair(self.symbol, "symbol"))
        bid_px = _coerce_decimal_field(self.bid_price, "bid_price")
        bid_vol = _coerce_decimal_field(self.bid_volume, "bid_volume")
        ask_px = _coerce_decimal_field(self.ask_price, "ask_price")
        ask_vol = _coerce_decimal_field(self.ask_volume, "ask_volume")
        if bid_px <= ZERO or ask_px <= ZERO:
            raise ModelValidationError("Quote bid_price and ask_price must be strictly positive.")
        if bid_px >= ask_px:
            raise ModelValidationError(
                f"Crossed/locked Quote rejected: bid_price {bid_px} >= ask_price {ask_px}."
            )
        if bid_vol < ZERO or ask_vol < ZERO:
            raise ModelValidationError("Quote bid_volume and ask_volume must be non-negative.")
        object.__setattr__(self, "bid_price", bid_px)
        object.__setattr__(self, "bid_volume", bid_vol)
        object.__setattr__(self, "ask_price", ask_px)
        object.__setattr__(self, "ask_volume", ask_vol)
        object.__setattr__(self, "timestamp_ms", _coerce_timestamp_ms(self.timestamp_ms))


@dataclass(frozen=True, slots=True)
class OrderBookSnapshot:
    """Point-in-time sorted, uncrossed L2 order book snapshot with `(price, volume)` levels."""

    exchange: ExchangeId
    symbol: str
    bids: tuple[OrderBookLevel, ...]
    asks: tuple[OrderBookLevel, ...]
    timestamp_ms: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "exchange", _coerce_exchange(self.exchange, "exchange"))
        object.__setattr__(self, "symbol", _coerce_pair(self.symbol, "symbol"))
        bids = _coerce_book_levels(self.bids, side_label="bids", descending=True)
        asks = _coerce_book_levels(self.asks, side_label="asks", descending=False)
        if bids and asks and bids[0][0] >= asks[0][0]:
            raise ModelValidationError(
                f"Crossed/locked OrderBookSnapshot rejected: best_bid {bids[0][0]} >= best_ask {asks[0][0]}."
            )
        object.__setattr__(self, "bids", bids)
        object.__setattr__(self, "asks", asks)
        object.__setattr__(self, "timestamp_ms", _coerce_timestamp_ms(self.timestamp_ms))


@dataclass(frozen=True, slots=True)
class TradeSignal:
    """Arbitrage opportunity signal emitted when net spread and profit exceed thresholds."""

    pair: str
    buy_exchange: ExchangeId
    sell_exchange: ExchangeId
    buy_price: Decimal
    sell_price: Decimal
    spread_net_pct: Decimal
    estimated_profit_usdt: Decimal
    timestamp_ms: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "pair", _coerce_pair(self.pair, "pair"))
        buy_ex = _coerce_exchange(self.buy_exchange, "buy_exchange")
        sell_ex = _coerce_exchange(self.sell_exchange, "sell_exchange")
        if buy_ex == sell_ex:
            raise ModelValidationError("buy_exchange and sell_exchange must be distinct.")
        buy_px = _coerce_decimal_field(self.buy_price, "buy_price")
        sell_px = _coerce_decimal_field(self.sell_price, "sell_price")
        if buy_px <= ZERO or sell_px <= ZERO:
            raise ModelValidationError("TradeSignal buy_price and sell_price must be positive.")
        object.__setattr__(self, "buy_exchange", buy_ex)
        object.__setattr__(self, "sell_exchange", sell_ex)
        object.__setattr__(self, "buy_price", buy_px)
        object.__setattr__(self, "sell_price", sell_px)
        object.__setattr__(
            self,
            "spread_net_pct",
            _coerce_decimal_field(self.spread_net_pct, "spread_net_pct"),
        )
        object.__setattr__(
            self,
            "estimated_profit_usdt",
            _coerce_decimal_field(self.estimated_profit_usdt, "estimated_profit_usdt"),
        )
        object.__setattr__(self, "timestamp_ms", _coerce_timestamp_ms(self.timestamp_ms))


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    """Outcome of a simulated (Shadow Mode / Paper Trading) arbitrage execution."""

    signal_id: str
    pair: str
    buy_exchange: ExchangeId
    sell_exchange: ExchangeId
    executed_buy_price: Decimal
    executed_sell_price: Decimal
    volume: Decimal
    net_pnl_usdt: Decimal
    fees_total_usdt: Decimal
    status: ExecutionStatus
    timestamp_ms: int
    error_code: ExecutionErrorCode | None = None
    error_message: str | None = None

    @property
    def success(self) -> bool:
        """Return True only when both legs filled cleanly without emergency unwind."""
        return self.status.is_full_success

    @property
    def is_executed(self) -> bool:
        """Return True when at least one order leg executed and generated realized PnL/fees."""
        return self.status.is_executed

    def __post_init__(self) -> None:
        if not isinstance(self.signal_id, str) or not self.signal_id.strip():
            raise ModelValidationError("signal_id must be a non-empty string.")
        object.__setattr__(self, "pair", _coerce_pair(self.pair, "pair"))
        buy_ex = _coerce_exchange(self.buy_exchange, "buy_exchange")
        sell_ex = _coerce_exchange(self.sell_exchange, "sell_exchange")
        if buy_ex == sell_ex:
            raise ModelValidationError("buy_exchange and sell_exchange must be distinct.")
        buy_px = _coerce_decimal_field(self.executed_buy_price, "executed_buy_price")
        sell_px = _coerce_decimal_field(self.executed_sell_price, "executed_sell_price")
        vol = _coerce_decimal_field(self.volume, "volume")
        net_pnl = _coerce_decimal_field(self.net_pnl_usdt, "net_pnl_usdt")
        fees = _coerce_decimal_field(self.fees_total_usdt, "fees_total_usdt")
        if buy_px < ZERO or sell_px < ZERO or vol < ZERO or fees < ZERO:
            raise ModelValidationError(
                "ExecutionResult prices, volume, and fees_total_usdt must be non-negative."
            )
        try:
            status = ExecutionStatus.parse(self.status)
        except ValueError as exc:
            raise ModelValidationError(str(exc)) from exc
        if status is ExecutionStatus.REJECTED_PRE_TRADE:
            if vol != ZERO or net_pnl != ZERO or fees != ZERO:
                raise ModelValidationError(
                    f"Non-executed result with status={status.value} must have zero volume, PnL, and fees."
                )
        err_code = self.error_code
        if err_code is not None and not isinstance(err_code, ExecutionErrorCode):
            try:
                err_code = ExecutionErrorCode(str(err_code))
            except ValueError as exc:
                raise ModelValidationError(f"Invalid error_code {self.error_code!r}.") from exc

        object.__setattr__(self, "buy_exchange", buy_ex)
        object.__setattr__(self, "sell_exchange", sell_ex)
        object.__setattr__(self, "executed_buy_price", buy_px)
        object.__setattr__(self, "executed_sell_price", sell_px)
        object.__setattr__(self, "volume", vol)
        object.__setattr__(self, "net_pnl_usdt", net_pnl)
        object.__setattr__(self, "fees_total_usdt", fees)
        object.__setattr__(self, "status", status)
        object.__setattr__(self, "error_code", err_code)
        object.__setattr__(self, "timestamp_ms", _coerce_timestamp_ms(self.timestamp_ms))


@dataclass(frozen=True, slots=True)
class FillSimulation:
    """Outcome of simulating execution against top-of-book and order book depth."""

    filled_volume: Decimal
    avg_price: Decimal
    top_of_book_ratio: Decimal
    slippage_bps: Decimal
    fully_filled: bool
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class ExchangeTelemetry:
    """Typed WebSocket + REST latency and feed-health telemetry for an exchange."""

    exchange: ExchangeId
    network_rtt_ms: int | None = None
    feed_delay_ms: int | None = None
    rest_rtt_ms: int | None = None
    rest_rtt_samples: tuple[int, ...] = ()
    clock_offset_ms: int | None = None
    healthy: bool = True
    unhealthy_reason: str | None = None
    updated_at_ms: int = 0
    rest_updated_at_ms: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "exchange", _coerce_exchange(self.exchange, "exchange"))
        if self.rest_rtt_samples:
            object.__setattr__(
                self,
                "rest_rtt_samples",
                tuple(to_strict_int(s, "rest_rtt_samples[]") for s in self.rest_rtt_samples),
            )


@dataclass(frozen=True, slots=True)
class PortfolioSnapshot:
    """Exact Decimal Mark-to-Market portfolio valuation snapshot."""

    timestamp_ms: int
    total_equity_usdt: Decimal
    initial_equity_usdt: Decimal
    realized_arb_pnl_usdt: Decimal
    rebalance_fees_usdt: Decimal
    unrealized_inventory_pnl_usdt: Decimal


@dataclass(frozen=True, slots=True)
class ProfitSummary:
    """Exact Decimal profit and fee summary aggregated from persisted trades."""

    total_trades: int
    successful_trades: int
    failed_trades: int
    total_net_pnl_usdt: Decimal
    total_fees_usdt: Decimal
    total_gross_pnl_usdt: Decimal
    pnl_by_pair: Mapping[str, Decimal]
    realized_arb_pnl_usdt: Decimal = ZERO
    rebalance_fees_usdt: Decimal = ZERO
    latest_snapshot: PortfolioSnapshot | None = None
    full_arbitrage_trades: int = 0
    one_leg_unwound_trades: int = 0
    one_leg_failed_trades: int = 0
    rejected_pre_trade_trades: int = 0
    pnl_by_status: Mapping[ExecutionStatus, Decimal] = field(default_factory=dict)
