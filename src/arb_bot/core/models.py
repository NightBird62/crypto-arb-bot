"""Domain models for Crypto Arb Bot.

CRITICAL RULE: All prices, volumes, fees, spreads, and PnL values strictly use
decimal.Decimal. Passing float values is explicitly rejected at validation time.
"""

from decimal import Decimal
from typing import Annotated, Any

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field


def _reject_float_and_bool(value: Any) -> Any:
    """Reject float and bool inputs to enforce exact decimal arithmetic."""
    if isinstance(value, (float, bool)):
        msg = (
            "Float and boolean values are strictly forbidden for monetary, "
            "volume, fee, and PnL fields; use decimal.Decimal or str."
        )
        raise ValueError(msg)
    return value


StrictDecimal = Annotated[Decimal, BeforeValidator(_reject_float_and_bool)]
OrderBookLevel = tuple[StrictDecimal, StrictDecimal]


class Quote(BaseModel):
    """Normalized top-of-book quote from an exchange."""

    model_config = ConfigDict(frozen=True)

    exchange: str = Field(..., min_length=1, description="Exchange identifier, e.g. binance")
    symbol: str = Field(..., min_length=3, description="Trading pair in BASE/QUOTE format")
    bid_price: StrictDecimal
    bid_volume: StrictDecimal
    ask_price: StrictDecimal
    ask_volume: StrictDecimal
    timestamp_ms: int


class TradeSignal(BaseModel):
    """Arbitrage opportunity signal emitted when net spread exceeds risk thresholds."""

    model_config = ConfigDict(frozen=True)

    pair: str = Field(..., min_length=3, description="Trading pair in BASE/QUOTE format")
    buy_exchange: str = Field(..., min_length=1)
    sell_exchange: str = Field(..., min_length=1)
    buy_price: StrictDecimal
    sell_price: StrictDecimal
    spread_net_pct: StrictDecimal
    estimated_profit_usdt: StrictDecimal
    timestamp_ms: int


class ExecutionResult(BaseModel):
    """Outcome of a simulated (Shadow Mode / Paper Trading) arbitrage execution."""

    model_config = ConfigDict(frozen=True)

    signal_id: str = Field(..., min_length=1)
    buy_exchange: str = Field(..., min_length=1)
    sell_exchange: str = Field(..., min_length=1)
    executed_buy_price: StrictDecimal
    executed_sell_price: StrictDecimal
    volume: StrictDecimal
    net_pnl_usdt: StrictDecimal
    fees_total_usdt: StrictDecimal
    success: bool
    error_message: str | None = None
    timestamp_ms: int


class OrderBookSnapshot(BaseModel):
    """Point-in-time L2 order book snapshot with (price, volume) levels."""

    model_config = ConfigDict(frozen=True)

    exchange: str = Field(..., min_length=1)
    symbol: str = Field(..., min_length=3, description="Trading pair in BASE/QUOTE format")
    bids: list[OrderBookLevel]
    asks: list[OrderBookLevel]
    timestamp_ms: int
