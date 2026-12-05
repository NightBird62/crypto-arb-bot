"""Risk management and sliding-window trade rate limiting."""

from collections import deque
from decimal import Decimal
import time
from typing import Any

from loguru import logger

from arb_bot.core.models import TradeSignal

ZERO = Decimal("0")


def _to_strict_decimal(value: Any, field_name: str) -> Decimal:
    """Convert str/int/Decimal to Decimal while strictly rejecting float and bool."""
    if isinstance(value, (float, bool)):
        msg = f"{field_name} must not be float or bool; use decimal.Decimal or str."
        raise ValueError(msg)
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (str, int)):
        return Decimal(value)
    msg = f"Unsupported type {type(value).__name__} for {field_name}."
    raise TypeError(msg)


class RiskManager:
    """Validates arbitrage TradeSignals against spread, position size, and rate limits."""

    def __init__(
        self,
        min_spread_pct: Decimal | str = Decimal("0.05"),
        max_trades_per_min: int = 10,
        trade_size_usdt: Decimal | str = Decimal("50.0"),
        max_trade_size_usdt: Decimal | str | None = None,
        window_ms: int = 60_000,
        enforce_wallet_transfer_checks: bool = True,
    ) -> None:
        if max_trades_per_min < 0:
            raise ValueError("max_trades_per_min must be non-negative.")
        if window_ms <= 0:
            raise ValueError("window_ms must be strictly positive.")

        self._min_spread_pct = _to_strict_decimal(min_spread_pct, "min_spread_pct")
        self._max_trades_per_min = max_trades_per_min
        self._trade_size_usdt = _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
        self._max_trade_size_usdt = (
            _to_strict_decimal(max_trade_size_usdt, "max_trade_size_usdt")
            if max_trade_size_usdt is not None
            else self._trade_size_usdt
        )
        self._window_ms = window_ms
        self._enforce_wallet_transfer_checks = bool(enforce_wallet_transfer_checks)
        self._trade_timestamps: deque[int] = deque()

    @property
    def enforce_wallet_transfer_checks(self) -> bool:
        """Whether wallet deposit/withdrawal checks block signal execution."""
        return self._enforce_wallet_transfer_checks

    @property
    def trade_size_usdt(self) -> Decimal:
        """Configured position notional size in USDT."""
        return self._trade_size_usdt

    @property
    def max_trade_size_usdt(self) -> Decimal:
        """Maximum allowed position notional size in USDT."""
        return self._max_trade_size_usdt

    def _prune_expired_timestamps(self, now_ms: int) -> None:
        """Evict timestamps older than the sliding rate-limit window."""
        cutoff_ms = now_ms - self._window_ms
        while self._trade_timestamps and self._trade_timestamps[0] <= cutoff_ms:
            self._trade_timestamps.popleft()

    def reset(self) -> None:
        """Clear the sliding-window rate-limit history."""
        self._trade_timestamps.clear()

    def update_parameters(
        self,
        *,
        min_spread_pct: Decimal | str | None = None,
        max_trades_per_min: int | None = None,
        trade_size_usdt: Decimal | str | None = None,
        max_trade_size_usdt: Decimal | str | None = None,
        enforce_wallet_transfer_checks: bool | None = None,
    ) -> None:
        """Dynamically update risk parameters during live configuration reload."""
        if max_trades_per_min is not None:
            if max_trades_per_min < 0:
                raise ValueError("max_trades_per_min must be non-negative.")
            self._max_trades_per_min = max_trades_per_min
        if min_spread_pct is not None:
            self._min_spread_pct = _to_strict_decimal(min_spread_pct, "min_spread_pct")
        if trade_size_usdt is not None:
            parsed_size = _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
            self._trade_size_usdt = parsed_size
            if max_trade_size_usdt is None:
                self._max_trade_size_usdt = parsed_size
        if max_trade_size_usdt is not None:
            self._max_trade_size_usdt = _to_strict_decimal(
                max_trade_size_usdt,
                "max_trade_size_usdt",
            )
        if enforce_wallet_transfer_checks is not None:
            self._enforce_wallet_transfer_checks = bool(enforce_wallet_transfer_checks)

    def record_trade(self, timestamp_ms: int | None = None) -> None:
        """Record a successful trade timestamp in the sliding rate-limit window."""
        ts_ms = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
        self._prune_expired_timestamps(ts_ms)
        self._trade_timestamps.append(ts_ms)

    def validate(
        self,
        signal: TradeSignal,
        trade_size_usdt: Decimal | str | None = None,
        *,
        record_trade: bool = True,
        effective_min_spread_pct: Decimal | None = None,
    ) -> bool:
        """Validate spread threshold, position size, and sliding-window rate limit."""
        min_spread = (
            effective_min_spread_pct
            if effective_min_spread_pct is not None
            else self._min_spread_pct
        )
        if signal.spread_net_pct < min_spread or (
            min_spread > ZERO and signal.spread_net_pct <= ZERO
        ):
            logger.warning(
                "Signal rejected (spread below threshold) | pair={} | spread_net_pct={} | min={}",
                signal.pair,
                signal.spread_net_pct,
                min_spread,
            )
            return False

        if signal.buy_price <= ZERO or signal.sell_price <= ZERO:
            logger.warning(
                "Signal rejected (non-positive prices) | pair={} | buy={} | sell={}",
                signal.pair,
                signal.buy_price,
                signal.sell_price,
            )
            return False

        if self._min_spread_pct > ZERO and signal.estimated_profit_usdt <= ZERO:
            logger.warning(
                "Signal rejected (non-positive estimated profit) | pair={} | profit={}",
                signal.pair,
                signal.estimated_profit_usdt,
            )
            return False

        effective_size = (
            _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
            if trade_size_usdt is not None
            else self._trade_size_usdt
        )
        if effective_size <= ZERO or effective_size > self._max_trade_size_usdt:
            logger.warning(
                "Signal rejected (invalid trade_size_usdt) | pair={} | size={} | max={}",
                signal.pair,
                effective_size,
                self._max_trade_size_usdt,
            )
            return False

        now_ms = int(time.time() * 1000)
        self._prune_expired_timestamps(now_ms)

        if len(self._trade_timestamps) >= self._max_trades_per_min:
            logger.warning(
                "Signal rejected (rate limit exceeded) | pair={} | trades_in_window={}/{}",
                signal.pair,
                len(self._trade_timestamps),
                self._max_trades_per_min,
            )
            return False

        if record_trade:
            self._trade_timestamps.append(now_ms)
        return True
