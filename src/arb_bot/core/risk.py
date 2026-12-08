"""Pure risk management (read-only check) and sliding-window trade rate limiting (commit)."""

from collections import deque
from decimal import Decimal

from arb_bot.core.errors import RiskCheckResult, RiskRejectionCode
from arb_bot.core.models import TradeSignal
from arb_bot.core.types import ZERO, to_strict_decimal


class RiskManager:
    """Validates arbitrage TradeSignals against spread, profit, size, and rate limits."""

    def __init__(
        self,
        min_spread_pct: Decimal | str = Decimal("0.05"),
        max_trades_per_min: int = 10,
        trade_size_usdt: Decimal | str = Decimal("50.0"),
        max_trade_size_usdt: Decimal | str | None = None,
        window_ms: int = 60_000,
        enforce_wallet_transfer_checks: bool = True,
        min_profit_threshold_usdt: Decimal | str | None = None,
    ) -> None:
        if max_trades_per_min < 0:
            raise ValueError("max_trades_per_min must be non-negative.")
        if window_ms <= 0:
            raise ValueError("window_ms must be strictly positive.")

        self._min_spread_pct = to_strict_decimal(min_spread_pct, "min_spread_pct")
        self._max_trades_per_min = max_trades_per_min
        self._trade_size_usdt = to_strict_decimal(trade_size_usdt, "trade_size_usdt")
        self._max_trade_size_usdt = (
            to_strict_decimal(max_trade_size_usdt, "max_trade_size_usdt")
            if max_trade_size_usdt is not None
            else self._trade_size_usdt
        )
        self._window_ms = window_ms
        self._enforce_wallet_transfer_checks = bool(enforce_wallet_transfer_checks)
        self._min_profit_threshold_usdt = (
            to_strict_decimal(min_profit_threshold_usdt, "min_profit_threshold_usdt")
            if min_profit_threshold_usdt is not None
            else None
        )
        if self._min_profit_threshold_usdt is not None and self._min_profit_threshold_usdt < ZERO:
            raise ValueError("min_profit_threshold_usdt must be non-negative.")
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

    def _active_trade_count(self, now_ms: int) -> int:
        """Count active timestamps within `(now_ms - window_ms, now_ms]` without mutating state."""
        cutoff_ms = now_ms - self._window_ms
        return sum(1 for ts in self._trade_timestamps if ts > cutoff_ms)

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
        min_profit_threshold_usdt: Decimal | str | None = None,
    ) -> None:
        """Dynamically update risk parameters during live configuration reload."""
        if max_trades_per_min is not None:
            if max_trades_per_min < 0:
                raise ValueError("max_trades_per_min must be non-negative.")
            self._max_trades_per_min = max_trades_per_min
        if min_spread_pct is not None:
            self._min_spread_pct = to_strict_decimal(min_spread_pct, "min_spread_pct")
        if trade_size_usdt is not None:
            parsed_size = to_strict_decimal(trade_size_usdt, "trade_size_usdt")
            self._trade_size_usdt = parsed_size
            if max_trade_size_usdt is None:
                self._max_trade_size_usdt = parsed_size
        if max_trade_size_usdt is not None:
            self._max_trade_size_usdt = to_strict_decimal(
                max_trade_size_usdt,
                "max_trade_size_usdt",
            )
        if enforce_wallet_transfer_checks is not None:
            self._enforce_wallet_transfer_checks = bool(enforce_wallet_transfer_checks)
        if min_profit_threshold_usdt is not None:
            parsed_profit = to_strict_decimal(
                min_profit_threshold_usdt,
                "min_profit_threshold_usdt",
            )
            if parsed_profit < ZERO:
                raise ValueError("min_profit_threshold_usdt must be non-negative.")
            self._min_profit_threshold_usdt = parsed_profit

    def commit(self, timestamp_ms: int) -> None:
        """Record a committed trade timestamp in the sliding rate-limit window."""
        self._prune_expired_timestamps(timestamp_ms)
        self._trade_timestamps.append(timestamp_ms)

    def check(
        self,
        signal: TradeSignal,
        *,
        now_ms: int,
        trade_size_usdt: Decimal | str | None = None,
        effective_min_spread_pct: Decimal | None = None,
    ) -> RiskCheckResult:
        """Pure validation of spread, profit, position size, and rate limit (no state mutation)."""
        min_spread = (
            effective_min_spread_pct
            if effective_min_spread_pct is not None
            else self._min_spread_pct
        )
        if signal.spread_net_pct < min_spread or (
            min_spread > ZERO and signal.spread_net_pct <= ZERO
        ):
            return RiskCheckResult(
                allowed=False,
                code=RiskRejectionCode.SPREAD_BELOW_THRESHOLD,
                reason=(
                    f"spread_net_pct={signal.spread_net_pct}% < min={min_spread}% "
                    f"on {signal.pair}"
                ),
            )

        if signal.buy_price <= ZERO or signal.sell_price <= ZERO:
            return RiskCheckResult(
                allowed=False,
                code=RiskRejectionCode.NON_POSITIVE_PRICES,
                reason=(
                    f"non-positive prices buy={signal.buy_price}, sell={signal.sell_price} "
                    f"on {signal.pair}"
                ),
            )

        if signal.sell_price <= signal.buy_price:
            return RiskCheckResult(
                allowed=False,
                code=RiskRejectionCode.ZERO_OR_NEGATIVE_SPREAD,
                reason=(
                    f"zero or negative spread buy={signal.buy_price}, sell={signal.sell_price} "
                    f"on {signal.pair}"
                ),
            )

        if self._min_profit_threshold_usdt is not None:
            if signal.estimated_profit_usdt <= self._min_profit_threshold_usdt:
                return RiskCheckResult(
                    allowed=False,
                    code=RiskRejectionCode.PROFIT_BELOW_THRESHOLD,
                    reason=(
                        f"estimated_profit_usdt={signal.estimated_profit_usdt} <= "
                        f"min={self._min_profit_threshold_usdt} on {signal.pair}"
                    ),
                )
        elif self._min_spread_pct > ZERO and signal.estimated_profit_usdt <= ZERO:
            return RiskCheckResult(
                allowed=False,
                code=RiskRejectionCode.PROFIT_BELOW_THRESHOLD,
                reason=(
                    f"non-positive estimated_profit_usdt={signal.estimated_profit_usdt} "
                    f"on {signal.pair}"
                ),
            )

        effective_size = (
            to_strict_decimal(trade_size_usdt, "trade_size_usdt")
            if trade_size_usdt is not None
            else self._trade_size_usdt
        )
        if effective_size <= ZERO or effective_size > self._max_trade_size_usdt:
            return RiskCheckResult(
                allowed=False,
                code=RiskRejectionCode.INVALID_TRADE_SIZE,
                reason=(
                    f"invalid trade_size_usdt={effective_size} (max={self._max_trade_size_usdt}) "
                    f"on {signal.pair}"
                ),
            )

        active_trades = self._active_trade_count(now_ms)
        if active_trades >= self._max_trades_per_min:
            return RiskCheckResult(
                allowed=False,
                code=RiskRejectionCode.RATE_LIMIT_EXCEEDED,
                reason=(
                    f"rate limit exceeded ({active_trades}/{self._max_trades_per_min}) "
                    f"on {signal.pair}"
                ),
            )

        return RiskCheckResult(allowed=True)
