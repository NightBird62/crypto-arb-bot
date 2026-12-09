"""Pure domain trade cooldown tracker to prevent duplicate-quote storms."""

from dataclasses import dataclass
from decimal import Decimal

from arb_bot.core.models import TradeSignal
from arb_bot.core.types import ExchangeId


@dataclass(frozen=True, slots=True)
class _LastTradeRecord:
    buy_exchange: ExchangeId
    sell_exchange: ExchangeId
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
        self._last_failure_by_route: dict[tuple[str, ExchangeId, ExchangeId], int] = {}

    def is_in_cooldown(self, signal: TradeSignal, now_ms: int) -> bool:
        """Return True if `signal` should be suppressed due to per-pair/quote/failure cooldown."""
        if self._failure_cooldown_ms > 0:
            route_key = (signal.pair, signal.buy_exchange, signal.sell_exchange)
            last_fail_ms = self._last_failure_by_route.get(route_key)
            if last_fail_ms is not None and (now_ms - last_fail_ms) < self._failure_cooldown_ms:
                return True

        last_ok = self._last_success_by_pair.get(signal.pair)
        if last_ok is None:
            return False

        elapsed_ms = now_ms - last_ok.timestamp_ms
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
        return bool(
            self._same_quote_cooldown_ms > 0
            and same_route_and_standing_leg
            and elapsed_ms < self._same_quote_cooldown_ms
        )

    def record_success(self, signal: TradeSignal, timestamp_ms: int) -> None:
        """Record a successful trade for pair/same-quote cooldown tracking."""
        self._last_success_by_pair[signal.pair] = _LastTradeRecord(
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            buy_price=signal.buy_price,
            sell_price=signal.sell_price,
            timestamp_ms=timestamp_ms,
        )
        self._last_failure_by_route.pop(
            (signal.pair, signal.buy_exchange, signal.sell_exchange),
            None,
        )

    def record_failure(self, signal: TradeSignal, timestamp_ms: int) -> None:
        """Record a failed execution attempt for route failure cooldown tracking."""
        self._last_failure_by_route[(signal.pair, signal.buy_exchange, signal.sell_exchange)] = (
            timestamp_ms
        )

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
