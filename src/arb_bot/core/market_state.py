"""In-memory market state, clock-skew normalization, L2 update rate, and quote freshness."""

from collections import deque
from collections.abc import Callable
from decimal import Decimal
import time

from arb_bot.core.models import OrderBookLevel, OrderBookSnapshot, Quote

ZERO = Decimal("0")
THOUSAND = Decimal("1000")
MAX_L2_UPDATE_WINDOW_SAMPLES = 10_000


class _FreshnessCheckDescriptor:
    """Allows `is_quote_fresh` to be called on both `MarketState` class and instances."""

    def __get__(
        self,
        instance: "MarketState | None",
        owner: type["MarketState"],
    ) -> Callable[..., bool]:
        def _is_quote_fresh(
            quote: Quote,
            max_age_ms: int,
            *,
            now_ms: int | None = None,
        ) -> bool:
            if max_age_ms < 0:
                raise ValueError("max_age_ms must be non-negative.")
            current_time_ms = now_ms if now_ms is not None else int(time.time() * 1000)
            normalized_ts_ms = (
                instance.normalize_quote_timestamp_ms(quote)
                if instance is not None
                else quote.timestamp_ms
            )
            age_ms = current_time_ms - normalized_ts_ms
            return age_ms <= max_age_ms

        return _is_quote_fresh


class MarketState:
    """Maintains latest top-of-book quotes and L2 orderbooks indexed by symbol -> exchange."""

    def __init__(self, *, update_rate_window_ms: int = 5_000) -> None:
        if update_rate_window_ms <= 0:
            raise ValueError("update_rate_window_ms must be strictly positive.")
        self._quotes: dict[str, dict[str, Quote]] = {}
        self._orderbooks: dict[str, dict[str, OrderBookSnapshot]] = {}
        self._clock_offsets_ms: dict[str, int] = {}
        self._update_rate_window_ms = update_rate_window_ms
        self._l2_update_timestamps_ms: dict[str, deque[int]] = {}

    @property
    def quotes(self) -> dict[str, dict[str, Quote]]:
        """Return a shallow snapshot of symbol -> exchange -> Quote mappings."""
        return {
            symbol: dict(exchange_map)
            for symbol, exchange_map in self._quotes.items()
        }

    def set_clock_offset(self, exchange: str, offset_ms: int) -> None:
        """Record calibrated exchange clock offset (server_time - local_time) in milliseconds."""
        if isinstance(offset_ms, (float, bool)):
            raise ValueError("offset_ms must be an integer number of milliseconds.")
        self._clock_offsets_ms[exchange.lower()] = int(offset_ms)

    def get_clock_offset(self, exchange: str) -> int:
        """Return calibrated clock offset (ms) for `exchange`, defaulting to 0."""
        return self._clock_offsets_ms.get(exchange.lower(), 0)

    def normalize_timestamp_ms(self, exchange: str, timestamp_ms: int) -> int:
        """Normalize an exchange timestamp into local clock time using calibrated clock offset."""
        return timestamp_ms - self.get_clock_offset(exchange)

    def normalize_quote_timestamp_ms(self, quote: Quote) -> int:
        """Normalize a Quote's exchange timestamp into local clock time."""
        return self.normalize_timestamp_ms(quote.exchange, quote.timestamp_ms)

    def quote_skew_ms(self, quote_a: Quote, quote_b: Quote) -> int:
        """Compute cross-exchange quote timestamp skew (ms) after clock-offset normalization."""
        ts_a = self.normalize_quote_timestamp_ms(quote_a)
        ts_b = self.normalize_quote_timestamp_ms(quote_b)
        return abs(ts_a - ts_b)

    def update_quote(self, quote: Quote) -> None:
        """Store or overwrite the latest quote for its symbol and exchange."""
        self._quotes.setdefault(quote.symbol, {})[quote.exchange] = quote

    def update_orderbook(
        self,
        orderbook: OrderBookSnapshot,
        *,
        received_at_ms: int | None = None,
    ) -> None:
        """Store or overwrite the latest L2 OrderBookSnapshot and record its update timestamp."""
        self._orderbooks.setdefault(orderbook.symbol, {})[orderbook.exchange] = orderbook
        ts_ms = received_at_ms if received_at_ms is not None else int(time.time() * 1000)
        window = self._l2_update_timestamps_ms.setdefault(
            orderbook.symbol,
            deque(maxlen=MAX_L2_UPDATE_WINDOW_SAMPLES),
        )
        window.append(ts_ms)
        cutoff = ts_ms - self._update_rate_window_ms
        while window and window[0] < cutoff:
            window.popleft()

    def get_l2_update_rate(
        self,
        symbol: str,
        *,
        now_ms: int | None = None,
    ) -> Decimal:
        """Return rolling L2 update rate (updates/sec) for `symbol` as an exact Decimal."""
        window = self._l2_update_timestamps_ms.get(symbol)
        if not window:
            return ZERO
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        cutoff = ts_ms - self._update_rate_window_ms
        while window and window[0] < cutoff:
            window.popleft()
        if not window:
            return ZERO
        return (Decimal(len(window)) * THOUSAND) / Decimal(self._update_rate_window_ms)

    def clear(self) -> None:
        """Remove all stored quotes, orderbooks, clock offsets, and update-rate counters."""
        self._quotes.clear()
        self._orderbooks.clear()
        self._clock_offsets_ms.clear()
        self._l2_update_timestamps_ms.clear()

    def get_quote(self, symbol: str, exchange: str) -> Quote | None:
        """Retrieve the latest quote for a specific trading pair and exchange."""
        return self._quotes.get(symbol, {}).get(exchange)

    def get_orderbook(self, symbol: str, exchange: str) -> OrderBookSnapshot | None:
        """Retrieve the latest L2 OrderBookSnapshot for a specific trading pair and exchange."""
        return self._orderbooks.get(symbol, {}).get(exchange)

    def get_pair_quotes(self, symbol: str) -> dict[str, Quote]:
        """Retrieve all exchange quotes currently stored for a trading pair."""
        return dict(self._quotes.get(symbol, {}))

    def consume_liquidity(
        self,
        exchange: str,
        symbol: str,
        side: str,
        volume: Decimal,
    ) -> None:
        """Subtract simulated filled `volume` from local L2 orderbook and BBO quote."""
        if volume <= ZERO or side not in {"buy", "sell"}:
            return

        book = self._orderbooks.get(symbol, {}).get(exchange)
        new_top_price: Decimal | None = None
        new_top_vol: Decimal | None = None

        if book is not None:
            raw_levels = book.asks if side == "buy" else book.bids
            remaining = volume
            updated_levels: list[OrderBookLevel] = []
            for px, vol in raw_levels:
                if remaining > ZERO:
                    if vol <= remaining:
                        remaining -= vol
                        continue
                    updated_levels.append((px, vol - remaining))
                    remaining = ZERO
                else:
                    updated_levels.append((px, vol))

            new_book = (
                book.model_copy(update={"asks": updated_levels})
                if side == "buy"
                else book.model_copy(update={"bids": updated_levels})
            )
            self._orderbooks.setdefault(symbol, {})[exchange] = new_book
            if updated_levels:
                new_top_price, new_top_vol = updated_levels[0]
            else:
                new_top_price, new_top_vol = ZERO, ZERO

        quote = self._quotes.get(symbol, {}).get(exchange)
        if quote is not None:
            if side == "buy":
                if new_top_price is not None and new_top_vol is not None:
                    updated_quote = quote.model_copy(
                        update={"ask_price": new_top_price, "ask_volume": new_top_vol}
                    )
                else:
                    rem_vol = max(ZERO, quote.ask_volume - volume)
                    updated_quote = quote.model_copy(update={"ask_volume": rem_vol})
            else:
                if new_top_price is not None and new_top_vol is not None:
                    updated_quote = quote.model_copy(
                        update={"bid_price": new_top_price, "bid_volume": new_top_vol}
                    )
                else:
                    rem_vol = max(ZERO, quote.bid_volume - volume)
                    updated_quote = quote.model_copy(update={"bid_volume": rem_vol})
            self._quotes.setdefault(symbol, {})[exchange] = updated_quote

    is_quote_fresh = _FreshnessCheckDescriptor()
