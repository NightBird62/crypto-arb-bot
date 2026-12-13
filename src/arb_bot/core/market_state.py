"""In-memory market state, immutable snapshots, clock-skew normalization, and L2 update rate."""

from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, replace
from decimal import Decimal
from types import MappingProxyType

from arb_bot.core.models import OrderBookLevel, OrderBookSnapshot, Quote
from arb_bot.core.types import THOUSAND, ZERO, ExchangeId, Side, to_strict_int

MAX_L2_UPDATE_WINDOW_SAMPLES = 10_000


def _lookup_clock_offset_ms(
    clock_offsets_ms: Mapping[ExchangeId, int],
    exchange: ExchangeId | str,
) -> int:
    return clock_offsets_ms.get(ExchangeId.parse(exchange), 0)


def _normalize_timestamp_ms(
    clock_offsets_ms: Mapping[ExchangeId, int],
    exchange: ExchangeId | str,
    timestamp_ms: int,
) -> int:
    return timestamp_ms - _lookup_clock_offset_ms(clock_offsets_ms, exchange)


def _compute_quote_skew_ms(
    clock_offsets_ms: Mapping[ExchangeId, int],
    quote_a: Quote,
    quote_b: Quote,
) -> int:
    ts_a = _normalize_timestamp_ms(clock_offsets_ms, quote_a.exchange, quote_a.timestamp_ms)
    ts_b = _normalize_timestamp_ms(clock_offsets_ms, quote_b.exchange, quote_b.timestamp_ms)
    return abs(ts_a - ts_b)


def _is_timestamp_within_age(timestamp_ms: int, max_age_ms: int, *, now_ms: int) -> bool:
    if max_age_ms < 0:
        raise ValueError("max_age_ms must be non-negative.")
    return (now_ms - timestamp_ms) <= max_age_ms


@dataclass(frozen=True, slots=True)
class MarketSnapshot:
    """Immutable point-in-time market view safe for concurrent MTM & strategy reads."""

    quotes: Mapping[str, Mapping[ExchangeId, Quote]]
    orderbooks: Mapping[str, Mapping[ExchangeId, OrderBookSnapshot]]
    clock_offsets_ms: Mapping[ExchangeId, int]

    def get_clock_offset(self, exchange: ExchangeId | str) -> int:
        """Return calibrated clock offset (ms) for `exchange`, defaulting to 0."""
        return _lookup_clock_offset_ms(self.clock_offsets_ms, exchange)

    def normalize_timestamp_ms(self, exchange: ExchangeId | str, timestamp_ms: int) -> int:
        """Normalize an exchange timestamp into local clock time using calibrated clock offset."""
        return _normalize_timestamp_ms(self.clock_offsets_ms, exchange, timestamp_ms)

    def normalize_quote_timestamp_ms(self, quote: Quote) -> int:
        """Normalize a Quote's exchange timestamp into local clock time."""
        return _normalize_timestamp_ms(self.clock_offsets_ms, quote.exchange, quote.timestamp_ms)

    def quote_skew_ms(self, quote_a: Quote, quote_b: Quote) -> int:
        """Compute cross-exchange quote timestamp skew (ms) after clock-offset normalization."""
        return _compute_quote_skew_ms(self.clock_offsets_ms, quote_a, quote_b)

    def get_quote(self, symbol: str, exchange: ExchangeId | str) -> Quote | None:
        """Retrieve the latest quote for a specific trading pair and exchange."""
        return self.quotes.get(symbol, {}).get(ExchangeId.parse(exchange))

    def get_orderbook(
        self,
        symbol: str,
        exchange: ExchangeId | str,
    ) -> OrderBookSnapshot | None:
        """Retrieve the latest L2 OrderBookSnapshot for a specific trading pair and exchange."""
        return self.orderbooks.get(symbol, {}).get(ExchangeId.parse(exchange))

    def get_pair_quotes(self, symbol: str) -> Mapping[ExchangeId, Quote]:
        """Retrieve all exchange quotes stored for a trading pair."""
        return self.quotes.get(symbol, MappingProxyType({}))

    @staticmethod
    def is_quote_fresh_raw(quote: Quote, max_age_ms: int, *, now_ms: int) -> bool:
        """Check `quote` freshness using its raw exchange timestamp without clock offsets."""
        return _is_timestamp_within_age(quote.timestamp_ms, max_age_ms, now_ms=now_ms)

    def is_quote_fresh(self, quote: Quote, max_age_ms: int, *, now_ms: int) -> bool:
        """Return True if `quote` is fresh relative to `now_ms` after clock normalization."""
        normalized_ts = self.normalize_quote_timestamp_ms(quote)
        return _is_timestamp_within_age(normalized_ts, max_age_ms, now_ms=now_ms)


class MarketState:
    """Maintains latest top-of-book quotes and L2 orderbooks indexed by symbol -> exchange."""

    def __init__(self, *, update_rate_window_ms: int = 5_000) -> None:
        if update_rate_window_ms <= 0:
            raise ValueError("update_rate_window_ms must be strictly positive.")
        self._quotes: dict[str, dict[ExchangeId, Quote]] = {}
        self._orderbooks: dict[str, dict[ExchangeId, OrderBookSnapshot]] = {}
        self._clock_offsets_ms: dict[ExchangeId, int] = {}
        self._update_rate_window_ms = update_rate_window_ms
        self._l2_update_timestamps_ms: dict[str, deque[int]] = {}

    @property
    def quotes(self) -> dict[str, dict[ExchangeId, Quote]]:
        """Return a shallow snapshot of symbol -> exchange -> Quote mappings."""
        return {
            symbol: dict(exchange_map)
            for symbol, exchange_map in self._quotes.items()
        }

    def snapshot(self) -> MarketSnapshot:
        """Capture an immutable MarketSnapshot of quotes, orderbooks, and clock offsets."""
        frozen_quotes = MappingProxyType(
            {symbol: MappingProxyType(dict(ex_map)) for symbol, ex_map in self._quotes.items()}
        )
        frozen_books = MappingProxyType(
            {symbol: MappingProxyType(dict(ex_map)) for symbol, ex_map in self._orderbooks.items()}
        )
        frozen_offsets = MappingProxyType(dict(self._clock_offsets_ms))
        return MarketSnapshot(
            quotes=frozen_quotes,
            orderbooks=frozen_books,
            clock_offsets_ms=frozen_offsets,
        )

    def set_clock_offset(self, exchange: ExchangeId | str, offset_ms: int) -> None:
        """Record calibrated exchange clock offset (server_time - local_time) in milliseconds."""
        self._clock_offsets_ms[ExchangeId.parse(exchange)] = to_strict_int(offset_ms, "offset_ms")

    def get_clock_offset(self, exchange: ExchangeId | str) -> int:
        """Return calibrated clock offset (ms) for `exchange`, defaulting to 0."""
        return _lookup_clock_offset_ms(self._clock_offsets_ms, exchange)

    def normalize_timestamp_ms(self, exchange: ExchangeId | str, timestamp_ms: int) -> int:
        """Normalize an exchange timestamp into local clock time using calibrated clock offset."""
        return _normalize_timestamp_ms(self._clock_offsets_ms, exchange, timestamp_ms)

    def normalize_quote_timestamp_ms(self, quote: Quote) -> int:
        """Normalize a Quote's exchange timestamp into local clock time."""
        return _normalize_timestamp_ms(self._clock_offsets_ms, quote.exchange, quote.timestamp_ms)

    def quote_skew_ms(self, quote_a: Quote, quote_b: Quote) -> int:
        """Compute cross-exchange quote timestamp skew (ms) after clock-offset normalization."""
        return _compute_quote_skew_ms(self._clock_offsets_ms, quote_a, quote_b)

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
        ts_ms = received_at_ms if received_at_ms is not None else orderbook.timestamp_ms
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
        now_ms: int,
    ) -> Decimal:
        """Return rolling L2 update rate (updates/sec) for `symbol` as an exact Decimal."""
        window = self._l2_update_timestamps_ms.get(symbol)
        if not window:
            return ZERO
        cutoff = now_ms - self._update_rate_window_ms
        while window and window[0] < cutoff:
            window.popleft()
        if not window:
            return ZERO
        return (Decimal(len(window)) * THOUSAND) / Decimal(self._update_rate_window_ms)

    def invalidate_exchange(self, exchange: ExchangeId | str) -> None:
        """Purge all cached quotes and orderbooks for `exchange` upon feed disconnection."""
        ex_id = ExchangeId.parse(exchange)
        for ex_map in self._quotes.values():
            ex_map.pop(ex_id, None)
        for book_map in self._orderbooks.values():
            book_map.pop(ex_id, None)

    def invalidate_symbol_exchange(self, symbol: str, exchange: ExchangeId | str) -> None:
        """Purge cached quote and orderbook for a single `(symbol, exchange)` pair."""
        ex_id = ExchangeId.parse(exchange)
        if symbol in self._quotes:
            self._quotes[symbol].pop(ex_id, None)
        if symbol in self._orderbooks:
            self._orderbooks[symbol].pop(ex_id, None)

    def clear(self) -> None:
        """Remove all stored quotes, orderbooks, clock offsets, and update-rate counters."""
        self._quotes.clear()
        self._orderbooks.clear()
        self._clock_offsets_ms.clear()
        self._l2_update_timestamps_ms.clear()

    def get_quote(self, symbol: str, exchange: ExchangeId | str) -> Quote | None:
        """Retrieve the latest quote for a specific trading pair and exchange."""
        return self._quotes.get(symbol, {}).get(ExchangeId.parse(exchange))

    def get_orderbook(
        self,
        symbol: str,
        exchange: ExchangeId | str,
    ) -> OrderBookSnapshot | None:
        """Retrieve the latest L2 OrderBookSnapshot for a specific trading pair and exchange."""
        return self._orderbooks.get(symbol, {}).get(ExchangeId.parse(exchange))

    def get_pair_quotes(self, symbol: str) -> dict[ExchangeId, Quote]:
        """Retrieve all exchange quotes currently stored for a trading pair."""
        return dict(self._quotes.get(symbol, {}))

    def consume_liquidity(
        self,
        exchange: ExchangeId | str,
        symbol: str,
        side: Side | str,
        volume: Decimal,
    ) -> None:
        """Subtract simulated filled `volume` from local L2 orderbook and BBO quote."""
        ex_id = ExchangeId.parse(exchange)
        parsed_side = Side.parse(side)
        if volume <= ZERO:
            return

        book = self._orderbooks.get(symbol, {}).get(ex_id)
        new_top_price: Decimal | None = None
        new_top_vol: Decimal | None = None

        if book is not None:
            raw_levels = book.asks if parsed_side is Side.BUY else book.bids
            remaining = volume
            updated_levels: list[OrderBookLevel] = []
            for px, vol in raw_levels:
                if remaining <= ZERO:
                    updated_levels.append((px, vol))
                    continue
                if vol <= remaining:
                    remaining -= vol
                    continue
                updated_levels.append((px, vol - remaining))
                remaining = ZERO

            levels_tuple = tuple(updated_levels)
            new_book = (
                replace(book, asks=levels_tuple)
                if parsed_side is Side.BUY
                else replace(book, bids=levels_tuple)
            )
            self._orderbooks.setdefault(symbol, {})[ex_id] = new_book
            if levels_tuple:
                new_top_price, new_top_vol = levels_tuple[0]
            else:
                new_top_price, new_top_vol = None, ZERO

        quote = self._quotes.get(symbol, {}).get(ex_id)
        if quote is not None:
            self._quotes.setdefault(symbol, {})[ex_id] = self._consume_quote_side_liquidity(
                quote,
                side=parsed_side,
                volume=volume,
                new_top_price=new_top_price,
                new_top_vol=new_top_vol,
            )

    @staticmethod
    def _consume_quote_side_liquidity(
        quote: Quote,
        *,
        side: Side,
        volume: Decimal,
        new_top_price: Decimal | None,
        new_top_vol: Decimal | None,
    ) -> Quote:
        if side is Side.BUY:
            if new_top_vol is None:
                return replace(quote, ask_volume=max(ZERO, quote.ask_volume - volume))
            updated_ask = (
                new_top_price
                if new_top_price is not None and new_top_price > quote.bid_price
                else quote.ask_price
            )
            return replace(quote, ask_price=updated_ask, ask_volume=new_top_vol)

        if new_top_vol is None:
            return replace(quote, bid_volume=max(ZERO, quote.bid_volume - volume))
        updated_bid = (
            new_top_price
            if new_top_price is not None and new_top_price < quote.ask_price
            else quote.bid_price
        )
        return replace(quote, bid_price=updated_bid, bid_volume=new_top_vol)

    @staticmethod
    def is_quote_fresh_raw(quote: Quote, max_age_ms: int, *, now_ms: int) -> bool:
        """Check `quote` freshness using its raw exchange timestamp without clock offsets."""
        return _is_timestamp_within_age(quote.timestamp_ms, max_age_ms, now_ms=now_ms)

    def is_quote_fresh(self, quote: Quote, max_age_ms: int, *, now_ms: int) -> bool:
        """Return True if `quote` is fresh relative to `now_ms` after clock normalization."""
        normalized_ts = self.normalize_quote_timestamp_ms(quote)
        return _is_timestamp_within_age(normalized_ts, max_age_ms, now_ms=now_ms)
