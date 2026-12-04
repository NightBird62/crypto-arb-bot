"""In-memory market state and quote freshness verification."""

from decimal import Decimal
import time

from arb_bot.core.models import OrderBookLevel, OrderBookSnapshot, Quote

ZERO = Decimal("0")


class MarketState:
    """Maintains latest top-of-book quotes and L2 orderbooks indexed by symbol -> exchange."""

    def __init__(self) -> None:
        self._quotes: dict[str, dict[str, Quote]] = {}
        self._orderbooks: dict[str, dict[str, OrderBookSnapshot]] = {}

    @property
    def quotes(self) -> dict[str, dict[str, Quote]]:
        """Return a shallow snapshot of symbol -> exchange -> Quote mappings."""
        return {
            symbol: dict(exchange_map)
            for symbol, exchange_map in self._quotes.items()
        }

    def update_quote(self, quote: Quote) -> None:
        """Store or overwrite the latest quote for its symbol and exchange."""
        self._quotes.setdefault(quote.symbol, {})[quote.exchange] = quote

    def update_orderbook(self, orderbook: OrderBookSnapshot) -> None:
        """Store or overwrite the latest L2 OrderBookSnapshot for its symbol and exchange."""
        self._orderbooks.setdefault(orderbook.symbol, {})[orderbook.exchange] = orderbook

    def clear(self) -> None:
        """Remove all stored quotes and orderbooks from the in-memory market state."""
        self._quotes.clear()
        self._orderbooks.clear()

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

    @staticmethod
    def is_quote_fresh(quote: Quote, max_age_ms: int) -> bool:
        """Verify that quote age does not exceed `max_age_ms` relative to system clock."""
        if max_age_ms < 0:
            raise ValueError("max_age_ms must be non-negative.")
        current_time_ms = int(time.time() * 1000)
        age_ms = current_time_ms - quote.timestamp_ms
        return age_ms <= max_age_ms
