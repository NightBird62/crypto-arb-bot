"""In-memory market state and quote freshness verification."""

import time

from arb_bot.core.models import Quote


class MarketState:
    """Maintains latest top-of-book quotes indexed as symbol -> exchange -> Quote."""

    def __init__(self) -> None:
        self._quotes: dict[str, dict[str, Quote]] = {}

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

    def get_quote(self, symbol: str, exchange: str) -> Quote | None:
        """Retrieve the latest quote for a specific trading pair and exchange."""
        return self._quotes.get(symbol, {}).get(exchange)

    def get_pair_quotes(self, symbol: str) -> dict[str, Quote]:
        """Retrieve all exchange quotes currently stored for a trading pair."""
        return dict(self._quotes.get(symbol, {}))

    @staticmethod
    def is_quote_fresh(quote: Quote, max_age_ms: int) -> bool:
        """Verify that quote age does not exceed `max_age_ms` relative to system clock."""
        if max_age_ms < 0:
            raise ValueError("max_age_ms must be non-negative.")
        current_time_ms = int(time.time() * 1000)
        age_ms = current_time_ms - quote.timestamp_ms
        return age_ms <= max_age_ms
