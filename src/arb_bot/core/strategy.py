"""Cross-exchange CEX-CEX spread detection and arbitrage strategy."""

from collections.abc import Mapping, Sequence
from decimal import Decimal
import time
from typing import Any

from loguru import logger

from arb_bot.core.market_state import MarketState
from arb_bot.core.models import TradeSignal

HUNDRED = Decimal("100")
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


class ArbitrageStrategy:
    """Evaluates directional arbitrage spreads across configured exchanges."""

    def __init__(
        self,
        min_spread_pct: Decimal | str = Decimal("0.05"),
        max_quote_age_ms: int = 2000,
        trade_size_usdt: Decimal | str = Decimal("50.0"),
        default_taker_fee: Decimal | str = Decimal("0.001"),
        taker_fees: Mapping[str, Decimal | str] | None = None,
        exchanges: Sequence[str] = ("binance", "bybit"),
    ) -> None:
        if len(exchanges) < 2:
            raise ValueError("ArbitrageStrategy requires at least two exchanges.")
        if max_quote_age_ms < 0:
            raise ValueError("max_quote_age_ms must be non-negative.")

        self._min_spread_pct = _to_strict_decimal(min_spread_pct, "min_spread_pct")
        self._max_quote_age_ms = max_quote_age_ms
        self._trade_size_usdt = _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
        self._default_taker_fee = _to_strict_decimal(default_taker_fee, "default_taker_fee")

        if self._trade_size_usdt <= ZERO:
            raise ValueError("trade_size_usdt must be positive.")
        if self._default_taker_fee < ZERO:
            raise ValueError("default_taker_fee must be non-negative.")

        self._taker_fees: dict[str, Decimal] = {}
        if taker_fees is not None:
            for ex, fee in taker_fees.items():
                parsed_fee = _to_strict_decimal(fee, f"taker_fees[{ex}]")
                if parsed_fee < ZERO:
                    raise ValueError(f"Taker fee for {ex} must be non-negative.")
                self._taker_fees[ex.lower()] = parsed_fee

        self._exchanges: tuple[str, ...] = tuple(exchanges)

    def get_taker_fee(self, exchange: str) -> Decimal:
        """Return configured taker fee fraction (e.g. 0.001 for 0.1%) for an exchange."""
        return self._taker_fees.get(exchange.lower(), self._default_taker_fee)

    @staticmethod
    def calculate_gross_spread(ask_a: Decimal, bid_b: Decimal) -> Decimal:
        """Compute gross spread fraction: (bid_B - ask_A) / ask_A."""
        if ask_a <= ZERO:
            raise ValueError("ask_a must be strictly positive.")
        return (bid_b - ask_a) / ask_a

    @classmethod
    def calculate_net_spread(
        cls,
        ask_a: Decimal,
        bid_b: Decimal,
        taker_fee_a: Decimal,
        taker_fee_b: Decimal,
    ) -> Decimal:
        """Compute net spread fraction: gross_spread - (taker_fee_A + taker_fee_B)."""
        gross_spread = cls.calculate_gross_spread(ask_a=ask_a, bid_b=bid_b)
        return gross_spread - (taker_fee_a + taker_fee_b)

    def evaluate(self, market_state: MarketState, pair: str) -> TradeSignal | None:
        """Evaluate all directional exchange pairs for `pair` and emit best TradeSignal."""
        pair_quotes = market_state.get_pair_quotes(pair)
        if len(pair_quotes) < 2:
            return None

        best_signal: TradeSignal | None = None

        for buy_exchange in self._exchanges:
            buy_quote = pair_quotes.get(buy_exchange)
            if buy_quote is None:
                continue
            if not market_state.is_quote_fresh(buy_quote, self._max_quote_age_ms):
                age_ms = int(time.time() * 1000) - buy_quote.timestamp_ms
                logger.debug(
                    "Skipping stale buy quote | pair={} | exchange={} | ts={} | age_ms={} | max_age_ms={}",
                    pair,
                    buy_exchange,
                    buy_quote.timestamp_ms,
                    age_ms,
                    self._max_quote_age_ms,
                )
                continue
            if buy_quote.ask_price <= ZERO or buy_quote.ask_volume <= ZERO:
                continue

            for sell_exchange in self._exchanges:
                if sell_exchange == buy_exchange:
                    continue

                sell_quote = pair_quotes.get(sell_exchange)
                if sell_quote is None:
                    continue
                if not market_state.is_quote_fresh(sell_quote, self._max_quote_age_ms):
                    age_ms = int(time.time() * 1000) - sell_quote.timestamp_ms
                    logger.debug(
                        "Skipping stale sell quote | pair={} | exchange={} | ts={} | age_ms={} | max_age_ms={}",
                        pair,
                        sell_exchange,
                        sell_quote.timestamp_ms,
                        age_ms,
                        self._max_quote_age_ms,
                    )
                    continue
                if sell_quote.bid_price <= ZERO or sell_quote.bid_volume <= ZERO:
                    continue

                fee_buy = self.get_taker_fee(buy_exchange)
                fee_sell = self.get_taker_fee(sell_exchange)

                net_spread = self.calculate_net_spread(
                    ask_a=buy_quote.ask_price,
                    bid_b=sell_quote.bid_price,
                    taker_fee_a=fee_buy,
                    taker_fee_b=fee_sell,
                )
                spread_net_pct = net_spread * HUNDRED

                if spread_net_pct < self._min_spread_pct:
                    continue

                estimated_profit_usdt = self._trade_size_usdt * net_spread
                candidate = TradeSignal(
                    pair=pair,
                    buy_exchange=buy_exchange,
                    sell_exchange=sell_exchange,
                    buy_price=buy_quote.ask_price,
                    sell_price=sell_quote.bid_price,
                    spread_net_pct=spread_net_pct,
                    estimated_profit_usdt=estimated_profit_usdt,
                    timestamp_ms=int(time.time() * 1000),
                )

                if (
                    best_signal is None
                    or candidate.spread_net_pct > best_signal.spread_net_pct
                ):
                    best_signal = candidate

        return best_signal
