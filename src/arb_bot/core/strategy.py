"""Cross-exchange CEX-CEX spread detection and arbitrage strategy."""

from collections.abc import Mapping, Sequence
from decimal import Decimal
import time
from typing import Any

from loguru import logger

from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookLevel, TradeSignal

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
        max_quote_skew_ms: int | None = None,
        min_depth_multiplier: Decimal | str = Decimal("1"),
        inventory_skew_max_bps: Decimal | str = Decimal("0"),
    ) -> None:
        if len(exchanges) < 2:
            raise ValueError("ArbitrageStrategy requires at least two exchanges.")
        if max_quote_age_ms < 0:
            raise ValueError("max_quote_age_ms must be non-negative.")
        if max_quote_skew_ms is not None and max_quote_skew_ms < 0:
            raise ValueError("max_quote_skew_ms must be non-negative.")

        self._min_spread_pct = _to_strict_decimal(min_spread_pct, "min_spread_pct")
        self._max_quote_age_ms = max_quote_age_ms
        self._max_quote_skew_ms = max_quote_skew_ms
        self._min_depth_multiplier = _to_strict_decimal(
            min_depth_multiplier,
            "min_depth_multiplier",
        )
        self._inventory_skew_max_bps = _to_strict_decimal(
            inventory_skew_max_bps,
            "inventory_skew_max_bps",
        )
        if self._inventory_skew_max_bps < ZERO:
            raise ValueError("inventory_skew_max_bps must be non-negative.")
        self._trade_size_usdt = _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
        self._default_taker_fee = _to_strict_decimal(default_taker_fee, "default_taker_fee")

        if self._trade_size_usdt <= ZERO:
            raise ValueError("trade_size_usdt must be positive.")
        if self._default_taker_fee < ZERO:
            raise ValueError("default_taker_fee must be non-negative.")
        if self._min_depth_multiplier < Decimal("1"):
            raise ValueError("min_depth_multiplier must be at least 1.")

        self._taker_fees: dict[str, Decimal] = {}
        if taker_fees is not None:
            for ex, fee in taker_fees.items():
                parsed_fee = _to_strict_decimal(fee, f"taker_fees[{ex}]")
                if parsed_fee < ZERO:
                    raise ValueError(f"Taker fee for {ex} must be non-negative.")
                self._taker_fees[ex.lower()] = parsed_fee

        self._exchanges: tuple[str, ...] = tuple(
            dict.fromkeys(ex.lower() for ex in exchanges)
        )
        if len(self._exchanges) < 2:
            raise ValueError("ArbitrageStrategy requires at least two distinct exchanges.")

    def get_taker_fee(self, exchange: str) -> Decimal:
        """Return configured taker fee fraction (e.g. 0.001 for 0.1%) for an exchange."""
        return self._taker_fees.get(exchange.lower(), self._default_taker_fee)

    def update_parameters(
        self,
        *,
        min_spread_pct: Decimal | str | None = None,
        max_quote_age_ms: int | None = None,
        trade_size_usdt: Decimal | str | None = None,
        default_taker_fee: Decimal | str | None = None,
        taker_fees: Mapping[str, Decimal | str] | None = None,
        max_quote_skew_ms: int | None = None,
        min_depth_multiplier: Decimal | str | None = None,
        inventory_skew_max_bps: Decimal | str | None = None,
    ) -> None:
        """Dynamically update strategy parameters during live configuration reload."""
        if max_quote_age_ms is not None:
            if max_quote_age_ms < 0:
                raise ValueError("max_quote_age_ms must be non-negative.")
            self._max_quote_age_ms = max_quote_age_ms
        if max_quote_skew_ms is not None:
            if max_quote_skew_ms < 0:
                raise ValueError("max_quote_skew_ms must be non-negative.")
            self._max_quote_skew_ms = max_quote_skew_ms
        if min_depth_multiplier is not None:
            parsed_mult = _to_strict_decimal(min_depth_multiplier, "min_depth_multiplier")
            if parsed_mult < Decimal("1"):
                raise ValueError("min_depth_multiplier must be at least 1.")
            self._min_depth_multiplier = parsed_mult
        if inventory_skew_max_bps is not None:
            parsed_skew = _to_strict_decimal(inventory_skew_max_bps, "inventory_skew_max_bps")
            if parsed_skew < ZERO:
                raise ValueError("inventory_skew_max_bps must be non-negative.")
            self._inventory_skew_max_bps = parsed_skew
        if min_spread_pct is not None:
            self._min_spread_pct = _to_strict_decimal(min_spread_pct, "min_spread_pct")
        if trade_size_usdt is not None:
            parsed_size = _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
            if parsed_size <= ZERO:
                raise ValueError("trade_size_usdt must be positive.")
            self._trade_size_usdt = parsed_size
        if default_taker_fee is not None:
            parsed_fee = _to_strict_decimal(default_taker_fee, "default_taker_fee")
            if parsed_fee < ZERO:
                raise ValueError("default_taker_fee must be non-negative.")
            self._default_taker_fee = parsed_fee
        if taker_fees is not None:
            updated_fees: dict[str, Decimal] = {}
            for ex, fee in taker_fees.items():
                parsed_ex_fee = _to_strict_decimal(fee, f"taker_fees[{ex}]")
                if parsed_ex_fee < ZERO:
                    raise ValueError(f"Taker fee for {ex} must be non-negative.")
                updated_fees[ex.lower()] = parsed_ex_fee
            self._taker_fees = updated_fees

    @staticmethod
    def _walk_l2_levels(
        levels: Sequence[OrderBookLevel],
        target_volume: Decimal,
        *,
        descending: bool,
    ) -> tuple[Decimal, Decimal] | None:
        """Walk L2 `(price, volume)` levels up to `target_volume`; return `(vwap, worst_price)` or None."""
        if target_volume <= ZERO:
            return None
        ordered = sorted(
            (lvl for lvl in levels if lvl[0] > ZERO and lvl[1] > ZERO),
            key=lambda lvl: lvl[0],
            reverse=descending,
        )
        remaining = target_volume
        notional_sum = ZERO
        filled = ZERO
        worst_price = ZERO
        for price, volume in ordered:
            if remaining <= ZERO:
                break
            slice_vol = min(remaining, volume)
            notional_sum += slice_vol * price
            filled += slice_vol
            worst_price = price
            remaining -= slice_vol
        if remaining > ZERO or filled <= ZERO:
            return None
        return notional_sum / filled, worst_price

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

    def get_effective_min_spread_pct(
        self,
        pair: str,
        buy_exchange: str,
        sell_exchange: str,
        exchange_balances: Mapping[str, Mapping[str, Decimal]] | None = None,
    ) -> Decimal:
        """Compute inventory-skewed minimum net spread (%) for `buy_exchange -> sell_exchange`.

        Buying where base inventory is already heavy raises the required spread;
        buying where base inventory is light (naturally rebalancing) lowers it.
        """
        if (
            self._inventory_skew_max_bps <= ZERO
            or exchange_balances is None
            or "/" not in pair
        ):
            return self._min_spread_pct
        base_asset = pair.split("/", 1)[0].strip().upper()
        buy_bal = exchange_balances.get(buy_exchange.lower(), {}).get(base_asset, ZERO)
        sell_bal = exchange_balances.get(sell_exchange.lower(), {}).get(base_asset, ZERO)
        total = buy_bal + sell_bal
        if total <= ZERO:
            return self._min_spread_pct
        imbalance = (buy_bal - sell_bal) / total  # in [-1, +1]
        skew_pct = imbalance * (self._inventory_skew_max_bps / HUNDRED)
        adjusted = self._min_spread_pct + skew_pct
        floor_pct = Decimal("0.05")
        if self._min_spread_pct >= floor_pct:
            return max(floor_pct, adjusted)
        return adjusted

    def evaluate(
        self,
        market_state: MarketState,
        pair: str,
        *,
        exchange_balances: Mapping[str, Mapping[str, Decimal]] | None = None,
    ) -> TradeSignal | None:
        """Evaluate all directional exchange pairs for `pair` and emit best TradeSignal."""
        raw_quotes = market_state.get_pair_quotes(pair)
        if len(raw_quotes) < 2:
            return None
        pair_quotes = {ex.lower(): quote for ex, quote in raw_quotes.items()}

        best_signal: TradeSignal | None = None

        for buy_exchange in self._exchanges:
            buy_quote = pair_quotes.get(buy_exchange)
            if buy_quote is None:
                continue
            if not market_state.is_quote_fresh(buy_quote, self._max_quote_age_ms):
                age_ms = int(time.time() * 1000) - market_state.normalize_quote_timestamp_ms(buy_quote)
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
                    age_ms = int(time.time() * 1000) - market_state.normalize_quote_timestamp_ms(sell_quote)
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

                if self._max_quote_skew_ms is not None:
                    skew_ms = market_state.quote_skew_ms(buy_quote, sell_quote)
                    if skew_ms > self._max_quote_skew_ms:
                        logger.debug(
                            "Skipping route {}->{} on {} due to quote timestamp skew ({}ms > {}ms)",
                            buy_exchange,
                            sell_exchange,
                            pair,
                            skew_ms,
                            self._max_quote_skew_ms,
                        )
                        continue

                fee_buy = self.get_taker_fee(buy_exchange)
                fee_sell = self.get_taker_fee(sell_exchange)

                now_eval_ms = int(time.time() * 1000)
                target_vol = self._trade_size_usdt / buy_quote.ask_price
                required_depth_vol = target_vol * self._min_depth_multiplier

                eff_ask_vwap = buy_quote.ask_price
                worst_ask_px = buy_quote.ask_price
                buy_book = market_state.get_orderbook(pair, buy_exchange)
                if (
                    buy_book is not None
                    and (
                        now_eval_ms
                        - market_state.normalize_timestamp_ms(buy_exchange, buy_book.timestamp_ms)
                    )
                    <= self._max_quote_age_ms
                ):
                    walked_buy = self._walk_l2_levels(
                        buy_book.asks,
                        target_vol,
                        descending=False,
                    )
                    if walked_buy is None:
                        logger.debug(
                            "Skipping route {}->{} on {} due to insufficient L2 ask depth for vol={}",
                            buy_exchange,
                            sell_exchange,
                            pair,
                            target_vol,
                        )
                        continue
                    eff_ask_vwap, worst_ask_px = walked_buy
                    if self._min_depth_multiplier > Decimal("1"):
                        cushion_buy = self._walk_l2_levels(
                            buy_book.asks,
                            required_depth_vol,
                            descending=False,
                        )
                        if cushion_buy is None:
                            logger.debug(
                                "Skipping route {}->{} on {} due to thin L2 ask cushion (need {}x vol={})",
                                buy_exchange,
                                sell_exchange,
                                pair,
                                self._min_depth_multiplier,
                                required_depth_vol,
                            )
                            continue
                        _, worst_ask_px = cushion_buy
                    target_vol = self._trade_size_usdt / eff_ask_vwap
                    required_depth_vol = target_vol * self._min_depth_multiplier

                eff_bid_vwap = sell_quote.bid_price
                worst_bid_px = sell_quote.bid_price
                sell_book = market_state.get_orderbook(pair, sell_exchange)
                if (
                    sell_book is not None
                    and (
                        now_eval_ms
                        - market_state.normalize_timestamp_ms(sell_exchange, sell_book.timestamp_ms)
                    )
                    <= self._max_quote_age_ms
                ):
                    walked_sell = self._walk_l2_levels(
                        sell_book.bids,
                        target_vol,
                        descending=True,
                    )
                    if walked_sell is None:
                        logger.debug(
                            "Skipping route {}->{} on {} due to insufficient L2 bid depth for vol={}",
                            buy_exchange,
                            sell_exchange,
                            pair,
                            target_vol,
                        )
                        continue
                    eff_bid_vwap, worst_bid_px = walked_sell
                    if self._min_depth_multiplier > Decimal("1"):
                        cushion_sell = self._walk_l2_levels(
                            sell_book.bids,
                            required_depth_vol,
                            descending=True,
                        )
                        if cushion_sell is None:
                            logger.debug(
                                "Skipping route {}->{} on {} due to thin L2 bid cushion (need {}x vol={})",
                                buy_exchange,
                                sell_exchange,
                                pair,
                                self._min_depth_multiplier,
                                required_depth_vol,
                            )
                            continue
                        _, worst_bid_px = cushion_sell

                net_spread = self.calculate_net_spread(
                    ask_a=eff_ask_vwap,
                    bid_b=eff_bid_vwap,
                    taker_fee_a=fee_buy,
                    taker_fee_b=fee_sell,
                )
                spread_net_pct = net_spread * HUNDRED
                route_min_spread_pct = self.get_effective_min_spread_pct(
                    pair,
                    buy_exchange,
                    sell_exchange,
                    exchange_balances,
                )

                if spread_net_pct < route_min_spread_pct:
                    continue

                if worst_ask_px != eff_ask_vwap or worst_bid_px != eff_bid_vwap:
                    marginal_net_pct = (
                        self.calculate_net_spread(
                            ask_a=worst_ask_px,
                            bid_b=worst_bid_px,
                            taker_fee_a=fee_buy,
                            taker_fee_b=fee_sell,
                        )
                        * HUNDRED
                    )
                    if marginal_net_pct < route_min_spread_pct:
                        continue

                estimated_profit_usdt = self._trade_size_usdt * net_spread
                candidate = TradeSignal(
                    pair=pair,
                    buy_exchange=buy_exchange,
                    sell_exchange=sell_exchange,
                    buy_price=worst_ask_px,
                    sell_price=worst_bid_px,
                    spread_net_pct=spread_net_pct,
                    estimated_profit_usdt=estimated_profit_usdt,
                    timestamp_ms=now_eval_ms,
                )

                if (
                    best_signal is None
                    or candidate.estimated_profit_usdt > best_signal.estimated_profit_usdt
                ):
                    best_signal = candidate

        return best_signal
