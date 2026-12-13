"""Pure cross-exchange CEX-CEX spread detection and arbitrage strategy (no I/O, no logging)."""

from collections.abc import Mapping, Sequence
from decimal import Decimal

from arb_bot.core.errors import TransferBlockCode
from arb_bot.core.exchange_rules import ExchangeRulesRegistry
from arb_bot.core.market_state import MarketSnapshot, MarketState
from arb_bot.core.models import OrderBookLevel, Quote, TradeSignal
from arb_bot.core.portfolio import PortfolioBalancesSnapshot
from arb_bot.core.types import (
    HUNDRED,
    ONE,
    TEN_THOUSAND,
    ZERO,
    ExchangeId,
    Side,
    parse_taker_fees_map,
    split_pair,
    to_strict_decimal,
)


class ArbitrageStrategy:
    """Evaluates directional arbitrage spreads across configured exchanges."""

    def __init__(
        self,
        min_spread_pct: Decimal | str = Decimal("0.05"),
        max_quote_age_ms: int = 2000,
        trade_size_usdt: Decimal | str = Decimal("50.0"),
        default_taker_fee: Decimal | str = Decimal("0.001"),
        taker_fees: (
            Mapping[ExchangeId, Decimal | str]
            | Mapping[ExchangeId, Decimal]
            | Mapping[str, Decimal | str]
            | Mapping[str, Decimal]
            | None
        ) = None,
        exchanges: Sequence[ExchangeId | str] = (ExchangeId.BINANCE, ExchangeId.BYBIT),
        max_quote_skew_ms: int | None = None,
        min_depth_multiplier: Decimal | str = Decimal("1"),
        inventory_skew_max_bps: Decimal | str = Decimal("0"),
        min_profit_threshold_usdt: Decimal | str = Decimal("0"),
        slippage_buffer_bps: Decimal | str = Decimal("0"),
        *,
        rules_registry: ExchangeRulesRegistry | None = None,
        require_bbo_full_depth: bool = False,
        require_open_transfers: bool = False,
        require_known_wallets: bool = False,
    ) -> None:
        if len(exchanges) < 2:
            raise ValueError("ArbitrageStrategy requires at least two exchanges.")
        if max_quote_age_ms < 0:
            raise ValueError("max_quote_age_ms must be non-negative.")
        if max_quote_skew_ms is not None and max_quote_skew_ms < 0:
            raise ValueError("max_quote_skew_ms must be non-negative.")

        self._min_spread_pct = to_strict_decimal(min_spread_pct, "min_spread_pct")
        self._max_quote_age_ms = max_quote_age_ms
        self._max_quote_skew_ms = max_quote_skew_ms
        self._min_depth_multiplier = to_strict_decimal(
            min_depth_multiplier,
            "min_depth_multiplier",
        )
        if self._min_depth_multiplier < ONE:
            raise ValueError("min_depth_multiplier must be at least 1.")

        self._inventory_skew_max_bps = to_strict_decimal(
            inventory_skew_max_bps,
            "inventory_skew_max_bps",
        )
        if self._inventory_skew_max_bps < ZERO:
            raise ValueError("inventory_skew_max_bps must be non-negative.")

        self._min_profit_threshold_usdt = to_strict_decimal(
            min_profit_threshold_usdt,
            "min_profit_threshold_usdt",
        )
        if self._min_profit_threshold_usdt < ZERO:
            raise ValueError("min_profit_threshold_usdt must be non-negative.")

        self._slippage_buffer_bps = to_strict_decimal(
            slippage_buffer_bps,
            "slippage_buffer_bps",
        )
        if self._slippage_buffer_bps < ZERO:
            raise ValueError("slippage_buffer_bps must be non-negative.")

        self._trade_size_usdt = to_strict_decimal(trade_size_usdt, "trade_size_usdt")
        if self._trade_size_usdt <= ZERO:
            raise ValueError("trade_size_usdt must be positive.")

        self._default_taker_fee = to_strict_decimal(default_taker_fee, "default_taker_fee")
        if self._default_taker_fee < ZERO:
            raise ValueError("default_taker_fee must be non-negative.")

        self._taker_fees: dict[ExchangeId, Decimal] = parse_taker_fees_map(taker_fees)
        self._rules_registry = rules_registry
        self._require_bbo_full_depth = bool(require_bbo_full_depth)
        self._require_open_transfers = bool(require_open_transfers)
        self._require_known_wallets = bool(require_known_wallets)

        self._exchanges: tuple[ExchangeId, ...] = tuple(
            dict.fromkeys(ExchangeId.parse(ex) for ex in exchanges)
        )
        if len(self._exchanges) < 2:
            raise ValueError("ArbitrageStrategy requires at least two distinct exchanges.")
        self._rejection_counts: dict[str, int] = {}

    def _record_rejection(self, reason: str) -> None:
        self._rejection_counts[reason] = self._rejection_counts.get(reason, 0) + 1

    def get_rejection_counts(self, *, reset: bool = False) -> dict[str, int]:
        """Return accumulated pre-trade rejection counts, optionally clearing them."""
        counts = dict(self._rejection_counts)
        if reset:
            self._rejection_counts.clear()
        return counts

    @property
    def inventory_skew_max_bps(self) -> Decimal:
        """Configured inventory skew adjustment ceiling in basis points."""
        return self._inventory_skew_max_bps

    def get_taker_fee(self, exchange: ExchangeId | str) -> Decimal:
        """Return configured taker fee fraction (e.g. 0.001 for 0.1%) for an exchange."""
        return self._taker_fees.get(ExchangeId.parse(exchange), self._default_taker_fee)

    def update_parameters(
        self,
        *,
        min_spread_pct: Decimal | str | None = None,
        max_quote_age_ms: int | None = None,
        trade_size_usdt: Decimal | str | None = None,
        default_taker_fee: Decimal | str | None = None,
        taker_fees: (
            Mapping[ExchangeId, Decimal | str]
            | Mapping[ExchangeId, Decimal]
            | Mapping[str, Decimal | str]
            | Mapping[str, Decimal]
            | None
        ) = None,
        max_quote_skew_ms: int | None = None,
        min_depth_multiplier: Decimal | str | None = None,
        inventory_skew_max_bps: Decimal | str | None = None,
        min_profit_threshold_usdt: Decimal | str | None = None,
        slippage_buffer_bps: Decimal | str | None = None,
        rules_registry: ExchangeRulesRegistry | None = None,
        require_open_transfers: bool | None = None,
        require_known_wallets: bool | None = None,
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
            parsed_mult = to_strict_decimal(min_depth_multiplier, "min_depth_multiplier")
            if parsed_mult < ONE:
                raise ValueError("min_depth_multiplier must be at least 1.")
            self._min_depth_multiplier = parsed_mult
        if inventory_skew_max_bps is not None:
            parsed_skew = to_strict_decimal(inventory_skew_max_bps, "inventory_skew_max_bps")
            if parsed_skew < ZERO:
                raise ValueError("inventory_skew_max_bps must be non-negative.")
            self._inventory_skew_max_bps = parsed_skew
        if min_profit_threshold_usdt is not None:
            parsed_profit = to_strict_decimal(
                min_profit_threshold_usdt,
                "min_profit_threshold_usdt",
            )
            if parsed_profit < ZERO:
                raise ValueError("min_profit_threshold_usdt must be non-negative.")
            self._min_profit_threshold_usdt = parsed_profit
        if slippage_buffer_bps is not None:
            parsed_slippage = to_strict_decimal(
                slippage_buffer_bps,
                "slippage_buffer_bps",
            )
            if parsed_slippage < ZERO:
                raise ValueError("slippage_buffer_bps must be non-negative.")
            self._slippage_buffer_bps = parsed_slippage
        if min_spread_pct is not None:
            self._min_spread_pct = to_strict_decimal(min_spread_pct, "min_spread_pct")
        if trade_size_usdt is not None:
            parsed_size = to_strict_decimal(trade_size_usdt, "trade_size_usdt")
            if parsed_size <= ZERO:
                raise ValueError("trade_size_usdt must be positive.")
            self._trade_size_usdt = parsed_size
        if default_taker_fee is not None:
            parsed_fee = to_strict_decimal(default_taker_fee, "default_taker_fee")
            if parsed_fee < ZERO:
                raise ValueError("default_taker_fee must be non-negative.")
            self._default_taker_fee = parsed_fee
        if taker_fees is not None:
            self._taker_fees = parse_taker_fees_map(taker_fees)
        if rules_registry is not None:
            self._rules_registry = rules_registry
        if require_open_transfers is not None:
            self._require_open_transfers = bool(require_open_transfers)
        if require_known_wallets is not None:
            self._require_known_wallets = bool(require_known_wallets)

    @staticmethod
    def _walk_l2_levels(
        levels: Sequence[OrderBookLevel],
        target_volume: Decimal,
    ) -> tuple[Decimal, Decimal] | None:
        """Walk pre-sorted L2 `(price, volume)` levels up to `target_volume`; return `(vwap, worst_price)`."""
        if target_volume <= ZERO:
            return None
        remaining = target_volume
        notional_sum = ZERO
        filled = ZERO
        worst_price = ZERO
        for price, volume in levels:
            if remaining <= ZERO:
                break
            if price <= ZERO or volume <= ZERO:
                continue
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

    @staticmethod
    def calculate_expected_net_pnl(
        *,
        buy_price: Decimal,
        sell_price: Decimal,
        volume: Decimal,
        buy_fee_rate: Decimal,
        sell_fee_rate: Decimal,
        slippage_buffer_bps: Decimal = ZERO,
    ) -> tuple[Decimal, Decimal, Decimal]:
        """Compute exact `(gross_pnl_usdt, total_fees_usdt, expected_net_pnl_usdt)`."""
        if buy_price <= ZERO or sell_price <= ZERO:
            raise ValueError("buy_price and sell_price must be strictly positive.")
        if volume <= ZERO:
            raise ValueError("volume must be strictly positive.")
        if buy_fee_rate < ZERO or sell_fee_rate < ZERO:
            raise ValueError("Fee rates must be non-negative.")
        if slippage_buffer_bps < ZERO:
            raise ValueError("slippage_buffer_bps must be non-negative.")

        gross_pnl = (sell_price - buy_price) * volume
        buy_notional = buy_price * volume
        sell_notional = sell_price * volume
        total_fees = (buy_notional * buy_fee_rate) + (sell_notional * sell_fee_rate)
        slippage_cost = (
            buy_notional * (slippage_buffer_bps / TEN_THOUSAND)
            if slippage_buffer_bps > ZERO
            else ZERO
        )
        expected_net_pnl = gross_pnl - total_fees - slippage_cost
        return gross_pnl, total_fees, expected_net_pnl

    @staticmethod
    def _lookup_asset_balance(
        exchange_balances: (
            PortfolioBalancesSnapshot
            | Mapping[ExchangeId, Mapping[str, Decimal]]
            | Mapping[str, Mapping[str, Decimal]]
        ),
        exchange: ExchangeId,
        asset: str,
    ) -> Decimal:
        if isinstance(exchange_balances, PortfolioBalancesSnapshot):
            return exchange_balances.get_balance(exchange, asset)
        ex_map = exchange_balances.get(exchange)
        if ex_map is None:
            return ZERO
        return ex_map.get(asset, ZERO)

    def get_effective_min_spread_pct(
        self,
        pair: str,
        buy_exchange: ExchangeId | str,
        sell_exchange: ExchangeId | str,
        exchange_balances: (
            PortfolioBalancesSnapshot
            | Mapping[ExchangeId, Mapping[str, Decimal]]
            | Mapping[str, Mapping[str, Decimal]]
            | None
        ) = None,
    ) -> Decimal:
        """Compute inventory-skewed minimum net spread (%) for `buy_exchange -> sell_exchange`."""
        if (
            self._inventory_skew_max_bps <= ZERO
            or exchange_balances is None
            or "/" not in pair
        ):
            return self._min_spread_pct
        base_asset, _ = split_pair(pair)
        buy_ex = ExchangeId.parse(buy_exchange)
        sell_ex = ExchangeId.parse(sell_exchange)
        buy_bal = self._lookup_asset_balance(exchange_balances, buy_ex, base_asset)
        sell_bal = self._lookup_asset_balance(exchange_balances, sell_ex, base_asset)
        total = buy_bal + sell_bal
        if total <= ZERO:
            return self._min_spread_pct
        imbalance = (buy_bal - sell_bal) / total
        skew_pct = imbalance * (self._inventory_skew_max_bps / HUNDRED)
        adjusted = self._min_spread_pct + skew_pct
        floor_pct = Decimal("0.05")
        if self._min_spread_pct >= floor_pct:
            return max(floor_pct, adjusted)
        return adjusted

    def has_potential_spread(
        self,
        market_state: MarketState | MarketSnapshot,
        pair: str,
        *,
        now_ms: int,
    ) -> bool:
        """Zero-allocation pre-check: True if any fresh directional pair has `sell_bid > buy_ask`."""
        pair_quotes = market_state.get_pair_quotes(pair)
        if len(pair_quotes) < 2:
            self._record_rejection("missing_pair_quotes")
            return False
        saw_fresh_pair = False
        saw_stale = False
        for buy_ex in self._exchanges:
            buy_q = pair_quotes.get(buy_ex)
            if buy_q is None or buy_q.ask_volume <= ZERO:
                continue
            if not market_state.is_quote_fresh(buy_q, self._max_quote_age_ms, now_ms=now_ms):
                saw_stale = True
                continue
            for sell_ex in self._exchanges:
                if sell_ex == buy_ex:
                    continue
                sell_q = pair_quotes.get(sell_ex)
                if sell_q is None or sell_q.bid_volume <= ZERO:
                    continue
                if not market_state.is_quote_fresh(sell_q, self._max_quote_age_ms, now_ms=now_ms):
                    saw_stale = True
                    continue
                saw_fresh_pair = True
                if sell_q.bid_price > buy_q.ask_price:
                    return True
        if saw_stale and not saw_fresh_pair:
            self._record_rejection("stale_quote")
        else:
            self._record_rejection("no_positive_spread")
        return False

    def _resolve_leg_book_prices(
        self,
        market_state: MarketState | MarketSnapshot,
        pair: str,
        exchange: ExchangeId,
        *,
        side: Side,
        top_price: Decimal,
        top_volume: Decimal,
        target_vol: Decimal,
        required_depth_vol: Decimal,
        now_ms: int,
    ) -> tuple[Decimal, Decimal, int | None] | None:
        book = market_state.get_orderbook(pair, exchange)
        if book is None:
            if self._require_bbo_full_depth and top_volume < required_depth_vol:
                return None
            return top_price, top_price, None

        norm_book_ts = market_state.normalize_timestamp_ms(exchange, book.timestamp_ms)
        book_age_ms = now_ms - norm_book_ts
        if book_age_ms > self._max_quote_age_ms:
            if self._min_depth_multiplier > ONE or (
                self._require_bbo_full_depth and top_volume < required_depth_vol
            ):
                return None
            return top_price, top_price, None

        levels = book.asks if side is Side.BUY else book.bids
        walked = self._walk_l2_levels(levels, target_vol)
        if walked is None:
            return None
        eff_vwap, worst_px = walked

        if side is Side.BUY and eff_vwap > top_price:
            refined_vol = self._trade_size_usdt / eff_vwap
            refined = self._walk_l2_levels(levels, refined_vol)
            if refined is None:
                return None
            eff_vwap, worst_px = refined

        if self._min_depth_multiplier > ONE:
            cushion_vol = (
                (self._trade_size_usdt / eff_vwap) * self._min_depth_multiplier
                if side is Side.BUY
                else required_depth_vol
            )
            cushion = self._walk_l2_levels(levels, cushion_vol)
            if cushion is None:
                return None
            _, worst_px = cushion
        return eff_vwap, worst_px, norm_book_ts

    def _evaluate_route(
        self,
        market_state: MarketState | MarketSnapshot,
        pair: str,
        *,
        buy_exchange: ExchangeId,
        buy_quote: Quote,
        sell_exchange: ExchangeId,
        sell_quote: Quote,
        now_ms: int,
        exchange_balances: (
            PortfolioBalancesSnapshot
            | Mapping[ExchangeId, Mapping[str, Decimal]]
            | Mapping[str, Mapping[str, Decimal]]
            | None
        ),
    ) -> TradeSignal | None:
        if (
            sell_quote.bid_price <= ZERO
            or sell_quote.bid_volume <= ZERO
            or sell_quote.bid_price <= buy_quote.ask_price
        ):
            return None
        if not market_state.is_quote_fresh(sell_quote, self._max_quote_age_ms, now_ms=now_ms):
            self._record_rejection("stale_quote")
            return None
        if (
            self._max_quote_skew_ms is not None
            and market_state.quote_skew_ms(buy_quote, sell_quote) > self._max_quote_skew_ms
        ):
            self._record_rejection("quote_skew")
            return None

        initial_vol = self._trade_size_usdt / buy_quote.ask_price
        buy_resolved = self._resolve_leg_book_prices(
            market_state,
            pair,
            buy_exchange,
            side=Side.BUY,
            top_price=buy_quote.ask_price,
            top_volume=buy_quote.ask_volume,
            target_vol=initial_vol,
            required_depth_vol=initial_vol * self._min_depth_multiplier,
            now_ms=now_ms,
        )
        if buy_resolved is None:
            self._record_rejection("insufficient_depth")
            return None
        eff_ask_vwap, worst_ask_px, buy_book_ts = buy_resolved

        target_vol = self._trade_size_usdt / eff_ask_vwap
        sell_resolved = self._resolve_leg_book_prices(
            market_state,
            pair,
            sell_exchange,
            side=Side.SELL,
            top_price=sell_quote.bid_price,
            top_volume=sell_quote.bid_volume,
            target_vol=target_vol,
            required_depth_vol=target_vol * self._min_depth_multiplier,
            now_ms=now_ms,
        )
        if sell_resolved is None:
            self._record_rejection("insufficient_depth")
            return None
        eff_bid_vwap, worst_bid_px, sell_book_ts = sell_resolved

        if (
            self._max_quote_skew_ms is not None
            and buy_book_ts is not None
            and sell_book_ts is not None
            and abs(buy_book_ts - sell_book_ts) > self._max_quote_skew_ms
        ):
            self._record_rejection("quote_skew")
            return None

        if eff_bid_vwap <= eff_ask_vwap or worst_bid_px <= worst_ask_px:
            self._record_rejection("crossed_vwap")
            return None

        if self._rules_registry is not None and self._require_open_transfers:
            xfer_check = self._rules_registry.is_pair_transferable(
                pair=pair,
                buy_exchange=buy_exchange,
                sell_exchange=sell_exchange,
                require_known_wallets=self._require_known_wallets,
            )
            if not xfer_check.allowed:
                if xfer_check.block_code is TransferBlockCode.WALLET_NOT_SYNCED:
                    self._record_rejection("WALLET_NOT_SYNCED")
                else:
                    self._record_rejection("WALLET_SUSPENDED")
                return None

        if self._rules_registry is not None:
            sizing = self._rules_registry.round_arbitrage_sizing(
                buy_exchange=buy_exchange,
                sell_exchange=sell_exchange,
                pair=pair,
                raw_qty=target_vol,
                buy_price=worst_ask_px,
                sell_price=worst_bid_px,
            )
            if sizing.error is not None or sizing.buy_qty <= ZERO:
                self._record_rejection("exchange_rules")
                return None
            target_vol = sizing.buy_qty

        fee_buy = self.get_taker_fee(buy_exchange)
        fee_sell = self.get_taker_fee(sell_exchange)
        spread_net_pct = (
            self.calculate_net_spread(
                ask_a=eff_ask_vwap,
                bid_b=eff_bid_vwap,
                taker_fee_a=fee_buy,
                taker_fee_b=fee_sell,
            )
            * HUNDRED
        )
        route_min_spread_pct = self.get_effective_min_spread_pct(
            pair, buy_exchange, sell_exchange, exchange_balances
        )
        _, _, expected_net_pnl = self.calculate_expected_net_pnl(
            buy_price=eff_ask_vwap,
            sell_price=eff_bid_vwap,
            volume=target_vol,
            buy_fee_rate=fee_buy,
            sell_fee_rate=fee_sell,
            slippage_buffer_bps=self._slippage_buffer_bps,
        )
        if spread_net_pct < route_min_spread_pct or expected_net_pnl <= self._min_profit_threshold_usdt:
            self._record_rejection("spread_below_hurdle")
            return None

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
            marginal_vol = (
                target_vol
                if self._rules_registry is not None
                else (self._trade_size_usdt / worst_ask_px)
            )
            _, _, marginal_expected_net_pnl = self.calculate_expected_net_pnl(
                buy_price=worst_ask_px,
                sell_price=worst_bid_px,
                volume=marginal_vol,
                buy_fee_rate=fee_buy,
                sell_fee_rate=fee_sell,
                slippage_buffer_bps=self._slippage_buffer_bps,
            )
            if (
                marginal_net_pct < route_min_spread_pct
                or marginal_expected_net_pnl <= self._min_profit_threshold_usdt
            ):
                self._record_rejection("spread_below_hurdle")
                return None

        return TradeSignal(
            pair=pair,
            buy_exchange=buy_exchange,
            sell_exchange=sell_exchange,
            buy_price=worst_ask_px,
            sell_price=worst_bid_px,
            spread_net_pct=spread_net_pct,
            estimated_profit_usdt=expected_net_pnl,
            timestamp_ms=now_ms,
        )

    def evaluate(
        self,
        market_state: MarketState | MarketSnapshot,
        pair: str,
        *,
        now_ms: int,
        exchange_balances: (
            PortfolioBalancesSnapshot
            | Mapping[ExchangeId, Mapping[str, Decimal]]
            | Mapping[str, Mapping[str, Decimal]]
            | None
        ) = None,
    ) -> TradeSignal | None:
        """Pure evaluation of all directional exchange pairs for `pair`; returns best TradeSignal."""
        pair_quotes = market_state.get_pair_quotes(pair)
        if len(pair_quotes) < 2:
            return None

        best_signal: TradeSignal | None = None
        for buy_exchange in self._exchanges:
            buy_quote = pair_quotes.get(buy_exchange)
            if (
                buy_quote is None
                or buy_quote.ask_price <= ZERO
                or buy_quote.ask_volume <= ZERO
                or not market_state.is_quote_fresh(buy_quote, self._max_quote_age_ms, now_ms=now_ms)
            ):
                continue

            for sell_exchange in self._exchanges:
                if sell_exchange == buy_exchange:
                    continue
                sell_quote = pair_quotes.get(sell_exchange)
                if sell_quote is None:
                    continue
                candidate = self._evaluate_route(
                    market_state,
                    pair,
                    buy_exchange=buy_exchange,
                    buy_quote=buy_quote,
                    sell_exchange=sell_exchange,
                    sell_quote=sell_quote,
                    now_ms=now_ms,
                    exchange_balances=exchange_balances,
                )
                if candidate is not None and (
                    best_signal is None
                    or candidate.estimated_profit_usdt > best_signal.estimated_profit_usdt
                ):
                    best_signal = candidate

        return best_signal
