"""Order book fill and queue-haircut simulation models (strictly Decimal)."""

from collections.abc import Sequence
from decimal import ROUND_DOWN, Decimal

from arb_bot.core.interfaces import OrderBookFillModel
from arb_bot.core.models import (
    FillSimulation,
    OrderBookLevel,
    OrderBookSnapshot,
    Quote,
)
from arb_bot.core.types import ONE, PRICE_QUANTIZE, TEN_THOUSAND, VOLUME_QUANTIZE, ZERO, Side, to_strict_decimal

__all__ = [
    "FillSimulation",
    "InstantTopOfBookFillModel",
    "OrderBookFillModel",
    "RealOrderBookFillModel",
]


def _empty_fill(reason: str) -> FillSimulation:
    return FillSimulation(
        filled_volume=ZERO,
        avg_price=ZERO,
        top_of_book_ratio=ZERO,
        slippage_bps=ZERO,
        fully_filled=False,
        reason=reason,
    )


def _within_limit(side: Side, price: Decimal, limit_price: Decimal) -> bool:
    return price <= limit_price if side is Side.BUY else price >= limit_price


def _compute_vwap_fill(
    *,
    levels: Sequence[OrderBookLevel],
    top_price: Decimal,
    top_volume: Decimal,
    target_base_volume: Decimal,
    empty_reason: str,
    shortfall_label: str,
) -> FillSimulation:
    remaining = target_base_volume
    notional_sum = ZERO
    filled = ZERO

    for level_price, level_volume in levels:
        if remaining <= ZERO:
            break
        if level_price <= ZERO or level_volume <= ZERO:
            continue
        slice_vol = min(remaining, level_volume)
        notional_sum += slice_vol * level_price
        filled += slice_vol
        remaining -= slice_vol

    actual_filled = filled.quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
    if actual_filled <= ZERO:
        return _empty_fill(empty_reason)

    avg_price = (notional_sum / filled).quantize(PRICE_QUANTIZE, rounding=ROUND_DOWN)
    slippage_bps = (
        ((abs(avg_price - top_price) / top_price) * TEN_THOUSAND).quantize(
            Decimal("0.01"), rounding=ROUND_DOWN
        )
        if top_price > ZERO
        else ZERO
    )
    top_ratio = (
        (min(top_volume, actual_filled) / target_base_volume).quantize(
            Decimal("0.0001"), rounding=ROUND_DOWN
        )
        if target_base_volume > ZERO
        else ZERO
    )
    fully_filled = remaining <= ZERO
    reason = None if fully_filled else f"{shortfall_label} ({actual_filled} < {target_base_volume})."
    return FillSimulation(
        filled_volume=actual_filled,
        avg_price=avg_price,
        top_of_book_ratio=top_ratio,
        slippage_bps=slippage_bps,
        fully_filled=fully_filled,
        reason=reason,
    )


class InstantTopOfBookFillModel(OrderBookFillModel):
    """Idealized fill model used when simulation is disabled."""

    def simulate_fill(
        self,
        side: Side | str,
        quote: Quote,
        target_base_volume: Decimal,
        *,
        limit_price: Decimal | None = None,
        update_rate: Decimal | None = None,
    ) -> FillSimulation:
        parsed_side = Side.parse(side)
        if target_base_volume <= ZERO:
            return _empty_fill("Target volume must be strictly positive.")

        top_price = quote.ask_price if parsed_side is Side.BUY else quote.bid_price
        if top_price <= ZERO:
            return _empty_fill(f"Non-positive top-of-book {parsed_side.value} price.")
        if limit_price is not None and limit_price > ZERO and not _within_limit(
            parsed_side, top_price, limit_price
        ):
            return _empty_fill(
                f"IOC limit price {limit_price} missed {parsed_side.value} BBO (best={top_price})."
            )

        return FillSimulation(
            filled_volume=target_base_volume,
            avg_price=top_price,
            top_of_book_ratio=ONE,
            slippage_bps=ZERO,
            fully_filled=True,
        )


class RealOrderBookFillModel(OrderBookFillModel):
    """Walks pre-sorted L2 OrderBookSnapshot levels with a volatility-scaled level-0 haircut."""

    def __init__(
        self,
        *,
        top_of_book_liquidity_ratio: Decimal = ONE,
        min_top_of_book_liquidity_ratio: Decimal = Decimal("0.10"),
        queue_haircut_rate_scale: Decimal = ZERO,
    ) -> None:
        self._top_of_book_liquidity_ratio = ONE
        self._min_top_of_book_liquidity_ratio = Decimal("0.10")
        self._queue_haircut_rate_scale = ZERO
        self.update_parameters(
            top_of_book_liquidity_ratio=top_of_book_liquidity_ratio,
            min_top_of_book_liquidity_ratio=min_top_of_book_liquidity_ratio,
            queue_haircut_rate_scale=queue_haircut_rate_scale,
        )

    @staticmethod
    def _validate_ratio(ratio: Decimal, field_name: str) -> Decimal:
        parsed = to_strict_decimal(ratio, field_name)
        if parsed <= ZERO or parsed > ONE:
            raise ValueError(f"{field_name} must be in (0, 1].")
        return parsed

    @property
    def top_of_book_liquidity_ratio(self) -> Decimal:
        return self._top_of_book_liquidity_ratio

    @property
    def min_top_of_book_liquidity_ratio(self) -> Decimal:
        return self._min_top_of_book_liquidity_ratio

    @property
    def queue_haircut_rate_scale(self) -> Decimal:
        return self._queue_haircut_rate_scale

    def effective_top_of_book_ratio(self, update_rate: Decimal | None = None) -> Decimal:
        if update_rate is None or update_rate <= ZERO or self._queue_haircut_rate_scale <= ZERO:
            return self._top_of_book_liquidity_ratio
        reduced = self._top_of_book_liquidity_ratio - (self._queue_haircut_rate_scale * update_rate)
        return max(self._min_top_of_book_liquidity_ratio, min(ONE, reduced))

    def update_parameters(
        self,
        *,
        top_of_book_liquidity_ratio: Decimal | None = None,
        min_top_of_book_liquidity_ratio: Decimal | None = None,
        queue_haircut_rate_scale: Decimal | None = None,
    ) -> None:
        if top_of_book_liquidity_ratio is not None:
            self._top_of_book_liquidity_ratio = self._validate_ratio(
                top_of_book_liquidity_ratio, "top_of_book_liquidity_ratio"
            )
        if min_top_of_book_liquidity_ratio is not None:
            validated_min = self._validate_ratio(
                min_top_of_book_liquidity_ratio, "min_top_of_book_liquidity_ratio"
            )
            self._min_top_of_book_liquidity_ratio = min(
                validated_min, self._top_of_book_liquidity_ratio
            )
        elif self._min_top_of_book_liquidity_ratio > self._top_of_book_liquidity_ratio:
            self._min_top_of_book_liquidity_ratio = self._top_of_book_liquidity_ratio
        if queue_haircut_rate_scale is not None:
            parsed = to_strict_decimal(queue_haircut_rate_scale, "queue_haircut_rate_scale")
            if parsed < ZERO:
                raise ValueError("queue_haircut_rate_scale must be non-negative.")
            self._queue_haircut_rate_scale = parsed

    def simulate_fill_from_book(
        self,
        side: Side | str,
        orderbook: OrderBookSnapshot,
        target_base_volume: Decimal,
        *,
        limit_price: Decimal | None = None,
        update_rate: Decimal | None = None,
    ) -> FillSimulation:
        parsed_side = Side.parse(side)
        if target_base_volume <= ZERO:
            return _empty_fill("Target volume must be strictly positive.")

        ordered_levels: Sequence[OrderBookLevel] = (
            orderbook.asks if parsed_side is Side.BUY else orderbook.bids
        )
        if not ordered_levels:
            return _empty_fill(
                f"Empty L2 {parsed_side.value} book for {orderbook.exchange} {orderbook.symbol}."
            )

        eff_ratio = self.effective_top_of_book_ratio(update_rate)
        if eff_ratio < ONE:
            best_px, best_vol = ordered_levels[0]
            haircut_vol = (best_vol * eff_ratio).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
            adjusted_levels: Sequence[OrderBookLevel] = [(best_px, haircut_vol), *ordered_levels[1:]]
        else:
            adjusted_levels = ordered_levels

        if limit_price is not None and limit_price > ZERO:
            eligible_levels = [
                lvl for lvl in adjusted_levels if _within_limit(parsed_side, lvl[0], limit_price)
            ]
            if not eligible_levels:
                best_px = adjusted_levels[0][0]
                return _empty_fill(
                    f"IOC limit price {limit_price} missed {parsed_side.value} book (best={best_px})."
                )
            adjusted_levels = eligible_levels

        top_price, top_volume = adjusted_levels[0]
        return _compute_vwap_fill(
            levels=adjusted_levels,
            top_price=top_price,
            top_volume=top_volume,
            target_base_volume=target_base_volume,
            empty_reason=f"Zero {parsed_side.value} liquidity in L2 orderbook.",
            shortfall_label="Partial fill across real L2 depth",
        )

    def simulate_fill(
        self,
        side: Side | str,
        quote: Quote,
        target_base_volume: Decimal,
        *,
        limit_price: Decimal | None = None,
        update_rate: Decimal | None = None,
    ) -> FillSimulation:
        parsed_side = Side.parse(side)
        if target_base_volume <= ZERO:
            return _empty_fill("Target volume must be strictly positive.")

        top_price = quote.ask_price if parsed_side is Side.BUY else quote.bid_price
        raw_top_volume = quote.ask_volume if parsed_side is Side.BUY else quote.bid_volume
        eff_ratio = self.effective_top_of_book_ratio(update_rate)
        top_volume = (
            (raw_top_volume * eff_ratio).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
            if eff_ratio < ONE
            else raw_top_volume
        )
        if top_price <= ZERO or top_volume <= ZERO:
            return _empty_fill(f"Zero {parsed_side.value} liquidity at top of book.")

        if limit_price is not None and limit_price > ZERO and not _within_limit(
            parsed_side, top_price, limit_price
        ):
            return _empty_fill(
                f"IOC limit price {limit_price} missed {parsed_side.value} BBO (best={top_price})."
            )

        return _compute_vwap_fill(
            levels=[(top_price, top_volume)],
            top_price=top_price,
            top_volume=top_volume,
            target_base_volume=target_base_volume,
            empty_reason=f"Zero {parsed_side.value} liquidity at top of book.",
            shortfall_label="Partial fill at real BBO",
        )
