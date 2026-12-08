"""Order book depth and slippage simulation models (strictly Decimal, no float)."""

from collections.abc import Sequence
from decimal import Decimal, ROUND_DOWN

from arb_bot.core.interfaces import OrderBookFillModel
from arb_bot.core.models import (
    FillSimulation,
    OrderBookLevel,
    OrderBookSnapshot,
    Quote,
)
from arb_bot.core.types import ONE, PRICE_QUANTIZE, TEN_THOUSAND, VOLUME_QUANTIZE, ZERO, Side, to_strict_decimal

__all__ = [
    "DepthAwareSlippageFillModel",
    "FillSimulation",
    "InstantTopOfBookFillModel",
    "OrderBookFillModel",
    "RealOrderBookFillModel",
]


def _compute_vwap_fill(
    *,
    levels: Sequence[OrderBookLevel],
    top_price: Decimal,
    top_volume: Decimal,
    target_base_volume: Decimal,
    empty_reason: str,
    shortfall_label: str,
) -> FillSimulation:
    """Walk pre-ordered `(price, volume)` levels up to `target_base_volume` using strict Decimal."""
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
        return FillSimulation(
            filled_volume=ZERO,
            avg_price=ZERO,
            top_of_book_ratio=ZERO,
            slippage_bps=ZERO,
            fully_filled=False,
            reason=empty_reason,
        )

    avg_price = (notional_sum / filled).quantize(
        PRICE_QUANTIZE,
        rounding=ROUND_DOWN,
    )
    slippage_bps = (
        ((abs(avg_price - top_price) / top_price) * TEN_THOUSAND).quantize(
            Decimal("0.01"),
            rounding=ROUND_DOWN,
        )
        if top_price > ZERO
        else ZERO
    )
    top_ratio = (
        (min(top_volume, actual_filled) / target_base_volume).quantize(
            Decimal("0.0001"),
            rounding=ROUND_DOWN,
        )
        if target_base_volume > ZERO
        else ZERO
    )
    fully_filled = remaining <= ZERO
    reason = (
        None
        if fully_filled
        else f"{shortfall_label} ({actual_filled} < {target_base_volume})."
    )
    return FillSimulation(
        filled_volume=actual_filled,
        avg_price=avg_price,
        top_of_book_ratio=top_ratio,
        slippage_bps=slippage_bps,
        fully_filled=fully_filled,
        reason=reason,
    )


class InstantTopOfBookFillModel(OrderBookFillModel):
    """Legacy idealized model filling 100% of requested volume at BBO with 0 slippage."""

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
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason="Target volume must be strictly positive.",
            )

        top_price = quote.ask_price if parsed_side is Side.BUY else quote.bid_price
        if top_price <= ZERO:
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=f"Non-positive top-of-book {parsed_side.value} price.",
            )
        if limit_price is not None and limit_price > ZERO:
            within_limit = top_price <= limit_price if parsed_side is Side.BUY else top_price >= limit_price
            if not within_limit:
                return FillSimulation(
                    filled_volume=ZERO,
                    avg_price=ZERO,
                    top_of_book_ratio=ZERO,
                    slippage_bps=ZERO,
                    fully_filled=False,
                    reason=(
                        f"IOC limit price {limit_price} missed {parsed_side.value} BBO "
                        f"(best={top_price})."
                    ),
                )

        return FillSimulation(
            filled_volume=target_base_volume,
            avg_price=top_price,
            top_of_book_ratio=ONE,
            slippage_bps=ZERO,
            fully_filled=True,
        )


class DepthAwareSlippageFillModel(OrderBookFillModel):
    """Models real BBO liquidity limits and synthetic L2 book-walking slippage."""

    def __init__(
        self,
        *,
        level_step_bps: Decimal = Decimal("2"),
        partial_fill_only: bool = False,
        max_depth_multiplier: Decimal = Decimal("20"),
    ) -> None:
        if level_step_bps < ZERO:
            raise ValueError("level_step_bps must be non-negative.")
        if max_depth_multiplier <= ZERO:
            raise ValueError("max_depth_multiplier must be strictly positive.")
        self._level_step_bps = level_step_bps
        self._partial_fill_only = partial_fill_only
        self._max_depth_multiplier = max_depth_multiplier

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
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason="Target volume must be strictly positive.",
            )

        top_price = quote.ask_price if parsed_side is Side.BUY else quote.bid_price
        top_volume = quote.ask_volume if parsed_side is Side.BUY else quote.bid_volume
        if top_price <= ZERO or top_volume <= ZERO:
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=f"Zero {parsed_side.value} liquidity at top of book.",
            )

        if target_base_volume <= top_volume:
            return FillSimulation(
                filled_volume=target_base_volume,
                avg_price=top_price,
                top_of_book_ratio=ONE,
                slippage_bps=ZERO,
                fully_filled=True,
            )

        if self._partial_fill_only:
            filled = top_volume.quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
            ratio = (filled / target_base_volume) if target_base_volume > ZERO else ZERO
            return FillSimulation(
                filled_volume=filled,
                avg_price=top_price,
                top_of_book_ratio=ratio,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=(
                    f"Partial fill at BBO ({filled} < {target_base_volume}) "
                    "due to top-of-book liquidity limit."
                ),
            )

        max_fillable = (top_volume * self._max_depth_multiplier).quantize(
            VOLUME_QUANTIZE,
            rounding=ROUND_DOWN,
        )
        fillable_volume = min(target_base_volume, max_fillable)
        fully_filled = fillable_volume == target_base_volume

        remaining = fillable_volume
        notional_sum = ZERO
        level_index = 0
        direction = ONE if parsed_side is Side.BUY else -ONE

        while remaining > ZERO:
            slice_vol = min(remaining, top_volume)
            impact_fraction = (self._level_step_bps * Decimal(level_index)) / TEN_THOUSAND
            level_price = top_price * (ONE + (direction * impact_fraction))
            if level_price <= ZERO:
                break
            notional_sum += slice_vol * level_price
            remaining -= slice_vol
            level_index += 1

        actual_filled = fillable_volume - remaining
        if actual_filled <= ZERO:
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason="Unable to fill volume across synthetic book levels.",
            )

        avg_price = (notional_sum / actual_filled).quantize(
            PRICE_QUANTIZE,
            rounding=ROUND_DOWN,
        )
        slippage_bps = ((abs(avg_price - top_price) / top_price) * TEN_THOUSAND).quantize(
            Decimal("0.01"),
            rounding=ROUND_DOWN,
        )
        top_ratio = (min(top_volume, actual_filled) / target_base_volume).quantize(
            Decimal("0.0001"),
            rounding=ROUND_DOWN,
        )

        reason = (
            None
            if fully_filled
            else f"Depth limit reached ({actual_filled} < {target_base_volume})."
        )
        return FillSimulation(
            filled_volume=actual_filled,
            avg_price=avg_price,
            top_of_book_ratio=top_ratio,
            slippage_bps=slippage_bps,
            fully_filled=fully_filled,
            reason=reason,
        )


class RealOrderBookFillModel(OrderBookFillModel):
    """Walks pre-sorted L2 OrderBookSnapshot levels with strict BBO-only fallback."""

    def __init__(
        self,
        *,
        top_of_book_liquidity_ratio: Decimal = ONE,
        min_top_of_book_liquidity_ratio: Decimal = Decimal("0.10"),
        queue_haircut_rate_scale: Decimal = ZERO,
    ) -> None:
        self._top_of_book_liquidity_ratio = self._validate_ratio(
            top_of_book_liquidity_ratio,
            "top_of_book_liquidity_ratio",
        )
        self._min_top_of_book_liquidity_ratio = self._validate_ratio(
            min(min_top_of_book_liquidity_ratio, self._top_of_book_liquidity_ratio),
            "min_top_of_book_liquidity_ratio",
        )
        self._queue_haircut_rate_scale = self._validate_non_negative(
            queue_haircut_rate_scale,
            "queue_haircut_rate_scale",
        )

    @staticmethod
    def _validate_ratio(ratio: Decimal, field_name: str = "top_of_book_liquidity_ratio") -> Decimal:
        parsed = to_strict_decimal(ratio, field_name)
        if parsed <= ZERO or parsed > ONE:
            raise ValueError(f"{field_name} must be in (0, 1].")
        return parsed

    @staticmethod
    def _validate_non_negative(value: Decimal, field_name: str) -> Decimal:
        parsed = to_strict_decimal(value, field_name)
        if parsed < ZERO:
            raise ValueError(f"{field_name} must be non-negative.")
        return parsed

    @property
    def top_of_book_liquidity_ratio(self) -> Decimal:
        """Baseline fraction of level-0 top-of-book liquidity available after queue haircut."""
        return self._top_of_book_liquidity_ratio

    @property
    def min_top_of_book_liquidity_ratio(self) -> Decimal:
        """Lower bound for level-0 liquidity ratio under extreme L2 update-rate bursts."""
        return self._min_top_of_book_liquidity_ratio

    @property
    def queue_haircut_rate_scale(self) -> Decimal:
        """Reduction in level-0 liquidity ratio per L2 update/sec."""
        return self._queue_haircut_rate_scale

    def effective_top_of_book_ratio(self, update_rate: Decimal | None = None) -> Decimal:
        """Compute effective level-0 liquidity ratio scaled dynamically by L2 update rate."""
        if (
            update_rate is None
            or update_rate <= ZERO
            or self._queue_haircut_rate_scale <= ZERO
        ):
            return self._top_of_book_liquidity_ratio
        reduced = self._top_of_book_liquidity_ratio - (
            self._queue_haircut_rate_scale * update_rate
        )
        return max(self._min_top_of_book_liquidity_ratio, min(ONE, reduced))

    def update_parameters(
        self,
        *,
        top_of_book_liquidity_ratio: Decimal | None = None,
        min_top_of_book_liquidity_ratio: Decimal | None = None,
        queue_haircut_rate_scale: Decimal | None = None,
    ) -> None:
        """Dynamically update fill-model parameters during live configuration reload."""
        if top_of_book_liquidity_ratio is not None:
            self._top_of_book_liquidity_ratio = self._validate_ratio(
                top_of_book_liquidity_ratio,
                "top_of_book_liquidity_ratio",
            )
        if min_top_of_book_liquidity_ratio is not None:
            self._min_top_of_book_liquidity_ratio = self._validate_ratio(
                min(min_top_of_book_liquidity_ratio, self._top_of_book_liquidity_ratio),
                "min_top_of_book_liquidity_ratio",
            )
        elif self._min_top_of_book_liquidity_ratio > self._top_of_book_liquidity_ratio:
            self._min_top_of_book_liquidity_ratio = self._top_of_book_liquidity_ratio
        if queue_haircut_rate_scale is not None:
            self._queue_haircut_rate_scale = self._validate_non_negative(
                queue_haircut_rate_scale,
                "queue_haircut_rate_scale",
            )

    def simulate_fill_from_book(
        self,
        side: Side | str,
        orderbook: OrderBookSnapshot,
        target_base_volume: Decimal,
        *,
        limit_price: Decimal | None = None,
        update_rate: Decimal | None = None,
    ) -> FillSimulation:
        """Simulate filling `target_base_volume` across pre-sorted real L2 book levels."""
        parsed_side = Side.parse(side)
        if target_base_volume <= ZERO:
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason="Target volume must be strictly positive.",
            )

        ordered_levels: Sequence[OrderBookLevel] = (
            orderbook.asks if parsed_side is Side.BUY else orderbook.bids
        )
        if not ordered_levels:
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=f"Empty L2 {parsed_side.value} book for {orderbook.exchange} {orderbook.symbol}.",
            )

        # Apply volatility-linked queue-competition haircut to level 0 without copying unless needed
        eff_ratio = self.effective_top_of_book_ratio(update_rate)
        if eff_ratio < ONE:
            best_px, best_vol = ordered_levels[0]
            haircut_vol = (best_vol * eff_ratio).quantize(
                VOLUME_QUANTIZE,
                rounding=ROUND_DOWN,
            )
            adjusted_levels: Sequence[OrderBookLevel] = [
                (best_px, haircut_vol),
                *ordered_levels[1:],
            ]
        else:
            adjusted_levels = ordered_levels

        if limit_price is not None and limit_price > ZERO:
            eligible_levels = [
                lvl
                for lvl in adjusted_levels
                if (lvl[0] <= limit_price if parsed_side is Side.BUY else lvl[0] >= limit_price)
            ]
            if not eligible_levels:
                best_px = adjusted_levels[0][0]
                return FillSimulation(
                    filled_volume=ZERO,
                    avg_price=ZERO,
                    top_of_book_ratio=ZERO,
                    slippage_bps=ZERO,
                    fully_filled=False,
                    reason=(
                        f"IOC limit price {limit_price} missed {parsed_side.value} book "
                        f"(best={best_px})."
                    ),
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
        """Fallback when only BBO Quote is available: strictly cap at real top-of-book volume."""
        parsed_side = Side.parse(side)
        if target_base_volume <= ZERO:
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason="Target volume must be strictly positive.",
            )

        top_price = quote.ask_price if parsed_side is Side.BUY else quote.bid_price
        raw_top_volume = quote.ask_volume if parsed_side is Side.BUY else quote.bid_volume
        eff_ratio = self.effective_top_of_book_ratio(update_rate)
        top_volume = (
            (raw_top_volume * eff_ratio).quantize(
                VOLUME_QUANTIZE,
                rounding=ROUND_DOWN,
            )
            if eff_ratio < ONE
            else raw_top_volume
        )
        if top_price <= ZERO or top_volume <= ZERO:
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=f"Zero {parsed_side.value} liquidity at top of book.",
            )

        if limit_price is not None and limit_price > ZERO:
            within_limit = top_price <= limit_price if parsed_side is Side.BUY else top_price >= limit_price
            if not within_limit:
                return FillSimulation(
                    filled_volume=ZERO,
                    avg_price=ZERO,
                    top_of_book_ratio=ZERO,
                    slippage_bps=ZERO,
                    fully_filled=False,
                    reason=(
                        f"IOC limit price {limit_price} missed {parsed_side.value} BBO "
                        f"(best={top_price})."
                    ),
                )

        return _compute_vwap_fill(
            levels=[(top_price, top_volume)],
            top_price=top_price,
            top_volume=top_volume,
            target_base_volume=target_base_volume,
            empty_reason=f"Zero {parsed_side.value} liquidity at top of book.",
            shortfall_label="Partial fill at real BBO",
        )
