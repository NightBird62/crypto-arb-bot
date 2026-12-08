"""Non-blocking event-driven execution scheduler for realistic latency simulation."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from decimal import Decimal

from arb_bot.core.errors import LatencyWarmupError
from arb_bot.core.latency import LatencyModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.portfolio import DeferredUnwindContext
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import HUNDRED, ZERO, ExchangeId, LatencyLeg, Side


@dataclass(slots=True)
class PendingArbitrageOrder:
    """In-flight arbitrage order awaiting independent leg arrival timestamps."""

    order_id: str
    signal: TradeSignal
    submitted_at_ms: int
    buy_latency_ms: int
    sell_latency_ms: int
    buy_arrival_ms: int
    sell_arrival_ms: int
    buy_arrival_quote: Quote | None = None
    sell_arrival_quote: Quote | None = None
    buy_arrival_book: OrderBookSnapshot | None = None
    sell_arrival_book: OrderBookSnapshot | None = None

    @property
    def ready_at_ms(self) -> int:
        """Timestamp when both exchange legs have arrived."""
        return max(self.buy_arrival_ms, self.sell_arrival_ms)


@dataclass(frozen=True, slots=True)
class SettledArbitrageOrder:
    """In-flight order whose legs have both reached their respective exchanges."""

    order_id: str
    original_signal: TradeSignal
    effective_signal: TradeSignal
    submitted_at_ms: int
    settled_at_ms: int
    buy_latency_ms: int
    sell_latency_ms: int
    buy_quote: Quote | None
    sell_quote: Quote | None
    buy_book: OrderBookSnapshot | None = None
    sell_book: OrderBookSnapshot | None = None
    buy_arrival_ms: int = 0
    sell_arrival_ms: int = 0


@dataclass(slots=True)
class PendingUnwindOrder:
    """In-flight delayed one-leg market unwind awaiting exchange flight + response latency."""

    order_id: str
    pair: str
    exchange: ExchangeId
    side: Side
    volume: Decimal
    original_signal: TradeSignal
    scheduled_at_ms: int
    response_half_rtt_ms: int
    unwind_leg_latency_ms: int
    unwind_arrival_ms: int
    buy_latency_ms: int
    sell_latency_ms: int
    context: DeferredUnwindContext


@dataclass(frozen=True, slots=True)
class SettledUnwindOrder:
    """Delayed one-leg unwind whose arrival timestamp has elapsed with fresh book snapshot."""

    order_id: str
    pair: str
    exchange: ExchangeId
    side: Side
    volume: Decimal
    original_signal: TradeSignal
    scheduled_at_ms: int
    settled_at_ms: int
    response_half_rtt_ms: int
    unwind_leg_latency_ms: int
    unwind_arrival_ms: int
    buy_latency_ms: int
    sell_latency_ms: int
    unwind_quote: Quote | None
    unwind_book: OrderBookSnapshot | None
    context: DeferredUnwindContext


class ExecutionScheduler:
    """Schedules and settles simulated orders asynchronously without blocking with sleep."""

    def __init__(
        self,
        latency_model: LatencyModel,
        *,
        max_pending_orders: int = 32,
        default_taker_fee: Decimal = ZERO,
        taker_fees: Mapping[ExchangeId | str, Decimal] | None = None,
        trade_size_usdt: Decimal = Decimal("50.0"),
        market_state: MarketState | None = None,
        slippage_buffer_bps: Decimal = ZERO,
        id_generator: Callable[[str], str] | None = None,
    ) -> None:
        if max_pending_orders <= 0:
            raise ValueError("max_pending_orders must be strictly positive.")
        if slippage_buffer_bps < ZERO:
            raise ValueError("slippage_buffer_bps must be non-negative.")
        self._latency_model = latency_model
        self._max_pending_orders = max_pending_orders
        self._default_taker_fee = default_taker_fee
        self._taker_fees: dict[ExchangeId, Decimal] = {
            ExchangeId.parse(ex): fee for ex, fee in (taker_fees or {}).items()
        }
        self._trade_size_usdt = trade_size_usdt
        self._market_state = market_state
        self._slippage_buffer_bps = slippage_buffer_bps
        self._id_generator = id_generator
        self._order_seq = 0
        self._pending: list[PendingArbitrageOrder] = []
        self._pending_unwinds: list[PendingUnwindOrder] = []

    def _next_order_id(self, pair: str) -> str:
        if self._id_generator is not None:
            return self._id_generator(pair)
        self._order_seq += 1
        return f"{pair}:{self._order_seq:08d}"

    def update_parameters(
        self,
        *,
        trade_size_usdt: Decimal | None = None,
        default_taker_fee: Decimal | None = None,
        taker_fees: Mapping[ExchangeId | str, Decimal] | None = None,
        slippage_buffer_bps: Decimal | None = None,
    ) -> None:
        """Dynamically update scheduler fee and sizing parameters during config reload."""
        if trade_size_usdt is not None:
            if trade_size_usdt <= ZERO:
                raise ValueError("trade_size_usdt must be strictly positive.")
            self._trade_size_usdt = trade_size_usdt
        if default_taker_fee is not None:
            if default_taker_fee < ZERO:
                raise ValueError("default_taker_fee must be non-negative.")
            self._default_taker_fee = default_taker_fee
        if taker_fees is not None:
            self._taker_fees = {
                ExchangeId.parse(ex): fee for ex, fee in taker_fees.items()
            }
        if slippage_buffer_bps is not None:
            if slippage_buffer_bps < ZERO:
                raise ValueError("slippage_buffer_bps must be non-negative.")
            self._slippage_buffer_bps = slippage_buffer_bps

    def _get_taker_fee(self, exchange: ExchangeId) -> Decimal:
        return self._taker_fees.get(exchange, self._default_taker_fee)

    @property
    def pending_count(self) -> int:
        """Number of primary orders and delayed unwinds currently in flight."""
        return len(self._pending) + len(self._pending_unwinds)

    @property
    def pending_unwind_count(self) -> int:
        """Number of delayed one-leg unwinds currently in flight."""
        return len(self._pending_unwinds)

    def has_pending_for_pair(self, pair: str) -> bool:
        """Return True if a primary order or delayed unwind for `pair` is already in flight."""
        return any(order.signal.pair == pair for order in self._pending) or any(
            unwind.pair == pair for unwind in self._pending_unwinds
        )

    def next_deadline_ms(self) -> int | None:
        """Return earliest arrival timestamp among pending legs and unwinds, or None when idle."""
        if not self._pending and not self._pending_unwinds:
            return None
        deadlines: list[int] = []
        for order in self._pending:
            if order.buy_arrival_quote is None:
                deadlines.append(order.buy_arrival_ms)
            if order.sell_arrival_quote is None:
                deadlines.append(order.sell_arrival_ms)
            deadlines.append(order.ready_at_ms)
        for unwind in self._pending_unwinds:
            deadlines.append(unwind.unwind_arrival_ms)
        return min(deadlines)

    def submit(
        self,
        signal: TradeSignal,
        now_ms: int,
        *,
        market_state: MarketState | None = None,
    ) -> PendingArbitrageOrder | None:
        """Submit a TradeSignal into the in-flight execution queue."""
        if len(self._pending) >= self._max_pending_orders:
            return None

        state = market_state if market_state is not None else self._market_state
        update_rate = (
            state.get_l2_update_rate(signal.pair, now_ms=now_ms)
            if state is not None
            else None
        )
        buy_latency_ms = self._latency_model.sample_leg_latency_ms(
            signal.buy_exchange,
            leg=LatencyLeg.ORDER,
            now_ms=now_ms,
            update_rate=update_rate,
        )
        sell_latency_ms = self._latency_model.sample_leg_latency_ms(
            signal.sell_exchange,
            leg=LatencyLeg.ORDER,
            now_ms=now_ms,
            update_rate=update_rate,
        )

        order = PendingArbitrageOrder(
            order_id=self._next_order_id(signal.pair),
            signal=signal,
            submitted_at_ms=now_ms,
            buy_latency_ms=buy_latency_ms,
            sell_latency_ms=sell_latency_ms,
            buy_arrival_ms=now_ms + buy_latency_ms,
            sell_arrival_ms=now_ms + sell_latency_ms,
        )
        self._pending.append(order)
        return order

    def capture_and_pop_due(
        self,
        now_ms: int,
        market_state: MarketState,
        *,
        force_flush: bool = False,
    ) -> list[SettledArbitrageOrder]:
        """Capture arrival quotes for legs at or past arrival time and pop settled orders."""
        if not self._pending:
            return []

        settled: list[SettledArbitrageOrder] = []
        still_pending: list[PendingArbitrageOrder] = []

        for order in self._pending:
            if order.buy_arrival_quote is None and (
                force_flush or now_ms >= order.buy_arrival_ms
            ):
                order.buy_arrival_quote = market_state.get_quote(
                    order.signal.pair,
                    order.signal.buy_exchange,
                )
                order.buy_arrival_book = market_state.get_orderbook(
                    order.signal.pair,
                    order.signal.buy_exchange,
                )

            if order.sell_arrival_quote is None and (
                force_flush or now_ms >= order.sell_arrival_ms
            ):
                order.sell_arrival_quote = market_state.get_quote(
                    order.signal.pair,
                    order.signal.sell_exchange,
                )
                order.sell_arrival_book = market_state.get_orderbook(
                    order.signal.pair,
                    order.signal.sell_exchange,
                )

            if not force_flush and now_ms < order.ready_at_ms:
                still_pending.append(order)
                continue

            buy_price = (
                order.buy_arrival_quote.ask_price
                if order.buy_arrival_quote is not None and order.buy_arrival_quote.ask_price > ZERO
                else (
                    order.buy_arrival_book.asks[0][0]
                    if order.buy_arrival_book is not None and order.buy_arrival_book.asks
                    else order.signal.buy_price
                )
            )
            sell_price = (
                order.sell_arrival_quote.bid_price
                if order.sell_arrival_quote is not None and order.sell_arrival_quote.bid_price > ZERO
                else (
                    order.sell_arrival_book.bids[0][0]
                    if order.sell_arrival_book is not None and order.sell_arrival_book.bids
                    else order.signal.sell_price
                )
            )
            buy_fee_rate = self._get_taker_fee(order.signal.buy_exchange)
            sell_fee_rate = self._get_taker_fee(order.signal.sell_exchange)
            gross_spread = (sell_price - buy_price) / buy_price
            net_spread = gross_spread - (buy_fee_rate + sell_fee_rate)
            if buy_price > ZERO and sell_price > ZERO:
                volume = self._trade_size_usdt / buy_price
                _, _, estimated_profit_usdt = ArbitrageStrategy.calculate_expected_net_pnl(
                    buy_price=buy_price,
                    sell_price=sell_price,
                    volume=volume,
                    buy_fee_rate=buy_fee_rate,
                    sell_fee_rate=sell_fee_rate,
                    slippage_buffer_bps=self._slippage_buffer_bps,
                )
            else:
                estimated_profit_usdt = self._trade_size_usdt * net_spread
            effective_signal = replace(
                order.signal,
                buy_price=buy_price,
                sell_price=sell_price,
                spread_net_pct=net_spread * HUNDRED,
                estimated_profit_usdt=estimated_profit_usdt,
                timestamp_ms=now_ms,
            )
            settled.append(
                SettledArbitrageOrder(
                    order_id=order.order_id,
                    original_signal=order.signal,
                    effective_signal=effective_signal,
                    submitted_at_ms=order.submitted_at_ms,
                    settled_at_ms=now_ms,
                    buy_latency_ms=order.buy_latency_ms,
                    sell_latency_ms=order.sell_latency_ms,
                    buy_quote=order.buy_arrival_quote,
                    sell_quote=order.sell_arrival_quote,
                    buy_book=order.buy_arrival_book,
                    sell_book=order.sell_arrival_book,
                    buy_arrival_ms=order.buy_arrival_ms,
                    sell_arrival_ms=order.sell_arrival_ms,
                )
            )

        self._pending = still_pending
        return settled

    def schedule_unwind(
        self,
        *,
        order_id: str,
        pair: str,
        exchange: ExchangeId | str,
        side: Side | str,
        volume: Decimal,
        original_signal: TradeSignal,
        buy_arrival_ms: int,
        sell_arrival_ms: int,
        buy_latency_ms: int,
        sell_latency_ms: int,
        context: DeferredUnwindContext,
        now_ms: int,
        market_state: MarketState | None = None,
    ) -> PendingUnwindOrder:
        """Schedule a non-blocking delayed one-leg market unwind on `exchange`."""
        ex_id = ExchangeId.parse(exchange)
        parsed_side = Side.parse(side)
        state = market_state if market_state is not None else self._market_state
        update_rate = (
            state.get_l2_update_rate(pair, now_ms=now_ms)
            if state is not None
            else None
        )
        snap = self._latency_model.get_snapshot(
            ex_id,
            now_ms=now_ms,
            update_rate=update_rate,
        )
        effective_rtt = (
            snap.rest_rtt_ms
            if snap.has_measured_rest_rtt and snap.rest_rtt_ms is not None
            else snap.network_rtt_ms
        )
        response_half_rtt_ms = effective_rtt // 2
        try:
            new_leg_latency_ms = self._latency_model.sample_leg_latency_ms(
                ex_id,
                leg=LatencyLeg.ORDER,
                now_ms=now_ms,
                update_rate=update_rate,
            )
        except LatencyWarmupError:
            new_leg_latency_ms = (effective_rtt // 2) + snap.order_processing_ms

        base_ready_ms = max(buy_arrival_ms, sell_arrival_ms)
        unwind_arrival_ms = base_ready_ms + response_half_rtt_ms + new_leg_latency_ms
        pending_unwind = PendingUnwindOrder(
            order_id=order_id,
            pair=pair,
            exchange=ex_id,
            side=parsed_side,
            volume=volume,
            original_signal=original_signal,
            scheduled_at_ms=now_ms,
            response_half_rtt_ms=response_half_rtt_ms,
            unwind_leg_latency_ms=new_leg_latency_ms,
            unwind_arrival_ms=unwind_arrival_ms,
            buy_latency_ms=buy_latency_ms,
            sell_latency_ms=sell_latency_ms,
            context=context,
        )
        self._pending_unwinds.append(pending_unwind)
        return pending_unwind

    def capture_and_pop_due_unwinds(
        self,
        now_ms: int,
        market_state: MarketState,
        *,
        force_flush: bool = False,
    ) -> list[SettledUnwindOrder]:
        """Capture fresh arrival quotes/books for due delayed unwinds and pop them."""
        if not self._pending_unwinds:
            return []

        settled: list[SettledUnwindOrder] = []
        still_pending: list[PendingUnwindOrder] = []
        for unwind in self._pending_unwinds:
            if not force_flush and now_ms < unwind.unwind_arrival_ms:
                still_pending.append(unwind)
                continue
            settled.append(
                SettledUnwindOrder(
                    order_id=unwind.order_id,
                    pair=unwind.pair,
                    exchange=unwind.exchange,
                    side=unwind.side,
                    volume=unwind.volume,
                    original_signal=unwind.original_signal,
                    scheduled_at_ms=unwind.scheduled_at_ms,
                    settled_at_ms=now_ms,
                    response_half_rtt_ms=unwind.response_half_rtt_ms,
                    unwind_leg_latency_ms=unwind.unwind_leg_latency_ms,
                    unwind_arrival_ms=unwind.unwind_arrival_ms,
                    buy_latency_ms=unwind.buy_latency_ms,
                    sell_latency_ms=unwind.sell_latency_ms,
                    unwind_quote=market_state.get_quote(unwind.pair, unwind.exchange),
                    unwind_book=market_state.get_orderbook(unwind.pair, unwind.exchange),
                    context=unwind.context,
                )
            )
        self._pending_unwinds = still_pending
        return settled

    def clear(self) -> None:
        """Discard all pending in-flight orders and delayed unwinds."""
        self._pending.clear()
        self._pending_unwinds.clear()
