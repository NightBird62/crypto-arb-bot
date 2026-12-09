"""Domain port interfaces (Hexagonal Architecture / Rust-style trait contracts)."""

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Sequence
from decimal import Decimal

from arb_bot.core.config import AppConfig
from arb_bot.core.exchange_rules import CoinTransferRules, SymbolTradingRules
from arb_bot.core.market_state import MarketSnapshot
from arb_bot.core.models import (
    ExecutionResult,
    ExchangeTelemetry,
    FillSimulation,
    OrderBookSnapshot,
    PortfolioSnapshot,
    ProfitSummary,
    Quote,
    TradeSignal,
)
from arb_bot.core.portfolio import (
    DeferredUnwindContext,
    PortfolioBalancesSnapshot,
    PortfolioValuation,
    SettledRebalanceFee,
)
from arb_bot.core.types import ZERO, ExchangeId, ExecutionStatus, Side


class ExchangeFeed(ABC):
    """Inbound market data port for streaming normalized exchange quotes and L2 depth."""

    @abstractmethod
    async def connect(self) -> None:
        """Establish connection to the exchange market data feed."""

    @abstractmethod
    async def disconnect(self) -> None:
        """Gracefully close connection to the exchange market data feed."""

    @abstractmethod
    def stream_quotes(self) -> AsyncIterator[Quote]:
        """Yield normalized Quote events asynchronously as they arrive."""

    @property
    def is_healthy(self) -> bool:
        """Return True when the feed stream is actively responsive."""
        return True

    def get_latest_orderbook(self, symbol: str) -> OrderBookSnapshot | None:
        """Return latest L2 OrderBookSnapshot for `symbol`, if supported by feed."""
        return None

    def get_latency_metrics(self) -> ExchangeTelemetry | None:
        """Return latest measured WebSocket RTT / feed delay / health telemetry."""
        return None


class MessageBus(ABC):
    """Event bus port for publishing and consuming market events, telemetry, and rules."""

    @property
    def supports_live_telemetry(self) -> bool:
        """Whether this bus transport distributes live exchange latency/health telemetry."""
        return False

    @property
    def supports_live_wallet_metadata(self) -> bool:
        """Whether this bus transport distributes live exchange wallet statuses."""
        return False

    @abstractmethod
    async def publish_quote(
        self,
        quote: Quote,
        *,
        orderbook: OrderBookSnapshot | None = None,
    ) -> None:
        """Publish a normalized quote event (and optional L2 orderbook) onto the bus."""

    @abstractmethod
    def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
        """Yield Quote events asynchronously from the message bus stream."""

    async def subscribe_market_events(
        self,
        start_id: str = "$",
    ) -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
        """Yield `(Quote, OrderBookSnapshot?)` pairs; defaults to wrapping `subscribe_quotes`."""
        async for quote in self.subscribe_quotes(start_id=start_id):
            yield quote, None

    async def fetch_latest_market_events(
        self,
        count: int = 500,
    ) -> tuple[list[tuple[Quote, OrderBookSnapshot | None]], str | None]:
        """Fetch latest cached `(Quote, OrderBookSnapshot?)` events and resume cursor."""
        quotes, cursor = await self.fetch_latest_quotes(count=count)
        return [(q, None) for q in quotes], cursor

    async def fetch_latest_quotes(
        self,
        count: int = 500,
    ) -> tuple[list[Quote], str | None]:
        """Fetch latest cached Quotes and resume cursor."""
        return [], None

    async def publish_exchange_telemetry(self, telemetry: ExchangeTelemetry) -> None:
        """Publish live exchange telemetry onto the bus."""
        return None

    async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
        """Fetch latest per-exchange telemetry from the bus."""
        return {}

    async def publish_exchange_rules(self, rules: Sequence[SymbolTradingRules]) -> None:
        """Publish exchange symbol trading filters onto the bus."""
        return None

    async def fetch_exchange_rules(self) -> list[SymbolTradingRules]:
        """Fetch latest symbol trading filters from the bus."""
        return []

    async def publish_wallet_statuses(self, statuses: Sequence[CoinTransferRules]) -> None:
        """Publish exchange wallet deposit/withdrawal statuses onto the bus."""
        return None

    async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
        """Fetch latest exchange wallet deposit/withdrawal statuses from the bus."""
        return []

    async def clear_stream(self) -> int:
        """Clear queued market events from the bus stream."""
        return 0

    async def close(self) -> None:
        """Gracefully close bus transport connections."""
        return None


class OrderBookFillModel(ABC):
    """Port for simulating volume-dependent top-of-book and L2 order book execution."""

    @abstractmethod
    def simulate_fill(
        self,
        side: Side | str,
        quote: Quote,
        target_base_volume: Decimal,
        *,
        limit_price: Decimal | None = None,
        update_rate: Decimal | None = None,
    ) -> FillSimulation:
        """Simulate filling `target_base_volume` on `side` using top-of-book `quote`."""

    def simulate_fill_from_book(
        self,
        side: Side | str,
        orderbook: OrderBookSnapshot,
        target_base_volume: Decimal,
        *,
        limit_price: Decimal | None = None,
        update_rate: Decimal | None = None,
    ) -> FillSimulation:
        """Simulate filling `target_base_volume` across L2 levels (defaults to BBO fallback)."""
        parsed_side = Side.parse(side)
        if not orderbook.bids or not orderbook.asks:
            return FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=f"Empty L2 {parsed_side.value} book for {orderbook.exchange} {orderbook.symbol}.",
            )
        synthetic_quote = Quote(
            exchange=orderbook.exchange,
            symbol=orderbook.symbol,
            bid_price=orderbook.bids[0][0],
            bid_volume=orderbook.bids[0][1],
            ask_price=orderbook.asks[0][0],
            ask_volume=orderbook.asks[0][1],
            timestamp_ms=orderbook.timestamp_ms,
        )
        return self.simulate_fill(
            parsed_side,
            synthetic_quote,
            target_base_volume,
            limit_price=limit_price,
            update_rate=update_rate,
        )

    def update_parameters(
        self,
        *,
        top_of_book_liquidity_ratio: Decimal | None = None,
        min_top_of_book_liquidity_ratio: Decimal | None = None,
        queue_haircut_rate_scale: Decimal | None = None,
    ) -> None:
        """Update fill model parameters during configuration reload."""
        return None


class ExecutionEngine(ABC):
    """Arbitrage execution port (Shadow Mode / Paper Trading in v0.1)."""

    @property
    def supports_deferred_unwind(self) -> bool:
        """Whether this engine supports non-blocking deferred one-leg unwinds."""
        return False

    @abstractmethod
    async def execute_arbitrage(
        self,
        signal: TradeSignal,
        *,
        buy_quote: Quote | None = None,
        sell_quote: Quote | None = None,
        buy_book: OrderBookSnapshot | None = None,
        sell_book: OrderBookSnapshot | None = None,
        submitted_buy_price: Decimal | None = None,
        submitted_sell_price: Decimal | None = None,
        now_ms: int | None = None,
        update_rate: Decimal | None = None,
    ) -> ExecutionResult:
        """Execute a trade signal and return the resulting ExecutionResult."""

    async def execute_primary_legs(
        self,
        signal: TradeSignal,
        *,
        buy_quote: Quote | None = None,
        sell_quote: Quote | None = None,
        buy_book: OrderBookSnapshot | None = None,
        sell_book: OrderBookSnapshot | None = None,
        submitted_buy_price: Decimal | None = None,
        submitted_sell_price: Decimal | None = None,
        now_ms: int | None = None,
        defer_one_leg_unwind: bool = False,
        update_rate: Decimal | None = None,
    ) -> ExecutionResult | DeferredUnwindContext:
        """Execute primary legs, returning an ExecutionResult or a DeferredUnwindContext."""
        return await self.execute_arbitrage(
            signal,
            buy_quote=buy_quote,
            sell_quote=sell_quote,
            buy_book=buy_book,
            sell_book=sell_book,
            submitted_buy_price=submitted_buy_price,
            submitted_sell_price=submitted_sell_price,
            now_ms=now_ms,
            update_rate=update_rate,
        )

    def complete_deferred_unwind(
        self,
        ctx: DeferredUnwindContext,
        *,
        unwind_quote: Quote | None = None,
        unwind_book: OrderBookSnapshot | None = None,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> tuple[ExecutionResult, Decimal]:
        """Complete a previously deferred one-leg market unwind."""
        raise NotImplementedError("Deferred unwind is not supported by this ExecutionEngine.")

    def get_balances_snapshot(self) -> PortfolioBalancesSnapshot | None:
        """Return an immutable snapshot of per-exchange wallet balances, if tracked."""
        return None

    def compute_portfolio_valuation(
        self,
        market_snapshot: MarketSnapshot,
        *,
        max_quote_age_ms: int | None = None,
        now_ms: int,
    ) -> PortfolioValuation | None:
        """Compute exact Decimal Mark-to-Market equity from immutable snapshots."""
        return None

    def process_pending_transfers(self, now_ms: int) -> int:
        """Settle any elapsed in-transit rebalance transfers; return count settled."""
        return 0

    def pop_settled_rebalance_fees(self) -> list[SettledRebalanceFee]:
        """Drain newly settled rebalance fees in USDT for accounting."""
        return []

    def reset_balances(self) -> None:
        """Reset virtual wallets and pending transfer state."""
        return None

    def apply_config(
        self,
        config: AppConfig,
        *,
        require_open_transfers: bool,
        require_known_wallets: bool,
    ) -> None:
        """Update execution engine parameters after configuration reload."""
        return None


class TradeRepository(ABC):
    """Persistence port for storing and querying trades, rebalance fees, and MTM snapshots."""

    async def initialize(self) -> None:
        """Initialize storage schema and underlying connections."""
        return None

    async def close(self) -> None:
        """Gracefully close repository connections."""
        return None

    @abstractmethod
    async def save_trade(self, result: ExecutionResult) -> None:
        """Persist a single execution result asynchronously."""

    @abstractmethod
    async def get_recent_trades(
        self,
        limit: int,
        *,
        status: ExecutionStatus | None = None,
    ) -> list[ExecutionResult]:
        """Retrieve up to `limit` most recent execution results, optionally filtered by status."""

    async def save_rebalance_fee(self, fee: SettledRebalanceFee) -> None:
        """Persist a settled rebalance transfer fee in USDT."""
        return None

    async def save_portfolio_snapshot(self, snapshot: PortfolioSnapshot) -> None:
        """Persist a Mark-to-Market portfolio valuation snapshot."""
        return None

    async def get_latest_portfolio_snapshot(self) -> PortfolioSnapshot | None:
        """Retrieve the most recent Mark-to-Market portfolio snapshot, if any."""
        return None

    async def get_profit_summary(self) -> ProfitSummary:
        """Aggregate exact Decimal profit and fee totals."""
        return ProfitSummary(
            total_trades=0,
            successful_trades=0,
            failed_trades=0,
            total_net_pnl_usdt=ZERO,
            total_fees_usdt=ZERO,
            total_gross_pnl_usdt=ZERO,
            pnl_by_pair={},
        )

    async def reset_trades(self) -> int:
        """Delete all persisted trades, rebalance fees, and MTM snapshots."""
        return 0
