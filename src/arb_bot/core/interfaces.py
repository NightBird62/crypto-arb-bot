"""Domain port interfaces (Hexagonal Architecture)."""

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator

from arb_bot.core.models import ExecutionResult, Quote, TradeSignal


class ExchangeFeed(ABC):
    """Inbound market data port for streaming normalized exchange quotes."""

    @abstractmethod
    async def connect(self) -> None:
        """Establish connection to the exchange market data feed."""

    @abstractmethod
    async def disconnect(self) -> None:
        """Gracefully close connection to the exchange market data feed."""

    @abstractmethod
    def stream_quotes(self) -> AsyncIterator[Quote]:
        """Yield normalized Quote events asynchronously as they arrive."""


class MessageBus(ABC):
    """Event bus port for publishing and consuming market quotes."""

    @abstractmethod
    async def publish_quote(self, quote: Quote) -> None:
        """Publish a normalized quote event onto the message bus."""

    @abstractmethod
    def subscribe_quotes(self) -> AsyncIterator[Quote]:
        """Yield Quote events asynchronously from the message bus stream."""


class ExecutionEngine(ABC):
    """Arbitrage execution port (Shadow Mode / Paper Trading in v0.1)."""

    @abstractmethod
    async def execute_arbitrage(self, signal: TradeSignal) -> ExecutionResult:
        """Simulate execution of a trade signal and return the execution result."""


class TradeRepository(ABC):
    """Persistence port for storing and querying execution results."""

    @abstractmethod
    async def save_trade(self, result: ExecutionResult) -> None:
        """Persist a single execution result asynchronously."""

    @abstractmethod
    async def get_recent_trades(self, limit: int) -> list[ExecutionResult]:
        """Retrieve up to `limit` most recent execution results."""
