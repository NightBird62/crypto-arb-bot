"""Async SQLite adapter implementing the TradeRepository port."""

import asyncio
from decimal import Decimal
from pathlib import Path
from types import TracebackType

import aiosqlite
from loguru import logger

from arb_bot.core.interfaces import TradeRepository
from arb_bot.core.models import ExecutionResult

CREATE_TRADES_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS trades (
    id TEXT PRIMARY KEY,
    timestamp_ms INTEGER NOT NULL,
    pair TEXT NOT NULL,
    buy_exchange TEXT NOT NULL,
    sell_exchange TEXT NOT NULL,
    buy_price TEXT NOT NULL,
    sell_price TEXT NOT NULL,
    volume TEXT NOT NULL,
    net_pnl_usdt TEXT NOT NULL,
    fees_total_usdt TEXT NOT NULL,
    success INTEGER NOT NULL,
    error_message TEXT
);
"""

INSERT_TRADE_SQL = """
INSERT INTO trades (
    id,
    timestamp_ms,
    pair,
    buy_exchange,
    sell_exchange,
    buy_price,
    sell_price,
    volume,
    net_pnl_usdt,
    fees_total_usdt,
    success,
    error_message
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
"""

SELECT_RECENT_TRADES_SQL = """
SELECT
    id,
    timestamp_ms,
    pair,
    buy_exchange,
    sell_exchange,
    buy_price,
    sell_price,
    volume,
    net_pnl_usdt,
    fees_total_usdt,
    success,
    error_message
FROM trades
ORDER BY timestamp_ms DESC, rowid DESC
LIMIT ?;
"""


def _extract_pair_from_signal_id(signal_id: str) -> str:
    """Extract normalized trading pair from `<PAIR>:<UUID>` signal_id if present."""
    if ":" in signal_id:
        prefix = signal_id.split(":", maxsplit=1)[0].strip()
        if "/" in prefix and len(prefix) >= 3:
            return prefix
    return "UNKNOWN"


class SqliteRepository(TradeRepository):
    """Asynchronous SQLite persistence repository storing Decimal fields as TEXT."""

    def __init__(self, db_path: str | Path = "data/trades.db") -> None:
        self._db_path_str = str(db_path)
        self._conn: aiosqlite.Connection | None = None
        self._init_lock = asyncio.Lock()

    async def initialize(self) -> None:
        """Open the async SQLite connection and initialize the `trades` schema."""
        async with self._init_lock:
            if self._conn is not None:
                return

            if self._db_path_str != ":memory:":
                db_file = Path(self._db_path_str)
                await asyncio.to_thread(db_file.parent.mkdir, parents=True, exist_ok=True)

            self._conn = await aiosqlite.connect(self._db_path_str)
            if self._db_path_str != ":memory:":
                await self._conn.execute("PRAGMA journal_mode=WAL;")
            await self._conn.execute(CREATE_TRADES_TABLE_SQL)
            await self._conn.commit()
            logger.info("Initialized SQLite trade repository at {}", self._db_path_str)

    async def _ensure_connection(self) -> aiosqlite.Connection:
        """Guarantee that the database schema and connection are initialized."""
        if self._conn is None:
            await self.initialize()
        assert self._conn is not None
        return self._conn

    async def save_trade(
        self,
        result: ExecutionResult,
        pair: str | None = None,
    ) -> None:
        """Persist a single ExecutionResult with all Decimal values serialized as TEXT."""
        conn = await self._ensure_connection()
        resolved_pair = pair if pair is not None else _extract_pair_from_signal_id(result.signal_id)

        await conn.execute(
            INSERT_TRADE_SQL,
            (
                result.signal_id,
                result.timestamp_ms,
                resolved_pair,
                result.buy_exchange,
                result.sell_exchange,
                str(result.executed_buy_price),
                str(result.executed_sell_price),
                str(result.volume),
                str(result.net_pnl_usdt),
                str(result.fees_total_usdt),
                1 if result.success else 0,
                result.error_message,
            ),
        )
        await conn.commit()

    async def get_recent_trades(self, limit: int) -> list[ExecutionResult]:
        """Retrieve up to `limit` most recent execution results with exact Decimals."""
        if limit <= 0:
            return []

        conn = await self._ensure_connection()
        async with conn.execute(SELECT_RECENT_TRADES_SQL, (limit,)) as cursor:
            rows = await cursor.fetchall()

        results: list[ExecutionResult] = []
        for row in rows:
            results.append(
                ExecutionResult(
                    signal_id=str(row[0]),
                    timestamp_ms=int(row[1]),
                    buy_exchange=str(row[3]),
                    sell_exchange=str(row[4]),
                    executed_buy_price=Decimal(str(row[5])),
                    executed_sell_price=Decimal(str(row[6])),
                    volume=Decimal(str(row[7])),
                    net_pnl_usdt=Decimal(str(row[8])),
                    fees_total_usdt=Decimal(str(row[9])),
                    success=bool(row[10]),
                    error_message=str(row[11]) if row[11] is not None else None,
                )
            )
        return results

    async def close(self) -> None:
        """Gracefully close the underlying aiosqlite connection."""
        async with self._init_lock:
            if self._conn is not None:
                await self._conn.close()
                self._conn = None
                logger.info("Closed SQLite trade repository ({})", self._db_path_str)

    async def __aenter__(self) -> "SqliteRepository":
        await self.initialize()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.close()
