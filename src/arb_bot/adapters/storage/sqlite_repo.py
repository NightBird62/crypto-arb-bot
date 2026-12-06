"""Async SQLite adapter implementing the TradeRepository port."""

import asyncio
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from types import TracebackType

import aiosqlite
from loguru import logger

from arb_bot.core.interfaces import TradeRepository
from arb_bot.core.models import ExecutionResult

ZERO = Decimal("0")


@dataclass(frozen=True)
class PortfolioSnapshot:
    """Exact Decimal Mark-to-Market portfolio valuation snapshot."""

    timestamp_ms: int
    total_equity_usdt: Decimal
    initial_equity_usdt: Decimal
    realized_arb_pnl_usdt: Decimal
    rebalance_fees_usdt: Decimal
    unrealized_inventory_pnl_usdt: Decimal


@dataclass(frozen=True)
class ProfitSummary:
    """Exact Decimal profit and fee summary aggregated from persisted trades."""

    total_trades: int
    successful_trades: int
    failed_trades: int
    total_net_pnl_usdt: Decimal
    total_fees_usdt: Decimal
    total_gross_pnl_usdt: Decimal
    pnl_by_pair: dict[str, Decimal]
    realized_arb_pnl_usdt: Decimal = ZERO
    rebalance_fees_usdt: Decimal = ZERO
    latest_snapshot: PortfolioSnapshot | None = None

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

CREATE_REBALANCE_FEES_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS rebalance_fees (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_ms INTEGER NOT NULL,
    asset TEXT NOT NULL,
    from_exchange TEXT NOT NULL,
    to_exchange TEXT NOT NULL,
    fee_amount TEXT NOT NULL,
    fee_usdt TEXT NOT NULL
);
"""

CREATE_PORTFOLIO_SNAPSHOTS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS portfolio_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_ms INTEGER NOT NULL,
    total_equity_usdt TEXT NOT NULL,
    initial_equity_usdt TEXT NOT NULL,
    realized_arb_pnl_usdt TEXT NOT NULL,
    rebalance_fees_usdt TEXT NOT NULL,
    unrealized_inventory_pnl_usdt TEXT NOT NULL
);
"""

INSERT_PORTFOLIO_SNAPSHOT_SQL = """
INSERT INTO portfolio_snapshots (
    timestamp_ms,
    total_equity_usdt,
    initial_equity_usdt,
    realized_arb_pnl_usdt,
    rebalance_fees_usdt,
    unrealized_inventory_pnl_usdt
) VALUES (?, ?, ?, ?, ?, ?);
"""

SELECT_LATEST_PORTFOLIO_SNAPSHOT_SQL = """
SELECT
    timestamp_ms,
    total_equity_usdt,
    initial_equity_usdt,
    realized_arb_pnl_usdt,
    rebalance_fees_usdt,
    unrealized_inventory_pnl_usdt
FROM portfolio_snapshots
ORDER BY timestamp_ms DESC, id DESC
LIMIT 1;
"""

INSERT_REBALANCE_FEE_SQL = """
INSERT INTO rebalance_fees (
    timestamp_ms,
    asset,
    from_exchange,
    to_exchange,
    fee_amount,
    fee_usdt
) VALUES (?, ?, ?, ?, ?, ?);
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
            await self._conn.execute("PRAGMA busy_timeout=5000;")
            if self._db_path_str != ":memory:":
                await self._conn.execute("PRAGMA journal_mode=WAL;")
            await self._conn.execute(CREATE_TRADES_TABLE_SQL)
            await self._conn.execute(CREATE_REBALANCE_FEES_TABLE_SQL)
            await self._conn.execute(CREATE_PORTFOLIO_SNAPSHOTS_TABLE_SQL)
            await self._conn.commit()
            logger.info("Initialized SQLite trade repository at {}", self._db_path_str)

    async def _ensure_connection(self) -> aiosqlite.Connection:
        """Guarantee that the database schema and connection are initialized."""
        if self._conn is None:
            await self.initialize()
        if self._conn is None:
            raise RuntimeError("SQLite connection failed to initialize.")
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

    async def save_rebalance_fee(
        self,
        *,
        timestamp_ms: int,
        asset: str,
        from_exchange: str,
        to_exchange: str,
        fee_amount: Decimal,
        fee_usdt: Decimal,
    ) -> None:
        """Persist a settled rebalance transfer fee in USDT for accurate net P&L."""
        conn = await self._ensure_connection()
        await conn.execute(
            INSERT_REBALANCE_FEE_SQL,
            (
                timestamp_ms,
                asset,
                from_exchange,
                to_exchange,
                str(fee_amount),
                str(fee_usdt),
            ),
        )
        await conn.commit()

    async def save_portfolio_snapshot(self, snapshot: PortfolioSnapshot) -> None:
        """Persist a Mark-to-Market portfolio valuation snapshot with all Decimals as TEXT."""
        conn = await self._ensure_connection()
        await conn.execute(
            INSERT_PORTFOLIO_SNAPSHOT_SQL,
            (
                snapshot.timestamp_ms,
                str(snapshot.total_equity_usdt),
                str(snapshot.initial_equity_usdt),
                str(snapshot.realized_arb_pnl_usdt),
                str(snapshot.rebalance_fees_usdt),
                str(snapshot.unrealized_inventory_pnl_usdt),
            ),
        )
        await conn.commit()

    async def get_latest_portfolio_snapshot(self) -> PortfolioSnapshot | None:
        """Retrieve the most recent Mark-to-Market portfolio snapshot, if any."""
        conn = await self._ensure_connection()
        async with conn.execute(SELECT_LATEST_PORTFOLIO_SNAPSHOT_SQL) as cursor:
            row = await cursor.fetchone()
        if row is None:
            return None
        return PortfolioSnapshot(
            timestamp_ms=int(row[0]),
            total_equity_usdt=Decimal(str(row[1])),
            initial_equity_usdt=Decimal(str(row[2])),
            realized_arb_pnl_usdt=Decimal(str(row[3])),
            rebalance_fees_usdt=Decimal(str(row[4])),
            unrealized_inventory_pnl_usdt=Decimal(str(row[5])),
        )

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

    async def get_profit_summary(self) -> ProfitSummary:
        """Aggregate exact Decimal profit and fee totals from the `trades` table."""
        conn = await self._ensure_connection()
        async with conn.execute(
            "SELECT pair, net_pnl_usdt, fees_total_usdt, success FROM trades;"
        ) as cursor:
            rows = await cursor.fetchall()

        total_trades = 0
        successful_trades = 0
        failed_trades = 0
        total_net = ZERO
        total_fees = ZERO
        pnl_by_pair: dict[str, Decimal] = {}

        for row in rows:
            total_trades += 1
            pair = str(row[0])
            net_pnl = Decimal(str(row[1]))
            fees = Decimal(str(row[2]))
            is_success = bool(row[3])
            if is_success:
                successful_trades += 1
                total_net += net_pnl
                total_fees += fees
                pnl_by_pair[pair] = pnl_by_pair.get(pair, ZERO) + net_pnl
            else:
                failed_trades += 1

        async with conn.execute("SELECT fee_usdt FROM rebalance_fees;") as cursor:
            rebalance_rows = await cursor.fetchall()

        rebalance_fees_usdt = ZERO
        for row in rebalance_rows:
            rebalance_fees_usdt += Decimal(str(row[0]))

        realized_arb_pnl_usdt = total_net
        total_gross = total_net + total_fees
        total_fees += rebalance_fees_usdt
        total_net -= rebalance_fees_usdt
        latest_snapshot = await self.get_latest_portfolio_snapshot()

        return ProfitSummary(
            total_trades=total_trades,
            successful_trades=successful_trades,
            failed_trades=failed_trades,
            total_net_pnl_usdt=total_net,
            total_fees_usdt=total_fees,
            total_gross_pnl_usdt=total_gross,
            pnl_by_pair=pnl_by_pair,
            realized_arb_pnl_usdt=realized_arb_pnl_usdt,
            rebalance_fees_usdt=rebalance_fees_usdt,
            latest_snapshot=latest_snapshot,
        )

    async def reset_trades(self) -> int:
        """Delete all persisted trades, rebalance fees, and MTM snapshots from SQLite."""
        conn = await self._ensure_connection()
        async with conn.execute("DELETE FROM trades;") as cursor:
            deleted_count = cursor.rowcount if cursor.rowcount is not None and cursor.rowcount >= 0 else 0
        await conn.execute("DELETE FROM rebalance_fees;")
        await conn.execute("DELETE FROM portfolio_snapshots;")
        await conn.commit()
        if self._db_path_str != ":memory:":
            await conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        logger.info("Reset SQLite trade history (deleted {} records)", deleted_count)
        return deleted_count

    async def close(self) -> None:
        """Gracefully close the underlying aiosqlite connection."""
        async with self._init_lock:
            if self._conn is not None:
                if self._db_path_str != ":memory:":
                    try:
                        await self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                    except Exception as exc:
                        logger.debug("SQLite WAL checkpoint skipped during close: {}", exc)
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
