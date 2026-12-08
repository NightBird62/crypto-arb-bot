"""Async SQLite adapter implementing the TradeRepository port."""

import asyncio
from decimal import Decimal
from pathlib import Path
from types import TracebackType

import aiosqlite
from loguru import logger

from arb_bot.core.errors import ExecutionErrorCode
from arb_bot.core.interfaces import TradeRepository
from arb_bot.core.models import ExecutionResult, PortfolioSnapshot, ProfitSummary
from arb_bot.core.portfolio import SettledRebalanceFee
from arb_bot.core.types import ZERO, ExchangeId, ExecutionStatus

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
    status TEXT NOT NULL DEFAULT 'full_arbitrage',
    error_code TEXT,
    error_message TEXT
);
"""

CREATE_TRADES_STATUS_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_trades_status ON trades (status);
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
    status,
    error_code,
    error_message
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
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
    status,
    error_code,
    error_message
FROM trades
ORDER BY timestamp_ms DESC, rowid DESC
LIMIT ?;
"""


class SqliteRepository(TradeRepository):
    """Asynchronous SQLite persistence repository storing Decimal fields as TEXT."""

    def __init__(self, db_path: str | Path = "data/trades.db") -> None:
        self._db_path_str = str(db_path)
        self._conn: aiosqlite.Connection | None = None
        self._init_lock = asyncio.Lock()

    @staticmethod
    def _resolve_row_status(
        raw_status: object,
        is_success: bool,
        error_message: str | None,
    ) -> ExecutionStatus:
        """Resolve stored or legacy row columns into canonical ExecutionStatus."""
        msg = error_message or ""
        if raw_status is not None:
            normalized = str(raw_status).strip().lower()
            if normalized in (
                ExecutionStatus.FULL_ARBITRAGE.value,
                ExecutionStatus.ONE_LEG_UNWOUND.value,
                ExecutionStatus.ONE_LEG_FAILED.value,
                ExecutionStatus.REJECTED_PRE_TRADE.value,
            ):
                return ExecutionStatus(normalized)
            if normalized == "unwound":
                return ExecutionStatus.ONE_LEG_UNWOUND
            if normalized in ("rejected", "deferred"):
                return ExecutionStatus.REJECTED_PRE_TRADE
            if normalized == "filled":
                if msg.startswith("One-leg unwind FAILED"):
                    return ExecutionStatus.ONE_LEG_FAILED
                if msg.startswith("One-leg market unwind"):
                    return ExecutionStatus.ONE_LEG_UNWOUND
                return (
                    ExecutionStatus.FULL_ARBITRAGE
                    if is_success
                    else ExecutionStatus.REJECTED_PRE_TRADE
                )

        if msg.startswith("One-leg unwind FAILED"):
            return ExecutionStatus.ONE_LEG_FAILED
        if msg.startswith("One-leg market unwind"):
            return ExecutionStatus.ONE_LEG_UNWOUND
        return (
            ExecutionStatus.FULL_ARBITRAGE
            if is_success
            else ExecutionStatus.REJECTED_PRE_TRADE
        )

    async def _migrate_trades_columns(self, conn: aiosqlite.Connection) -> None:
        """Ensure `status`, `error_code`, index, and normalized legacy statuses exist."""
        async with conn.execute("PRAGMA table_info(trades);") as cursor:
            cols = {str(row[1]) for row in await cursor.fetchall()}
        if "status" not in cols:
            await conn.execute(
                "ALTER TABLE trades ADD COLUMN status TEXT NOT NULL DEFAULT 'full_arbitrage';"
            )
        if "error_code" not in cols:
            await conn.execute("ALTER TABLE trades ADD COLUMN error_code TEXT;")

        await conn.execute(
            """
            UPDATE trades
            SET
                status = 'one_leg_failed',
                success = 0,
                error_code = COALESCE(error_code, 'one_leg_unwind_failed')
            WHERE COALESCE(error_message, '') LIKE 'One-leg unwind FAILED%'
              AND (status != 'one_leg_failed' OR success != 0 OR error_code IS NULL);
            """
        )
        await conn.execute(
            """
            UPDATE trades
            SET
                status = 'one_leg_unwound',
                success = 0,
                error_code = COALESCE(error_code, 'one_leg_market_unwind')
            WHERE (
                LOWER(TRIM(status)) = 'unwound'
                OR COALESCE(error_message, '') LIKE 'One-leg market unwind%'
            )
              AND COALESCE(error_message, '') NOT LIKE 'One-leg unwind FAILED%'
              AND (status != 'one_leg_unwound' OR success != 0 OR error_code IS NULL);
            """
        )
        await conn.execute(
            """
            UPDATE trades
            SET
                status = 'rejected_pre_trade',
                success = 0
            WHERE (
                LOWER(TRIM(status)) IN ('rejected', 'deferred')
                OR (success = 0 AND LOWER(TRIM(status)) IN ('filled', 'full_arbitrage'))
            )
              AND (status != 'rejected_pre_trade' OR success != 0);
            """
        )
        await conn.execute(
            """
            UPDATE trades
            SET status = 'full_arbitrage'
            WHERE LOWER(TRIM(status)) = 'filled';
            """
        )
        await conn.execute(CREATE_TRADES_STATUS_INDEX_SQL)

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
            await self._migrate_trades_columns(self._conn)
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

    async def save_trade(self, result: ExecutionResult) -> None:
        """Persist a single ExecutionResult with all Decimal values serialized as TEXT."""
        conn = await self._ensure_connection()
        await conn.execute(
            INSERT_TRADE_SQL,
            (
                result.signal_id,
                result.timestamp_ms,
                result.pair,
                result.buy_exchange.value,
                result.sell_exchange.value,
                str(result.executed_buy_price),
                str(result.executed_sell_price),
                str(result.volume),
                str(result.net_pnl_usdt),
                str(result.fees_total_usdt),
                1 if result.success else 0,
                result.status.value,
                result.error_code.value if result.error_code is not None else None,
                result.error_message,
            ),
        )
        await conn.commit()

    async def save_rebalance_fee(self, fee: SettledRebalanceFee) -> None:
        """Persist a settled rebalance transfer fee in USDT for accurate net P&L."""
        conn = await self._ensure_connection()
        await conn.execute(
            INSERT_REBALANCE_FEE_SQL,
            (
                fee.timestamp_ms,
                fee.asset,
                fee.from_exchange.value,
                fee.to_exchange.value,
                str(fee.fee_amount),
                str(fee.fee_usdt),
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
            is_success = bool(row[10])
            err_msg = str(row[13]) if row[13] is not None else None
            status = self._resolve_row_status(row[11], is_success, err_msg)
            raw_code = row[12]
            err_code = ExecutionErrorCode(str(raw_code)) if raw_code is not None else None
            results.append(
                ExecutionResult(
                    signal_id=str(row[0]),
                    timestamp_ms=int(row[1]),
                    pair=str(row[2]),
                    buy_exchange=ExchangeId.parse(str(row[3])),
                    sell_exchange=ExchangeId.parse(str(row[4])),
                    executed_buy_price=Decimal(str(row[5])),
                    executed_sell_price=Decimal(str(row[6])),
                    volume=Decimal(str(row[7])),
                    net_pnl_usdt=Decimal(str(row[8])),
                    fees_total_usdt=Decimal(str(row[9])),
                    status=status,
                    error_code=err_code,
                    error_message=err_msg,
                )
            )
        return results

    async def get_profit_summary(self) -> ProfitSummary:
        """Aggregate exact Decimal profit, fee, and status totals from the `trades` table."""
        conn = await self._ensure_connection()
        async with conn.execute(
            "SELECT pair, net_pnl_usdt, fees_total_usdt, success, status, error_message FROM trades;"
        ) as cursor:
            rows = await cursor.fetchall()

        total_trades = 0
        status_counts: dict[ExecutionStatus, int] = {s: 0 for s in ExecutionStatus}
        pnl_by_status: dict[ExecutionStatus, Decimal] = {s: ZERO for s in ExecutionStatus}
        total_net = ZERO
        total_fees = ZERO
        pnl_by_pair: dict[str, Decimal] = {}

        for row in rows:
            total_trades += 1
            pair = str(row[0])
            net_pnl = Decimal(str(row[1]))
            fees = Decimal(str(row[2]))
            is_success = bool(row[3])
            err_msg = str(row[5]) if row[5] is not None else None
            status = self._resolve_row_status(row[4], is_success, err_msg)
            status_counts[status] += 1
            if status.is_executed:
                total_net += net_pnl
                total_fees += fees
                pnl_by_pair[pair] = pnl_by_pair.get(pair, ZERO) + net_pnl
                pnl_by_status[status] += net_pnl

        full_arbitrage_trades = status_counts[ExecutionStatus.FULL_ARBITRAGE]
        one_leg_unwound_trades = status_counts[ExecutionStatus.ONE_LEG_UNWOUND]
        one_leg_failed_trades = status_counts[ExecutionStatus.ONE_LEG_FAILED]
        rejected_pre_trade_trades = status_counts[ExecutionStatus.REJECTED_PRE_TRADE]
        successful_trades = full_arbitrage_trades
        failed_trades = total_trades - successful_trades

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
            full_arbitrage_trades=full_arbitrage_trades,
            one_leg_unwound_trades=one_leg_unwound_trades,
            one_leg_failed_trades=one_leg_failed_trades,
            rejected_pre_trade_trades=rejected_pre_trade_trades,
            pnl_by_status=pnl_by_status,
        )

    async def reset_trades(self) -> int:
        """Delete all persisted trades, rebalance fees, and MTM snapshots from SQLite."""
        conn = await self._ensure_connection()
        async with conn.execute("DELETE FROM trades;") as cursor:
            deleted_count = (
                cursor.rowcount if cursor.rowcount is not None and cursor.rowcount >= 0 else 0
            )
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
                    except aiosqlite.Error as exc:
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
