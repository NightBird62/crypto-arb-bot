"""Async SQLite adapter implementing the TradeRepository port."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from types import TracebackType
from typing import Self

import aiosqlite
from loguru import logger

from arb_bot.core.errors import ExecutionErrorCode, RepositoryError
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

SELECT_RECENT_TRADES_BY_STATUS_SQL = """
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
WHERE status = ?
ORDER BY timestamp_ms DESC, rowid DESC
LIMIT ?;
"""


_SUMMARY_FETCH_BATCH_SIZE = 500


@dataclass(slots=True)
class _ProfitSummaryCache:
    """Incremental exact-Decimal profit/status accumulator invalidated via PRAGMA data_version."""

    data_version: int
    total_trades: int = 0
    status_counts: dict[ExecutionStatus, int] = field(
        default_factory=lambda: {s: 0 for s in ExecutionStatus}
    )
    pnl_by_status: dict[ExecutionStatus, Decimal] = field(
        default_factory=lambda: {s: ZERO for s in ExecutionStatus}
    )
    pnl_by_pair: dict[str, Decimal] = field(default_factory=dict)
    realized_arb_pnl_usdt: Decimal = ZERO
    trade_fees_usdt: Decimal = ZERO
    rebalance_fees_usdt: Decimal = ZERO
    latest_snapshot: PortfolioSnapshot | None = None


class SqliteRepository(TradeRepository):
    """Asynchronous SQLite persistence repository storing Decimal fields as TEXT."""

    SCHEMA_VERSION = 2

    def __init__(self, db_path: str | Path = "data/trades.db") -> None:
        self._db_path_str = str(db_path)
        self._conn: aiosqlite.Connection | None = None
        self._init_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._summary_cache: _ProfitSummaryCache | None = None

    @contextmanager
    def _wrap_sqlite_error(self, operation: str) -> Iterator[None]:
        try:
            yield
        except aiosqlite.Error as exc:
            raise RepositoryError(f"SQLite {operation} failed: {exc}") from exc

    @staticmethod
    async def _read_data_version(conn: aiosqlite.Connection) -> int:
        async with conn.execute("PRAGMA data_version;") as cursor:
            row = await cursor.fetchone()
        return int(row[0]) if row is not None else 0

    @staticmethod
    def _apply_trade_to_cache(
        cache: _ProfitSummaryCache,
        *,
        pair: str,
        net_pnl: Decimal,
        fees: Decimal,
        status: ExecutionStatus,
    ) -> None:
        cache.total_trades += 1
        cache.status_counts[status] += 1
        if status.is_executed:
            cache.realized_arb_pnl_usdt += net_pnl
            cache.trade_fees_usdt += fees
            cache.pnl_by_pair[pair] = cache.pnl_by_pair.get(pair, ZERO) + net_pnl
            cache.pnl_by_status[status] += net_pnl

    @staticmethod
    def _build_profit_summary(cache: _ProfitSummaryCache) -> ProfitSummary:
        full_arbitrage_trades = cache.status_counts[ExecutionStatus.FULL_ARBITRAGE]
        one_leg_unwound_trades = cache.status_counts[ExecutionStatus.ONE_LEG_UNWOUND]
        one_leg_failed_trades = cache.status_counts[ExecutionStatus.ONE_LEG_FAILED]
        rejected_pre_trade_trades = cache.status_counts[ExecutionStatus.REJECTED_PRE_TRADE]
        total_trades = cache.total_trades
        successful_trades = full_arbitrage_trades
        failed_trades = total_trades - successful_trades
        total_gross = cache.realized_arb_pnl_usdt + cache.trade_fees_usdt
        total_fees = cache.trade_fees_usdt + cache.rebalance_fees_usdt
        total_net = cache.realized_arb_pnl_usdt - cache.rebalance_fees_usdt
        return ProfitSummary(
            total_trades=total_trades,
            successful_trades=successful_trades,
            failed_trades=failed_trades,
            total_net_pnl_usdt=total_net,
            total_fees_usdt=total_fees,
            total_gross_pnl_usdt=total_gross,
            pnl_by_pair=dict(cache.pnl_by_pair),
            realized_arb_pnl_usdt=cache.realized_arb_pnl_usdt,
            rebalance_fees_usdt=cache.rebalance_fees_usdt,
            latest_snapshot=cache.latest_snapshot,
            full_arbitrage_trades=full_arbitrage_trades,
            one_leg_unwound_trades=one_leg_unwound_trades,
            one_leg_failed_trades=one_leg_failed_trades,
            rejected_pre_trade_trades=rejected_pre_trade_trades,
            pnl_by_status=dict(cache.pnl_by_status),
        )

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
            cols = {str(row["name"]) for row in await cursor.fetchall()}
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

            conn: aiosqlite.Connection | None = None
            initialized = False
            try:
                with self._wrap_sqlite_error("initialize"):
                    conn = await aiosqlite.connect(self._db_path_str)
                    conn.row_factory = aiosqlite.Row
                    await conn.execute("PRAGMA busy_timeout=5000;")
                    if self._db_path_str != ":memory:":
                        await conn.execute("PRAGMA journal_mode=WAL;")
                    await conn.execute(CREATE_TRADES_TABLE_SQL)
                    async with conn.execute("PRAGMA user_version;") as cursor:
                        ver_row = await cursor.fetchone()
                        user_version = int(ver_row[0]) if ver_row is not None else 0
                    if user_version < self.SCHEMA_VERSION:
                        await self._migrate_trades_columns(conn)
                        await conn.execute(f"PRAGMA user_version = {self.SCHEMA_VERSION};")
                    else:
                        await conn.execute(CREATE_TRADES_STATUS_INDEX_SQL)
                    await conn.execute(CREATE_REBALANCE_FEES_TABLE_SQL)
                    await conn.execute(CREATE_PORTFOLIO_SNAPSHOTS_TABLE_SQL)
                    await conn.commit()
                    initialized = True
            finally:
                if not initialized and conn is not None:
                    with suppress(aiosqlite.Error):
                        await conn.close()
            self._conn = conn
            self._summary_cache = None
            logger.info("Initialized SQLite trade repository at {}", self._db_path_str)

    async def _ensure_connection(self) -> aiosqlite.Connection:
        """Guarantee that the database schema and connection are initialized."""
        if self._conn is None:
            await self.initialize()
        if self._conn is None:
            raise RepositoryError("SQLite connection failed to initialize.")
        return self._conn

    async def save_trade(self, result: ExecutionResult) -> None:
        """Persist a single ExecutionResult with all Decimal values serialized as TEXT."""
        await self._ensure_connection()
        async with self._write_lock:
            conn = self._conn
            if conn is None:
                raise RepositoryError("SQLite connection is closed.")
            with self._wrap_sqlite_error("save_trade"):
                try:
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
                except aiosqlite.Error:
                    with suppress(aiosqlite.Error):
                        await conn.rollback()
                    raise
            if self._summary_cache is not None:
                self._apply_trade_to_cache(
                    self._summary_cache,
                    pair=result.pair,
                    net_pnl=result.net_pnl_usdt,
                    fees=result.fees_total_usdt,
                    status=result.status,
                )

    async def save_rebalance_fee(self, fee: SettledRebalanceFee) -> None:
        """Persist a settled rebalance transfer fee in USDT for accurate net P&L."""
        await self._ensure_connection()
        async with self._write_lock:
            conn = self._conn
            if conn is None:
                raise RepositoryError("SQLite connection is closed.")
            with self._wrap_sqlite_error("save_rebalance_fee"):
                try:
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
                except aiosqlite.Error:
                    with suppress(aiosqlite.Error):
                        await conn.rollback()
                    raise
            if self._summary_cache is not None:
                self._summary_cache.rebalance_fees_usdt += fee.fee_usdt

    async def save_portfolio_snapshot(self, snapshot: PortfolioSnapshot) -> None:
        """Persist a Mark-to-Market portfolio valuation snapshot with all Decimals as TEXT."""
        await self._ensure_connection()
        async with self._write_lock:
            conn = self._conn
            if conn is None:
                raise RepositoryError("SQLite connection is closed.")
            with self._wrap_sqlite_error("save_portfolio_snapshot"):
                try:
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
                except aiosqlite.Error:
                    with suppress(aiosqlite.Error):
                        await conn.rollback()
                    raise
            if self._summary_cache is not None and (
                self._summary_cache.latest_snapshot is None
                or snapshot.timestamp_ms >= self._summary_cache.latest_snapshot.timestamp_ms
            ):
                self._summary_cache.latest_snapshot = snapshot

    async def _query_latest_portfolio_snapshot(
        self, conn: aiosqlite.Connection
    ) -> PortfolioSnapshot | None:
        async with conn.execute(SELECT_LATEST_PORTFOLIO_SNAPSHOT_SQL) as cursor:
            row = await cursor.fetchone()
        if row is None:
            return None
        return PortfolioSnapshot(
            timestamp_ms=int(row["timestamp_ms"]),
            total_equity_usdt=Decimal(str(row["total_equity_usdt"])),
            initial_equity_usdt=Decimal(str(row["initial_equity_usdt"])),
            realized_arb_pnl_usdt=Decimal(str(row["realized_arb_pnl_usdt"])),
            rebalance_fees_usdt=Decimal(str(row["rebalance_fees_usdt"])),
            unrealized_inventory_pnl_usdt=Decimal(str(row["unrealized_inventory_pnl_usdt"])),
        )

    async def get_latest_portfolio_snapshot(self) -> PortfolioSnapshot | None:
        """Retrieve the most recent Mark-to-Market portfolio snapshot, if any."""
        await self._ensure_connection()
        async with self._write_lock:
            conn = self._conn
            if conn is None:
                raise RepositoryError("SQLite connection is closed.")
            with self._wrap_sqlite_error("get_latest_portfolio_snapshot"):
                return await self._query_latest_portfolio_snapshot(conn)

    @staticmethod
    def _parse_error_code(raw_code: object) -> ExecutionErrorCode | None:
        if raw_code is None:
            return None
        try:
            return ExecutionErrorCode(str(raw_code))
        except ValueError:
            return None

    async def get_recent_trades(
        self,
        limit: int,
        *,
        status: ExecutionStatus | None = None,
    ) -> list[ExecutionResult]:
        """Retrieve up to `limit` most recent execution results, optionally filtered by status."""
        if limit <= 0:
            return []

        await self._ensure_connection()
        async with self._write_lock:
            conn = self._conn
            if conn is None:
                raise RepositoryError("SQLite connection is closed.")
            with self._wrap_sqlite_error("get_recent_trades"):
                if status is not None:
                    parsed_status = ExecutionStatus.parse(status)
                    async with conn.execute(
                        SELECT_RECENT_TRADES_BY_STATUS_SQL,
                        (parsed_status.value, limit),
                    ) as cursor:
                        rows = await cursor.fetchall()
                else:
                    async with conn.execute(SELECT_RECENT_TRADES_SQL, (limit,)) as cursor:
                        rows = await cursor.fetchall()

        results: list[ExecutionResult] = []
        for row in rows:
            is_success = bool(row["success"])
            raw_err_msg = row["error_message"]
            err_msg = str(raw_err_msg) if raw_err_msg is not None else None
            row_status = self._resolve_row_status(row["status"], is_success, err_msg)
            err_code = self._parse_error_code(row["error_code"])
            results.append(
                ExecutionResult(
                    signal_id=str(row["id"]),
                    timestamp_ms=int(row["timestamp_ms"]),
                    pair=str(row["pair"]),
                    buy_exchange=ExchangeId.parse(str(row["buy_exchange"])),
                    sell_exchange=ExchangeId.parse(str(row["sell_exchange"])),
                    executed_buy_price=Decimal(str(row["buy_price"])),
                    executed_sell_price=Decimal(str(row["sell_price"])),
                    volume=Decimal(str(row["volume"])),
                    net_pnl_usdt=Decimal(str(row["net_pnl_usdt"])),
                    fees_total_usdt=Decimal(str(row["fees_total_usdt"])),
                    status=row_status,
                    error_code=err_code,
                    error_message=err_msg,
                )
            )
        return results

    async def _rebuild_summary_cache(self, conn: aiosqlite.Connection) -> _ProfitSummaryCache:
        data_version = await self._read_data_version(conn)
        cache = _ProfitSummaryCache(data_version=data_version)

        async with conn.execute(
            "SELECT pair, net_pnl_usdt, fees_total_usdt, success, status, error_message FROM trades;"
        ) as cursor:
            while True:
                batch = await cursor.fetchmany(_SUMMARY_FETCH_BATCH_SIZE)
                if not batch:
                    break
                for row in batch:
                    pair = str(row["pair"])
                    net_pnl = Decimal(str(row["net_pnl_usdt"]))
                    fees = Decimal(str(row["fees_total_usdt"]))
                    is_success = bool(row["success"])
                    raw_err_msg = row["error_message"]
                    err_msg = str(raw_err_msg) if raw_err_msg is not None else None
                    row_status = self._resolve_row_status(row["status"], is_success, err_msg)
                    self._apply_trade_to_cache(
                        cache,
                        pair=pair,
                        net_pnl=net_pnl,
                        fees=fees,
                        status=row_status,
                    )

        async with conn.execute("SELECT fee_usdt FROM rebalance_fees;") as cursor:
            while True:
                fee_batch = await cursor.fetchmany(_SUMMARY_FETCH_BATCH_SIZE)
                if not fee_batch:
                    break
                for row in fee_batch:
                    cache.rebalance_fees_usdt += Decimal(str(row["fee_usdt"]))

        cache.latest_snapshot = await self._query_latest_portfolio_snapshot(conn)
        self._summary_cache = cache
        return cache

    async def get_profit_summary(self) -> ProfitSummary:
        """Aggregate exact Decimal profit, fee, and status totals using incremental caching."""
        await self._ensure_connection()
        async with self._write_lock:
            conn = self._conn
            if conn is None:
                raise RepositoryError("SQLite connection is closed.")
            with self._wrap_sqlite_error("get_profit_summary"):
                current_version = await self._read_data_version(conn)
                if (
                    self._summary_cache is None
                    or self._summary_cache.data_version != current_version
                ):
                    cache = await self._rebuild_summary_cache(conn)
                else:
                    cache = self._summary_cache
            return self._build_profit_summary(cache)

    async def reset_trades(self) -> int:
        """Delete all persisted trades, rebalance fees, and MTM snapshots from SQLite."""
        await self._ensure_connection()
        async with self._write_lock:
            conn = self._conn
            if conn is None:
                raise RepositoryError("SQLite connection is closed.")
            with self._wrap_sqlite_error("reset_trades"):
                try:
                    async with conn.execute("DELETE FROM trades;") as cursor:
                        deleted_count = (
                            cursor.rowcount
                            if cursor.rowcount is not None and cursor.rowcount >= 0
                            else 0
                        )
                    await conn.execute("DELETE FROM rebalance_fees;")
                    await conn.execute("DELETE FROM portfolio_snapshots;")
                    await conn.commit()
                except aiosqlite.Error:
                    with suppress(aiosqlite.Error):
                        await conn.rollback()
                    raise
                if self._db_path_str != ":memory:":
                    await conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                self._summary_cache = _ProfitSummaryCache(
                    data_version=await self._read_data_version(conn)
                )
        logger.info("Reset SQLite trade history (deleted {} records)", deleted_count)
        return deleted_count

    async def close(self) -> None:
        """Gracefully close the underlying aiosqlite connection."""
        async with self._init_lock, self._write_lock:
            self._summary_cache = None
            conn = self._conn
            if conn is not None:
                try:
                    if self._db_path_str != ":memory:":
                        try:
                            await conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                        except aiosqlite.Error as exc:
                            logger.debug("SQLite WAL checkpoint skipped during close: {}", exc)
                    with self._wrap_sqlite_error("close"):
                        await conn.close()
                finally:
                    self._conn = None
                logger.info("Closed SQLite trade repository ({})", self._db_path_str)

    async def __aenter__(self) -> Self:
        await self.initialize()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.close()
