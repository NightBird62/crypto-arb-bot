"""On-demand profit reporting and full program reset utilities/CLI."""

import argparse
import asyncio
from decimal import Decimal
import os
from pathlib import Path
import signal
from typing import Any

from loguru import logger
import yaml

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import ProfitSummary, SqliteRepository
from arb_bot.core.market_state import MarketState
from arb_bot.core.risk import RiskManager

ZERO = Decimal("0")


def _load_runtime_settings(config_path: str | Path) -> tuple[str, str, str]:
    """Resolve `(db_path, redis_url, stream_name)` from config and environment."""
    path = Path(config_path)
    config: dict[str, Any] = {}
    if path.exists():
        with path.open("r", encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh)
        if isinstance(loaded, dict):
            config = loaded

    storage_cfg = dict(config.get("storage", {}))
    redis_cfg = dict(config.get("redis", {}))

    db_path = os.environ.get("DB_PATH") or str(storage_cfg.get("db_path", "data/trades.db"))
    redis_url = os.environ.get("REDIS_URL") or str(
        redis_cfg.get("url", "redis://localhost:6379/0")
    )
    stream_name = str(redis_cfg.get("stream", "market:quotes"))
    return db_path, redis_url, stream_name


async def calculate_profits(
    db_path: str | Path | None = None,
    config_path: str | Path = "config/config.yaml",
) -> ProfitSummary:
    """Calculate cumulative exact Decimal profits from the SQLite trade repository."""
    default_db_path, _, _ = _load_runtime_settings(config_path)
    resolved_db = str(db_path) if db_path is not None else default_db_path

    async with SqliteRepository(db_path=resolved_db) as repo:
        return await repo.get_profit_summary()


def format_profit_report(summary: ProfitSummary) -> str:
    """Format a human-readable profit summary report preserving exact Decimal digits."""
    lines = [
        "=== Crypto Arb Bot — Profit Report (Shadow Mode) ===",
        f"Total trades      : {summary.total_trades} "
        f"(successful={summary.successful_trades}, failed={summary.failed_trades})",
        f"Gross PnL (USDT)  : {summary.total_gross_pnl_usdt}",
        f"Total fees (USDT) : {summary.total_fees_usdt}",
        f"Net PnL (USDT)    : {summary.total_net_pnl_usdt}",
    ]
    if summary.pnl_by_pair:
        lines.append("Net PnL by pair   :")
        for pair in sorted(summary.pnl_by_pair):
            lines.append(f"  - {pair}: {summary.pnl_by_pair[pair]} USDT")
    else:
        lines.append("Net PnL by pair   : (no trades recorded)")
    return "\n".join(lines)


async def print_profits(
    db_path: str | Path | None = None,
    config_path: str | Path = "config/config.yaml",
) -> ProfitSummary:
    """Compute cumulative profits and print the formatted report on demand."""
    summary = await calculate_profits(db_path=db_path, config_path=config_path)
    print(format_profit_report(summary))
    return summary


def _signal_running_engine_reset() -> bool:
    """If executed inside the running engine container, send SIGHUP to reset RAM state."""
    if os.getpid() == 1:
        return False
    cmdline_path = Path("/proc/1/cmdline")
    if not cmdline_path.exists():
        return False
    try:
        cmdline = cmdline_path.read_bytes().replace(b"\x00", b" ").decode("utf-8", errors="ignore")
    except OSError:
        return False
    if "arb_bot.services.engine" not in cmdline:
        return False
    try:
        os.kill(1, signal.SIGHUP)
        return True
    except OSError as exc:
        logger.warning("Could not signal running Engine PID 1 with SIGHUP: {}", exc)
        return False


async def reset_program(
    *,
    db_path: str | Path | None = None,
    redis_url: str | None = None,
    stream_name: str | None = None,
    config_path: str | Path = "config/config.yaml",
    clear_redis: bool = True,
    executor: PaperExecutor | None = None,
    market_state: MarketState | None = None,
    risk_manager: RiskManager | None = None,
    notify_engine: bool = True,
) -> dict[str, Any]:
    """Reset persisted database records, profit counter, Redis stream, and in-memory state."""
    default_db, default_redis_url, default_stream = _load_runtime_settings(config_path)
    resolved_db = str(db_path) if db_path is not None else default_db
    resolved_redis_url = redis_url if redis_url is not None else default_redis_url
    resolved_stream = stream_name if stream_name is not None else default_stream

    async with SqliteRepository(db_path=resolved_db) as repo:
        deleted_trades = await repo.reset_trades()
        post_reset_summary = await repo.get_profit_summary()

    redis_cleared = False
    if clear_redis:
        bus = RedisBus(redis_url=resolved_redis_url, stream=resolved_stream)
        try:
            await bus.clear_stream()
            redis_cleared = True
        except Exception as exc:
            logger.warning(
                "Skipped Redis stream reset ({}): {}",
                resolved_redis_url,
                exc,
            )
        finally:
            await bus.close()

    if executor is not None:
        executor.reset_balances()
    if market_state is not None:
        market_state.clear()
    if risk_manager is not None:
        risk_manager.reset()

    engine_signaled = _signal_running_engine_reset() if notify_engine else False

    return {
        "db_path": resolved_db,
        "deleted_trades": deleted_trades,
        "profit_counter_usdt": post_reset_summary.total_net_pnl_usdt,
        "redis_cleared": redis_cleared,
        "engine_signaled": engine_signaled,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arb-bot-admin",
        description="Crypto Arb Bot profit reporting and full state reset CLI.",
    )
    parser.add_argument(
        "--config",
        default=os.environ.get("CONFIG_PATH", "config/config.yaml"),
        help="Path to YAML configuration file.",
    )
    parser.add_argument(
        "--db-path",
        default=None,
        help="Override SQLite database path.",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("profits", help="Count and print realized profits on demand.")

    reset_parser = subparsers.add_parser(
        "reset",
        help="Delete all DB trades, zero profit counter, and reset state.",
    )
    reset_parser.add_argument(
        "--no-redis",
        action="store_true",
        help="Skip clearing the Redis market:quotes stream.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for on-demand profit inspection and full program reset."""
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "profits":
        asyncio.run(print_profits(db_path=args.db_path, config_path=args.config))
        return 0

    if args.command == "reset":
        result = asyncio.run(
            reset_program(
                db_path=args.db_path,
                config_path=args.config,
                clear_redis=not args.no_redis,
            )
        )
        print(
            "=== Crypto Arb Bot — Full Reset Complete ===\n"
            f"Database          : {result['db_path']}\n"
            f"Deleted trades    : {result['deleted_trades']}\n"
            f"Profit counter    : {result['profit_counter_usdt']} USDT\n"
            f"Redis stream wiped: {result['redis_cleared']}\n"
            f"Engine RAM reset  : {result['engine_signaled']}"
        )
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
