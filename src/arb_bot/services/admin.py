"""On-demand profit reporting and full program reset utilities/CLI."""

import argparse
import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import os
from pathlib import Path
import signal
import time
from typing import Any

from loguru import logger
import yaml

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.storage.sqlite_repo import ProfitSummary, SqliteRepository
from arb_bot.core.exchange_rules import CoinTransferRules, ExchangeRulesRegistry
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import Quote
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy

ZERO = Decimal("0")
HUNDRED = Decimal("100")


def _load_full_config(config_path: str | Path) -> dict[str, Any]:
    """Load full YAML config dict if present, otherwise return empty dict."""
    path = Path(config_path)
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as fh:
        loaded = yaml.safe_load(fh)
    return loaded if isinstance(loaded, dict) else {}


def _load_runtime_settings(config_path: str | Path) -> tuple[str, str, str]:
    """Resolve `(db_path, redis_url, stream_name)` from config and environment."""
    config = _load_full_config(config_path)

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
        f"Realized Arb PnL  : {summary.realized_arb_pnl_usdt} USDT",
        f"Rebalance Fees    : {summary.rebalance_fees_usdt} USDT",
        f"Net PnL (USDT)    : {summary.total_net_pnl_usdt}",
    ]
    if summary.latest_snapshot is not None:
        snap = summary.latest_snapshot
        lines.append(f"Unrealized MTM PnL: {snap.unrealized_inventory_pnl_usdt} USDT")
        lines.append(
            f"Net Total Equity  : {snap.total_equity_usdt} USDT "
            f"(Initial: {snap.initial_equity_usdt} USDT)"
        )
    else:
        lines.append("Unrealized MTM PnL: n/a (no MTM snapshot recorded)")
        lines.append("Net Total Equity  : n/a")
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
    """Send SIGHUP to any running `arb_bot.services.engine` process to reset RAM & reload config."""
    sighup = getattr(signal, "SIGHUP", None)
    if sighup is None:
        return False
    my_pid = os.getpid()
    proc_root = Path("/proc")
    if not proc_root.exists():
        return False

    candidate_pids: list[int] = [1]
    try:
        for entry in proc_root.iterdir():
            if entry.name.isdigit():
                pid = int(entry.name)
                if pid not in (1, my_pid):
                    candidate_pids.append(pid)
    except OSError:
        pass

    signaled = False
    for pid in candidate_pids:
        if pid == my_pid:
            continue
        cmdline_path = proc_root / str(pid) / "cmdline"
        try:
            raw = cmdline_path.read_bytes()
        except OSError:
            continue
        cmdline = raw.replace(b"\x00", b" ").decode("utf-8", errors="ignore")
        if "arb_bot.services.engine" not in cmdline:
            continue
        try:
            os.kill(pid, sighup)
            signaled = True
        except OSError as exc:
            logger.debug("Could not signal Engine PID {} with SIGHUP: {}", pid, exc)
    return signaled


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


def _normalize_pair(raw_pair: str) -> str:
    cleaned = raw_pair.strip().upper()
    if "/" in cleaned:
        return cleaned
    if cleaned.endswith("USDT") and len(cleaned) > 4:
        return f"{cleaned[:-4]}/USDT"
    return cleaned


def _format_ts_ms(ts_ms: int | None) -> str:
    if ts_ms is None or ts_ms <= 0:
        return "n/a"
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
    return f"{ts_ms} ({dt.strftime('%H:%M:%S.%f')[:-3]} UTC)"


def _wallet_source_info(exchange: str, from_redis: bool) -> str:
    ex_key = exchange.lower()
    if ex_key == "binance":
        endpoint = PublicExchangeRestClient.BINANCE_WALLET_STATUS_URL
    elif ex_key == "bybit":
        endpoint = f"{PublicExchangeRestClient.BYBIT_DEPOSIT_ALLOWED_URL}?coin=<ASSET>"
    else:
        endpoint = "unknown"
    if from_redis:
        return f"RedisBus(arb:exchange:wallet_status) <- PublicExchangeRestClient({endpoint})"
    return f"PublicExchangeRestClient({endpoint})"


async def inspect_pair_snapshot(
    pair: str,
    *,
    config_path: str | Path = "config/config.yaml",
    redis_url: str | None = None,
    live_rest: bool = False,
) -> dict[str, Any]:
    """Collect live quotes, spreads, and wallet transfer status for `pair` without blocking Engine."""
    norm_pair = _normalize_pair(pair)
    base_asset = norm_pair.split("/", 1)[0]
    config = _load_full_config(config_path)
    _, default_redis_url, stream_name = _load_runtime_settings(config_path)
    resolved_redis_url = redis_url if redis_url is not None else default_redis_url

    exchanges = [str(ex).lower() for ex in config.get("exchanges", ["binance", "bybit"])]
    fees_cfg = dict(config.get("fees", {}))
    default_taker_fee = Decimal(str(fees_cfg.get("default_taker_fee", "0.001")))
    taker_fees: dict[str, Decimal] = {
        str(ex).lower(): Decimal(str(val))
        for ex, val in dict(fees_cfg.get("exchanges", {})).items()
    }
    strategy = ArbitrageStrategy(
        default_taker_fee=default_taker_fee,
        taker_fees=taker_fees,
        exchanges=exchanges if len(exchanges) >= 2 else ("binance", "bybit"),
    )

    quotes: dict[str, Quote] = {}
    wallets: dict[str, CoinTransferRules] = {}
    quote_wallets: dict[str, CoinTransferRules] = {}
    quote_asset = norm_pair.split("/", 1)[1] if "/" in norm_pair else "USDT"
    quote_source = "RedisBus (stream)"
    wallet_from_redis = False

    if not live_rest:
        bus = RedisBus(redis_url=resolved_redis_url, stream=stream_name)
        try:
            events, _ = await bus.fetch_latest_market_events(count=500)
            for q, _ in events:
                if q.symbol.upper() == norm_pair:
                    quotes[q.exchange.lower()] = q
            fetched_wallets = await bus.fetch_wallet_statuses()
            for w in fetched_wallets:
                if w.asset.upper() == base_asset:
                    wallets[w.exchange.lower()] = w
                elif w.asset.upper() == quote_asset:
                    quote_wallets[w.exchange.lower()] = w
            if wallets:
                wallet_from_redis = True
        except Exception as exc:
            logger.debug("Redis inspector read unavailable ({}): {}", resolved_redis_url, exc)
            quote_source = "PublicExchangeRestClient (live REST fallback)"
        finally:
            await bus.close()
    else:
        quote_source = "PublicExchangeRestClient (live REST)"

    missing_quote_ex = [ex for ex in exchanges if ex not in quotes]
    missing_wallet_ex = [ex for ex in exchanges if ex not in wallets]
    if missing_quote_ex or missing_wallet_ex:
        rest_client = PublicExchangeRestClient()
        try:
            if missing_quote_ex:
                rest_quotes = await rest_client.fetch_live_bbo_quotes(missing_quote_ex, norm_pair)
                quotes.update(rest_quotes)
                if len(quotes) == len(rest_quotes):
                    quote_source = "PublicExchangeRestClient (live REST)"
                elif rest_quotes:
                    quote_source = "RedisBus + PublicExchangeRestClient (mixed)"
            if missing_wallet_ex:
                rest_wallets = await rest_client.fetch_wallet_statuses(missing_wallet_ex, [norm_pair])
                for w in rest_wallets:
                    if w.asset.upper() == base_asset:
                        wallets[w.exchange.lower()] = w
                    elif w.asset.upper() == quote_asset:
                        quote_wallets[w.exchange.lower()] = w
        finally:
            await rest_client.close()

    registry = ExchangeRulesRegistry(block_on_suspended_transfers=True)
    for w in wallets.values():
        registry.update_wallet_rules(w)
    for w in quote_wallets.values():
        registry.update_wallet_rules(w)

    now_ms = time.time_ns() // 1_000_000
    routes: list[dict[str, Any]] = []
    for buy_ex in exchanges:
        for sell_ex in exchanges:
            if buy_ex == sell_ex:
                continue
            bq = quotes.get(buy_ex)
            sq = quotes.get(sell_ex)
            transferable, block_reason = registry.is_pair_transferable(
                pair=norm_pair,
                buy_exchange=buy_ex,
                sell_exchange=sell_ex,
                require_known_wallets=True,
            )
            if bq is None or sq is None or bq.ask_price <= ZERO or sq.bid_price <= ZERO:
                routes.append(
                    {
                        "route": f"{buy_ex}->{sell_ex}",
                        "buy_ask": None,
                        "sell_bid": None,
                        "gross_pct": None,
                        "fees_pct": (strategy.get_taker_fee(buy_ex) + strategy.get_taker_fee(sell_ex)) * HUNDRED,
                        "net_pct": None,
                        "transferable": transferable,
                        "block_reason": block_reason,
                    }
                )
                continue
            fee_buy = strategy.get_taker_fee(buy_ex)
            fee_sell = strategy.get_taker_fee(sell_ex)
            gross_pct = strategy.calculate_gross_spread(bq.ask_price, sq.bid_price) * HUNDRED
            net_pct = strategy.calculate_net_spread(bq.ask_price, sq.bid_price, fee_buy, fee_sell) * HUNDRED
            routes.append(
                {
                    "route": f"{buy_ex}->{sell_ex}",
                    "buy_ask": bq.ask_price,
                    "sell_bid": sq.bid_price,
                    "gross_pct": gross_pct,
                    "fees_pct": (fee_buy + fee_sell) * HUNDRED,
                    "net_pct": net_pct,
                    "transferable": transferable,
                    "block_reason": block_reason,
                }
            )

    return {
        "pair": norm_pair,
        "asset": base_asset,
        "now_ms": now_ms,
        "exchanges": exchanges,
        "quotes": quotes,
        "quote_source": quote_source,
        "routes": routes,
        "wallets": wallets,
        "wallet_from_redis": wallet_from_redis,
    }


def format_pair_inspection(snapshot: dict[str, Any]) -> str:
    """Format live market quotes, spreads, and wallet transfer status as readable terminal tables."""
    now_ms: int = snapshot["now_ms"]
    pair: str = snapshot["pair"]
    asset: str = snapshot["asset"]
    exchanges: list[str] = snapshot["exchanges"]
    quotes: dict[str, Quote] = snapshot["quotes"]
    routes: list[dict[str, Any]] = snapshot["routes"]
    wallets: dict[str, CoinTransferRules] = snapshot["wallets"]
    wallet_from_redis: bool = snapshot["wallet_from_redis"]

    lines: list[str] = [
        f"=== Live Market & Wallet Inspector: {pair} ===",
        f"Checked at   : {_format_ts_ms(now_ms)}",
        f"Quote source : {snapshot['quote_source']}",
        "",
        "[1] Market Quotes (Top of Book)",
        f"{'Exchange':<10} | {'Bid (Sell)':<18} | {'Ask (Buy)':<18} | {'Timestamp':<28} | {'Age (ms)':>10}",
        "-" * 96,
    ]
    for ex in exchanges:
        q = quotes.get(ex)
        if q is None:
            lines.append(f"{ex:<10} | {'(brak danych)':<18} | {'(brak danych)':<18} | {'n/a':<28} | {'n/a':>10}")
        else:
            age_ms = now_ms - q.timestamp_ms
            lines.append(
                f"{ex:<10} | {str(q.bid_price):<18} | {str(q.ask_price):<18} | "
                f"{_format_ts_ms(q.timestamp_ms):<28} | {age_ms:>10}"
            )

    lines.extend(
        [
            "",
            "[2] Arbitrage Spreads (Decimal)",
            f"{'Route':<18} | {'Buy Ask':<14} | {'Sell Bid':<14} | {'Gross %':>10} | {'Fees %':>8} | {'Net %':>10}",
            "-" * 88,
        ]
    )
    for r in routes:
        if r["gross_pct"] is None or r["net_pct"] is None:
            lines.append(
                f"{r['route']:<18} | {'n/a':<14} | {'n/a':<14} | {'n/a':>10} | "
                f"{r['fees_pct']:>7.4f}% | {'n/a':>10}"
            )
        else:
            lines.append(
                f"{r['route']:<18} | {str(r['buy_ask']):<14} | {str(r['sell_bid']):<14} | "
                f"{r['gross_pct']:>9.4f}% | {r['fees_pct']:>7.4f}% | {r['net_pct']:>9.4f}%"
            )

    lines.extend(
        [
            "",
            f"[3] Wallet & Transfer Status ({asset})",
            f"{'Exchange':<10} | {'Deposit':<12} | {'Withdraw':<22} | {'Last Verified':<28} | {'Source'}",
            "-" * 120,
        ]
    )
    for ex in exchanges:
        w = wallets.get(ex)
        src = _wallet_source_info(ex, wallet_from_redis and w is not None)
        if w is None:
            lines.append(f"{ex:<10} | {'Brak danych':<12} | {'Brak danych':<22} | {'n/a':<28} | {src}")
            continue
        dep_str = "Aktywne" if w.deposit_enabled else "Zawieszone"
        if w.withdraw_status_known:
            wd_str = "Aktywne" if w.withdraw_enabled else "Zawieszone"
        else:
            wd_str = f"{'Aktywne' if w.deposit_enabled else 'Zawieszone'} (jak Deposit)"
        lines.append(
            f"{ex:<10} | {dep_str:<12} | {wd_str:<22} | {_format_ts_ms(w.updated_at_ms):<28} | {src}"
        )

    if routes:
        lines.extend(["", "[4] Route Execution Eligibility"])
        for r in routes:
            if r.get("transferable", True):
                lines.append(f"  - {r['route']}: DOZWOLONE (transfery otwarte)")
            else:
                lines.append(f"  - {r['route']}: ZABLOKOWANE ({r.get('block_reason')})")

    return "\n".join(lines)


async def inspect_pair_cli(
    pair: str,
    *,
    config_path: str | Path = "config/config.yaml",
    redis_url: str | None = None,
    live_rest: bool = False,
    watch: bool = False,
    interval_s: int = 2,
) -> None:
    """Run single-shot or periodic live market and wallet inspection for `pair`."""
    while True:
        snapshot = await inspect_pair_snapshot(
            pair,
            config_path=config_path,
            redis_url=redis_url,
            live_rest=live_rest,
        )
        print(format_pair_inspection(snapshot))
        if not watch:
            break
        print()
        await asyncio.sleep(max(1, interval_s))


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

    inspect_parser = subparsers.add_parser(
        "inspect-pair",
        aliases=["monitor"],
        help="Inspect live quotes, spreads, and wallet transfer status for a pair.",
    )
    inspect_parser.add_argument(
        "pair",
        help="Trading pair to inspect (e.g. SOL/USDT, RUNE/USDT).",
    )
    inspect_parser.add_argument(
        "--redis-url",
        default=None,
        help="Override Redis URL for reading cached market/wallet state.",
    )
    inspect_parser.add_argument(
        "--live-rest",
        action="store_true",
        help="Query public exchange REST APIs directly instead of Redis.",
    )
    inspect_parser.add_argument(
        "--watch",
        action="store_true",
        help="Continuously refresh inspection output.",
    )
    inspect_parser.add_argument(
        "--interval",
        type=int,
        default=2,
        help="Refresh interval in seconds when --watch is enabled (default: 2).",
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

    if args.command in {"inspect-pair", "monitor"}:
        try:
            asyncio.run(
                inspect_pair_cli(
                    args.pair,
                    config_path=args.config,
                    redis_url=args.redis_url,
                    live_rest=args.live_rest,
                    watch=args.watch,
                    interval_s=args.interval,
                )
            )
        except KeyboardInterrupt:
            pass
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
