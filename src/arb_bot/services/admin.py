"""On-demand profit reporting, pair inspection, and full program reset utilities/CLI."""

import argparse
import asyncio
import contextlib
import os
import signal
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from loguru import logger

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.config_loader import load_app_config
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import BusError
from arb_bot.core.exchange_rules import (
    CoinTransferRules,
    ExchangeRulesRegistry,
    parse_wallet_overrides_mapping,
)
from arb_bot.core.interfaces import ExecutionEngine, MessageBus, TradeRepository
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExecutionResult, ProfitSummary, Quote
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import (
    HUNDRED,
    ZERO,
    ExchangeId,
    ExecutionStatus,
    normalize_pair,
)


def _load_optional_app_config(config_path: str | Path) -> AppConfig:
    path = Path(config_path)
    if not path.exists():
        return AppConfig()
    return load_app_config(path)


def _load_runtime_settings(config_path: str | Path) -> tuple[str, str, str]:
    """Resolve `(db_path, redis_url, stream_name)` from config and environment."""
    cfg = _load_optional_app_config(config_path)
    db_path = os.environ.get("DB_PATH") or cfg.storage.db_path
    redis_url = os.environ.get("REDIS_URL") or cfg.redis.url
    stream_name = cfg.redis.stream
    return db_path, redis_url, stream_name


async def _load_optional_app_config_async(config_path: str | Path) -> AppConfig:
    """Offload synchronous YAML config loading to a worker thread."""
    return await asyncio.to_thread(_load_optional_app_config, config_path)


async def _load_runtime_settings_async(config_path: str | Path) -> tuple[str, str, str]:
    """Offload synchronous runtime settings resolution to a worker thread."""
    return await asyncio.to_thread(_load_runtime_settings, config_path)


async def calculate_profits(
    db_path: str | Path | None = None,
    config_path: str | Path = "config/config.yaml",
    *,
    repository: TradeRepository | None = None,
) -> ProfitSummary:
    """Calculate cumulative exact Decimal profits from the TradeRepository port."""
    default_db_path, _, _ = await _load_runtime_settings_async(config_path)
    resolved_db = str(db_path) if db_path is not None else default_db_path

    if repository is not None:
        return await repository.get_profit_summary()

    repo: TradeRepository = SqliteRepository(db_path=resolved_db)
    await repo.initialize()
    try:
        return await repo.get_profit_summary()
    finally:
        await repo.close()


def format_profit_report(summary: ProfitSummary) -> str:
    """Format a human-readable profit summary report preserving exact Decimal digits."""
    full_pnl = summary.pnl_by_status.get(ExecutionStatus.FULL_ARBITRAGE, ZERO)
    unwound_pnl = summary.pnl_by_status.get(ExecutionStatus.ONE_LEG_UNWOUND, ZERO)
    failed_pnl = summary.pnl_by_status.get(ExecutionStatus.ONE_LEG_FAILED, ZERO)
    rejected_pnl = summary.pnl_by_status.get(ExecutionStatus.REJECTED_PRE_TRADE, ZERO)
    exposure_flag = " [OPEN EXPOSURE]" if summary.one_leg_failed_trades > 0 else ""

    lines = [
        "=== Crypto Arb Bot — Profit Report (Shadow Mode) ===",
        f"Total trades      : {summary.total_trades} "
        f"(successful={summary.successful_trades}, failed={summary.failed_trades} | "
        f"full_arbitrage={summary.full_arbitrage_trades}, "
        f"one_leg_unwound={summary.one_leg_unwound_trades}, "
        f"one_leg_failed={summary.one_leg_failed_trades}, "
        f"rejected_pre_trade={summary.rejected_pre_trade_trades})",
        f"Gross PnL (USDT)  : {summary.total_gross_pnl_usdt}",
        f"Total fees (USDT) : {summary.total_fees_usdt}",
        f"Realized Arb PnL  : {summary.realized_arb_pnl_usdt} USDT",
        f"Rebalance Fees    : {summary.rebalance_fees_usdt} USDT",
        f"Net PnL (USDT)    : {summary.total_net_pnl_usdt}",
        "Execution Status  :",
        f"  - full_arbitrage     : {summary.full_arbitrage_trades} (PnL: {full_pnl} USDT)",
        f"  - one_leg_unwound    : {summary.one_leg_unwound_trades} (PnL: {unwound_pnl} USDT)",
        f"  - one_leg_failed     : {summary.one_leg_failed_trades} (PnL: {failed_pnl} USDT){exposure_flag}",
        f"  - rejected_pre_trade : {summary.rejected_pre_trade_trades} (PnL: {rejected_pnl} USDT)",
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


async def fetch_recent_trades(
    db_path: str | Path | None = None,
    config_path: str | Path = "config/config.yaml",
    *,
    limit: int = 20,
    status: ExecutionStatus | str | None = None,
    repository: TradeRepository | None = None,
) -> list[ExecutionResult]:
    """Fetch recent trades from TradeRepository with optional ExecutionStatus filter."""
    if limit <= 0:
        return []
    status_filter = ExecutionStatus.parse(status) if status is not None else None

    if repository is not None:
        return await repository.get_recent_trades(limit, status=status_filter)

    default_db_path, _, _ = await _load_runtime_settings_async(config_path)
    resolved_db = str(db_path) if db_path is not None else default_db_path
    repo: TradeRepository = SqliteRepository(db_path=resolved_db)
    await repo.initialize()
    try:
        return await repo.get_recent_trades(limit, status=status_filter)
    finally:
        await repo.close()


def format_trades_report(trades: Sequence[ExecutionResult]) -> str:
    """Format persisted ExecutionResult rows with explicit execution status."""
    lines = ["=== Crypto Arb Bot — Recent Trades (Shadow Mode) ==="]
    if not trades:
        lines.append("(no trades recorded)")
        return "\n".join(lines)

    header = (
        f"{'Timestamp (UTC)':<23} | {'Pair':<11} | {'Route':<16} | "
        f"{'Status':<18} | {'Ok':<3} | {'Volume':<14} | {'Buy':<12} | "
        f"{'Sell':<12} | {'Fees':<12} | {'Net PnL':<14} | {'Code / Details'}"
    )
    lines.append(header)
    lines.append("-" * len(header))
    for trade in trades:
        secs, ms = divmod(trade.timestamp_ms, 1000)
        ts_str = (
            f"{datetime.fromtimestamp(secs, tz=UTC).strftime('%Y-%m-%d %H:%M:%S')}.{ms:03d}"
        )
        route = f"{trade.buy_exchange.value}->{trade.sell_exchange.value}"
        ok_str = "yes" if trade.success else "no"
        code_part = trade.error_code.value if trade.error_code is not None else "-"
        details = f"{code_part}: {trade.error_message}" if trade.error_message else code_part
        lines.append(
            f"{ts_str:<23} | {trade.pair:<11} | {route:<16} | "
            f"{trade.status.value:<18} | {ok_str:<3} | {trade.volume!s:<14} | "
            f"{trade.executed_buy_price!s:<12} | {trade.executed_sell_price!s:<12} | "
            f"{trade.fees_total_usdt!s:<12} | {trade.net_pnl_usdt!s:<14} | {details}"
        )
    return "\n".join(lines)


async def print_trades(
    db_path: str | Path | None = None,
    config_path: str | Path = "config/config.yaml",
    *,
    limit: int = 20,
    status: ExecutionStatus | str | None = None,
) -> list[ExecutionResult]:
    """Fetch recent trades and print the formatted table on demand."""
    trades = await fetch_recent_trades(
        db_path=db_path,
        config_path=config_path,
        limit=limit,
        status=status,
    )
    print(format_trades_report(trades))
    return trades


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
    if not hasattr(signal, "SIGHUP"):
        return False
    sighup = signal.SIGHUP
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
    executor: ExecutionEngine | None = None,
    market_state: MarketState | None = None,
    risk_manager: RiskManager | None = None,
    notify_engine: bool = True,
    repository: TradeRepository | None = None,
    bus: MessageBus | None = None,
) -> dict[str, Any]:
    """Reset persisted database records, profit counter, Redis stream, and in-memory state."""
    default_db, default_redis_url, default_stream = await _load_runtime_settings_async(config_path)
    resolved_db = str(db_path) if db_path is not None else default_db
    resolved_redis_url = redis_url if redis_url is not None else default_redis_url
    resolved_stream = stream_name if stream_name is not None else default_stream

    repo: TradeRepository = repository if repository is not None else SqliteRepository(db_path=resolved_db)
    owns_repo = repository is None
    await repo.initialize()
    try:
        deleted_trades = await repo.reset_trades()
        post_reset_summary = await repo.get_profit_summary()
    finally:
        if owns_repo:
            await repo.close()

    redis_cleared = False
    if clear_redis:
        active_bus: MessageBus = (
            bus if bus is not None else RedisBus(redis_url=resolved_redis_url, stream=resolved_stream)
        )
        owns_bus = bus is None
        try:
            await active_bus.clear_stream()
            redis_cleared = True
        except (BusError, OSError) as exc:
            logger.warning(
                "Skipped Redis stream reset ({}): {}",
                resolved_redis_url,
                exc,
            )
        finally:
            if owns_bus:
                try:
                    await active_bus.close()
                except (BusError, OSError) as exc:
                    logger.warning("Error closing Redis bus during reset: {}", exc)

    if executor is not None:
        executor.reset_balances()
    if market_state is not None:
        market_state.clear()
    if risk_manager is not None:
        risk_manager.reset()

    engine_signaled = await asyncio.to_thread(_signal_running_engine_reset) if notify_engine else False

    return {
        "db_path": resolved_db,
        "deleted_trades": deleted_trades,
        "profit_counter_usdt": post_reset_summary.total_net_pnl_usdt,
        "redis_cleared": redis_cleared,
        "engine_signaled": engine_signaled,
    }


def _format_ts_ms(ts_ms: int | None) -> str:
    if ts_ms is None or ts_ms <= 0:
        return "n/a"
    secs, ms = divmod(ts_ms, 1000)
    dt = datetime.fromtimestamp(secs, tz=UTC)
    return f"{ts_ms} ({dt.strftime('%H:%M:%S')}.{ms:03d} UTC)"


def _wallet_source_info(exchange: ExchangeId, from_redis: bool) -> str:
    if exchange is ExchangeId.BINANCE:
        endpoint = PublicExchangeRestClient.BINANCE_WALLET_STATUS_URL
    elif exchange is ExchangeId.BYBIT:
        endpoint = f"{PublicExchangeRestClient.BYBIT_DEPOSIT_ALLOWED_URL}?coin=<ASSET>"
    else:
        endpoint = "unknown"
    if from_redis:
        return f"RedisBus(arb:exchange:wallet_status) <- PublicExchangeRestClient({endpoint})"
    return f"PublicExchangeRestClient({endpoint})"


@dataclass(frozen=True, slots=True)
class RouteInspectionEntry:
    """Single directional route metrics and transfer eligibility row."""

    route: str
    buy_ask: Decimal | None
    sell_bid: Decimal | None
    gross_pct: Decimal | None
    fees_pct: Decimal
    net_pct: Decimal | None
    transferable: bool
    block_reason: str | None


@dataclass(frozen=True, slots=True)
class PairInspectionSnapshot:
    """Typed inspection payload for terminal rendering and diagnostics."""

    pair: str
    asset: str
    now_ms: int
    exchanges: tuple[ExchangeId, ...]
    quotes: dict[ExchangeId, Quote]
    quote_source: str
    routes: tuple[RouteInspectionEntry, ...]
    wallets: dict[ExchangeId, CoinTransferRules]
    wallet_from_redis: bool
    clock_offsets_ms: dict[ExchangeId, int] = field(default_factory=dict)


def _bucket_wallet_rules(
    wallet_rules: Iterable[CoinTransferRules],
    *,
    base_asset: str,
    quote_asset: str,
    wallets: dict[ExchangeId, CoinTransferRules],
    quote_wallets: dict[ExchangeId, CoinTransferRules],
) -> None:
    for rule in wallet_rules:
        asset_upper = rule.asset.upper()
        if asset_upper == base_asset:
            wallets[rule.exchange] = rule
        elif asset_upper == quote_asset:
            quote_wallets[rule.exchange] = rule


async def _fetch_cached_from_redis(
    *,
    norm_pair: str,
    base_asset: str,
    quote_asset: str,
    resolved_redis_url: str,
    stream_name: str,
    quotes: dict[ExchangeId, Quote],
    wallets: dict[ExchangeId, CoinTransferRules],
    quote_wallets: dict[ExchangeId, CoinTransferRules],
    clock_offsets_ms: dict[ExchangeId, int] | None = None,
) -> tuple[str, bool]:
    bus: MessageBus = RedisBus(redis_url=resolved_redis_url, stream=stream_name)
    try:
        events, _ = await bus.fetch_latest_market_events(count=500)
        for q, _ in events:
            if q.symbol.upper() == norm_pair:
                quotes[q.exchange] = q
        fetched_wallets = await bus.fetch_wallet_statuses()
        _bucket_wallet_rules(
            fetched_wallets,
            base_asset=base_asset,
            quote_asset=quote_asset,
            wallets=wallets,
            quote_wallets=quote_wallets,
        )
        if clock_offsets_ms is not None:
            try:
                telemetries = await bus.fetch_exchange_telemetries()
                for ex_id, telem in telemetries.items():
                    if telem.clock_offset_ms is not None:
                        clock_offsets_ms[ex_id] = telem.clock_offset_ms
            except (BusError, OSError, ValueError) as exc:
                logger.debug("Redis telemetry clock-offset read unavailable: {}", exc)
        return "RedisBus (stream)", bool(wallets)
    except (BusError, OSError, ValueError) as exc:
        logger.debug("Redis inspector read unavailable ({}): {}", resolved_redis_url, exc)
        return "PublicExchangeRestClient (live REST fallback)", False
    finally:
        try:
            await bus.close()
        except (BusError, OSError) as exc:
            logger.debug("Error closing Redis bus after inspector read: {}", exc)


async def _collect_pair_market_and_wallets(
    *,
    norm_pair: str,
    base_asset: str,
    quote_asset: str,
    exchanges: Sequence[ExchangeId],
    resolved_redis_url: str,
    stream_name: str,
    live_rest: bool,
) -> tuple[
    dict[ExchangeId, Quote],
    dict[ExchangeId, CoinTransferRules],
    dict[ExchangeId, CoinTransferRules],
    dict[ExchangeId, int],
    str,
    bool,
]:
    quotes: dict[ExchangeId, Quote] = {}
    wallets: dict[ExchangeId, CoinTransferRules] = {}
    quote_wallets: dict[ExchangeId, CoinTransferRules] = {}
    clock_offsets_ms: dict[ExchangeId, int] = {}
    quote_source = "PublicExchangeRestClient (live REST)"
    wallet_from_redis = False

    if not live_rest:
        quote_source, wallet_from_redis = await _fetch_cached_from_redis(
            norm_pair=norm_pair,
            base_asset=base_asset,
            quote_asset=quote_asset,
            resolved_redis_url=resolved_redis_url,
            stream_name=stream_name,
            quotes=quotes,
            wallets=wallets,
            quote_wallets=quote_wallets,
            clock_offsets_ms=clock_offsets_ms,
        )

    missing_quote_ex = [ex for ex in exchanges if ex not in quotes]
    missing_wallet_ex = [ex for ex in exchanges if ex not in wallets]
    if not (missing_quote_ex or missing_wallet_ex):
        return quotes, wallets, quote_wallets, clock_offsets_ms, quote_source, wallet_from_redis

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
            rest_wallets = await rest_client.fetch_wallet_statuses(
                missing_wallet_ex, [norm_pair]
            )
            _bucket_wallet_rules(
                rest_wallets,
                base_asset=base_asset,
                quote_asset=quote_asset,
                wallets=wallets,
                quote_wallets=quote_wallets,
            )
    finally:
        await rest_client.close()

    return quotes, wallets, quote_wallets, clock_offsets_ms, quote_source, wallet_from_redis


def _build_route_inspection_entries(
    *,
    norm_pair: str,
    exchanges: Sequence[ExchangeId],
    quotes: dict[ExchangeId, Quote],
    strategy: ArbitrageStrategy,
    registry: ExchangeRulesRegistry,
) -> tuple[RouteInspectionEntry, ...]:
    routes: list[RouteInspectionEntry] = []
    for buy_ex in exchanges:
        for sell_ex in exchanges:
            if buy_ex == sell_ex:
                continue
            bq = quotes.get(buy_ex)
            sq = quotes.get(sell_ex)
            xfer_res = registry.is_pair_transferable(
                pair=norm_pair,
                buy_exchange=buy_ex,
                sell_exchange=sell_ex,
                require_known_wallets=True,
            )
            fee_buy = strategy.get_taker_fee(buy_ex)
            fee_sell = strategy.get_taker_fee(sell_ex)
            fees_pct = (fee_buy + fee_sell) * HUNDRED
            if bq is None or sq is None or bq.ask_price <= ZERO or sq.bid_price <= ZERO:
                routes.append(
                    RouteInspectionEntry(
                        route=f"{buy_ex}->{sell_ex}",
                        buy_ask=None,
                        sell_bid=None,
                        gross_pct=None,
                        fees_pct=fees_pct,
                        net_pct=None,
                        transferable=xfer_res.allowed,
                        block_reason=xfer_res.reason,
                    )
                )
                continue

            gross_pct = strategy.calculate_gross_spread(bq.ask_price, sq.bid_price) * HUNDRED
            net_pct = (
                strategy.calculate_net_spread(bq.ask_price, sq.bid_price, fee_buy, fee_sell)
                * HUNDRED
            )
            routes.append(
                RouteInspectionEntry(
                    route=f"{buy_ex}->{sell_ex}",
                    buy_ask=bq.ask_price,
                    sell_bid=sq.bid_price,
                    gross_pct=gross_pct,
                    fees_pct=fees_pct,
                    net_pct=net_pct,
                    transferable=xfer_res.allowed,
                    block_reason=xfer_res.reason,
                )
            )
    return tuple(routes)


async def inspect_pair_snapshot(
    pair: str,
    *,
    config_path: str | Path = "config/config.yaml",
    redis_url: str | None = None,
    live_rest: bool = False,
) -> PairInspectionSnapshot:
    """Collect live quotes, spreads, and wallet transfer status for `pair` without blocking Engine."""
    norm_pair = normalize_pair(pair)
    base_asset, quote_asset = norm_pair.split("/", 1)
    app_cfg = await _load_optional_app_config_async(config_path)
    resolved_redis_url = redis_url if redis_url is not None else (os.environ.get("REDIS_URL") or app_cfg.redis.url)
    stream_name = app_cfg.redis.stream

    exchanges = tuple(app_cfg.exchanges)
    strategy = ArbitrageStrategy(
        default_taker_fee=app_cfg.fees.default_taker_fee,
        taker_fees=app_cfg.fees.exchanges,
        exchanges=exchanges if len(exchanges) >= 2 else (ExchangeId.BINANCE, ExchangeId.BYBIT),
    )

    quotes, wallets, quote_wallets, clock_offsets_ms, quote_source, wallet_from_redis = (
        await _collect_pair_market_and_wallets(
            norm_pair=norm_pair,
            base_asset=base_asset,
            quote_asset=quote_asset,
            exchanges=exchanges,
            resolved_redis_url=resolved_redis_url,
            stream_name=stream_name,
            live_rest=live_rest,
        )
    )

    sim = app_cfg.simulation
    _, _, effective_block_suspended = app_cfg.resolve_transfer_flags()
    registry = ExchangeRulesRegistry(
        assume_withdraw_matches_deposit_when_unknown=sim.assume_withdraw_matches_deposit_when_unknown,
        default_exchange_withdraw_processing_ms=sim.withdraw_processing_ms,
        block_on_suspended_transfers=effective_block_suspended,
    )
    registry.replace_wallet_overrides(parse_wallet_overrides_mapping(sim.wallet_overrides_raw))
    registry.replace_withdrawal_fee_overrides(sim.withdrawal_fee_overrides)
    for w in wallets.values():
        registry.update_wallet_rules(w)
    for w in quote_wallets.values():
        registry.update_wallet_rules(w)

    now_ms = clock_now_ms()
    routes = _build_route_inspection_entries(
        norm_pair=norm_pair,
        exchanges=exchanges,
        quotes=quotes,
        strategy=strategy,
        registry=registry,
    )
    return PairInspectionSnapshot(
        pair=norm_pair,
        asset=base_asset,
        now_ms=now_ms,
        exchanges=exchanges,
        quotes=quotes,
        quote_source=quote_source,
        routes=routes,
        wallets=wallets,
        wallet_from_redis=wallet_from_redis,
        clock_offsets_ms=clock_offsets_ms,
    )


def format_pair_inspection(snapshot: PairInspectionSnapshot) -> str:
    """Format live market quotes, spreads, and wallet transfer status as readable terminal tables."""
    lines: list[str] = [
        f"=== Live Market & Wallet Inspector: {snapshot.pair} ===",
        f"Checked at   : {_format_ts_ms(snapshot.now_ms)}",
        f"Quote source : {snapshot.quote_source}",
        "",
        "[1] Market Quotes (Top of Book)",
        f"{'Exchange':<10} | {'Bid (Sell)':<18} | {'Ask (Buy)':<18} | {'Timestamp':<28} | {'Age (ms)':>10}",
        "-" * 96,
    ]
    for ex in snapshot.exchanges:
        q = snapshot.quotes.get(ex)
        if q is None:
            lines.append(
                f"{ex.value:<10} | {'(no data)':<18} | {'(no data)':<18} | {'n/a':<28} | {'n/a':>10}"
            )
        else:
            normalized_ts_ms = q.timestamp_ms - snapshot.clock_offsets_ms.get(ex, 0)
            age_ms = snapshot.now_ms - normalized_ts_ms
            lines.append(
                f"{ex.value:<10} | {q.bid_price!s:<18} | {q.ask_price!s:<18} | "
                f"{_format_ts_ms(normalized_ts_ms):<28} | {age_ms:>10}"
            )

    lines.extend(
        [
            "",
            "[2] Arbitrage Spreads (Decimal)",
            f"{'Route':<18} | {'Buy Ask':<14} | {'Sell Bid':<14} | {'Gross %':>10} | {'Fees %':>8} | {'Net %':>10}",
            "-" * 88,
        ]
    )
    for r in snapshot.routes:
        if r.gross_pct is None or r.net_pct is None:
            lines.append(
                f"{r.route:<18} | {'n/a':<14} | {'n/a':<14} | {'n/a':>10} | "
                f"{r.fees_pct:>7.4f}% | {'n/a':>10}"
            )
        else:
            lines.append(
                f"{r.route:<18} | {r.buy_ask!s:<14} | {r.sell_bid!s:<14} | "
                f"{r.gross_pct:>9.4f}% | {r.fees_pct:>7.4f}% | {r.net_pct:>9.4f}%"
            )

    lines.extend(
        [
            "",
            f"[3] Wallet & Transfer Status ({snapshot.asset})",
            f"{'Exchange':<10} | {'Deposit':<12} | {'Withdraw':<22} | {'Last Verified':<28} | {'Source'}",
            "-" * 120,
        ]
    )
    for ex in snapshot.exchanges:
        w = snapshot.wallets.get(ex)
        src = _wallet_source_info(ex, snapshot.wallet_from_redis and w is not None)
        if w is None:
            lines.append(f"{ex.value:<10} | {'No data':<12} | {'No data':<22} | {'n/a':<28} | {src}")
            continue
        dep_str = "Active" if w.deposit_enabled else "Suspended"
        wd_str = (
            ("Active" if w.withdraw_enabled else "Suspended")
            if w.withdraw_status_known
            else f"{'Active' if w.deposit_enabled else 'Suspended'} (mirrors Deposit)"
        )
        lines.append(
            f"{ex.value:<10} | {dep_str:<12} | {wd_str:<22} | {_format_ts_ms(w.updated_at_ms):<28} | {src}"
        )

    if snapshot.routes:
        lines.extend(["", "[4] Route Execution Eligibility"])
        for r in snapshot.routes:
            if r.transferable:
                lines.append(f"  - {r.route}: ALLOWED (transfers open)")
            else:
                lines.append(f"  - {r.route}: BLOCKED ({r.block_reason})")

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

    trades_parser = subparsers.add_parser(
        "trades",
        help="List recent persisted trades with explicit execution status.",
    )
    trades_parser.add_argument(
        "--limit",
        type=int,
        default=20,
        help="Maximum number of recent trades to display (default: 20).",
    )
    trades_parser.add_argument(
        "--status",
        choices=[s.value for s in ExecutionStatus],
        default=None,
        help="Filter trades by explicit ExecutionStatus.",
    )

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

    match args.command:
        case "profits":
            asyncio.run(print_profits(db_path=args.db_path, config_path=args.config))
            return 0
        case "trades":
            asyncio.run(
                print_trades(
                    db_path=args.db_path,
                    config_path=args.config,
                    limit=args.limit,
                    status=args.status,
                )
            )
            return 0
        case "reset":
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
        case "inspect-pair" | "monitor":
            with contextlib.suppress(KeyboardInterrupt):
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
            return 0
        case _:
            return 1


if __name__ == "__main__":
    raise SystemExit(main())
