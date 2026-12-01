"""Arbitrage Engine service entry point (Shadow Mode / Paper Trading)."""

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
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.interfaces import ExecutionEngine, MessageBus, TradeRepository
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExecutionResult, Quote
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy


def _parse_config_decimal(value: Any, field_name: str) -> Decimal:
    """Parse configuration monetary/spread fields into Decimal without float drift."""
    if isinstance(value, (float, bool)):
        msg = (
            f"Configuration field '{field_name}' must be a string or Decimal in YAML, "
            f"got {type(value).__name__}."
        )
        raise ValueError(msg)
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (str, int)):
        return Decimal(value)
    raise TypeError(f"Unsupported type {type(value).__name__} for '{field_name}'.")


def load_config(config_path: str | Path) -> dict[str, Any]:
    """Load YAML configuration from disk (called before starting the event loop)."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as file:
        data = yaml.safe_load(file)
    if not isinstance(data, dict):
        raise ValueError(f"Invalid configuration format in {path}")
    return data


async def process_quote(
    quote: Quote,
    market_state: MarketState,
    strategy: ArbitrageStrategy,
    risk_manager: RiskManager,
    executor: ExecutionEngine,
    repository: TradeRepository,
) -> ExecutionResult | None:
    """Execute the full processing pipeline for a single incoming market quote."""
    market_state.update_quote(quote)

    trade_signal = strategy.evaluate(market_state, quote.symbol)
    if trade_signal is None:
        return None

    logger.info(
        "TradeSignal detected | pair={} | route={}->{} | buy={} | sell={} | "
        "spread_net_pct={}% | est_profit_usdt={}",
        trade_signal.pair,
        trade_signal.buy_exchange,
        trade_signal.sell_exchange,
        trade_signal.buy_price,
        trade_signal.sell_price,
        trade_signal.spread_net_pct,
        trade_signal.estimated_profit_usdt,
    )

    if not risk_manager.validate(trade_signal):
        return None

    result = await executor.execute_arbitrage(trade_signal)
    await repository.save_trade(result)

    if result.success:
        logger.info(
            "Paper trade executed & saved | id={} | pair={} | route={}->{} | "
            "vol={} | buy={} | sell={} | fees_usdt={} | net_pnl_usdt={}",
            result.signal_id,
            trade_signal.pair,
            result.buy_exchange,
            result.sell_exchange,
            result.volume,
            result.executed_buy_price,
            result.executed_sell_price,
            result.fees_total_usdt,
            result.net_pnl_usdt,
        )
    else:
        logger.warning(
            "Paper trade failed & recorded | id={} | pair={} | error={}",
            result.signal_id,
            trade_signal.pair,
            result.error_message,
        )

    return result


async def run_engine(
    config: dict[str, Any],
    *,
    redis_bus: MessageBus | None = None,
    executor: ExecutionEngine | None = None,
    repository: TradeRepository | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Subscribe to `market:quotes` and run the arbitrage engine until shutdown."""
    mode = str(config.get("mode", "shadow")).lower()
    if mode != "shadow":
        raise ValueError(
            f"Unsupported execution mode '{mode}'. v0.1 strictly enforces 'shadow' mode."
        )

    exchanges: list[str] = [str(ex).lower() for ex in config.get("exchanges", ["binance", "bybit"])]
    pairs: list[str] = [str(p) for p in config.get("pairs", ["SOL/USDT", "LINK/USDT", "ARB/USDT"])]

    risk_cfg: dict[str, Any] = dict(config.get("risk", {}))
    min_spread_pct = _parse_config_decimal(
        risk_cfg.get("min_spread_pct", "0.05"),
        "risk.min_spread_pct",
    )
    max_quote_age_ms = int(risk_cfg.get("max_quote_age_ms", 2000))
    max_trades_per_min = int(risk_cfg.get("max_trades_per_min", 10))
    trade_size_usdt = _parse_config_decimal(
        risk_cfg.get("default_trade_size_usdt", "50.0"),
        "risk.default_trade_size_usdt",
    )

    fees_cfg: dict[str, Any] = dict(config.get("fees", {}))
    default_taker_fee = _parse_config_decimal(
        fees_cfg.get("default_taker_fee", "0.001"),
        "fees.default_taker_fee",
    )
    exchange_fees: dict[str, Decimal] = {
        str(ex).lower(): _parse_config_decimal(val, f"fees.exchanges.{ex}")
        for ex, val in dict(fees_cfg.get("exchanges", {})).items()
    }

    storage_cfg: dict[str, Any] = dict(config.get("storage", {}))
    db_path = os.environ.get("DB_PATH") or str(storage_cfg.get("db_path", "data/trades.db"))

    redis_cfg: dict[str, Any] = dict(config.get("redis", {}))
    redis_url = os.environ.get("REDIS_URL") or str(
        redis_cfg.get("url", "redis://localhost:6379/0")
    )
    stream_name = str(redis_cfg.get("stream", "market:quotes"))

    owns_bus = redis_bus is None
    bus: MessageBus = (
        redis_bus
        if redis_bus is not None
        else RedisBus(redis_url=redis_url, stream=stream_name)
    )

    owns_repo = repository is None
    repo: TradeRepository = (
        repository
        if repository is not None
        else SqliteRepository(db_path=db_path)
    )
    if isinstance(repo, SqliteRepository):
        await repo.initialize()

    exec_engine: ExecutionEngine = (
        executor
        if executor is not None
        else PaperExecutor(
            trade_size_usdt=trade_size_usdt,
            default_taker_fee=default_taker_fee,
            taker_fees=exchange_fees,
            exchanges=exchanges,
            pairs=pairs,
        )
    )

    market_state = MarketState()
    strategy = ArbitrageStrategy(
        min_spread_pct=min_spread_pct,
        max_quote_age_ms=max_quote_age_ms,
        trade_size_usdt=trade_size_usdt,
        default_taker_fee=default_taker_fee,
        taker_fees=exchange_fees,
        exchanges=exchanges,
    )
    risk_manager = RiskManager(
        min_spread_pct=min_spread_pct,
        max_trades_per_min=max_trades_per_min,
        trade_size_usdt=trade_size_usdt,
    )

    shutdown_event = stop_event if stop_event is not None else asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handle_shutdown(sig: signal.Signals) -> None:
        if not shutdown_event.is_set():
            logger.info("Received signal {}; shutting down Engine gracefully...", sig.name)
            shutdown_event.set()

    if stop_event is None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handle_shutdown, sig)
            except NotImplementedError:
                logger.warning("Signal handler registration not supported for {}", sig.name)

    in_flight_trade: asyncio.Task[ExecutionResult | None] | None = None

    async def _quote_loop() -> None:
        nonlocal in_flight_trade
        quote_iter = bus.subscribe_quotes()
        try:
            async for quote in quote_iter:
                if shutdown_event.is_set():
                    break
                in_flight_trade = asyncio.create_task(
                    process_quote(
                        quote=quote,
                        market_state=market_state,
                        strategy=strategy,
                        risk_manager=risk_manager,
                        executor=exec_engine,
                        repository=repo,
                    )
                )
                await asyncio.shield(in_flight_trade)
                in_flight_trade = None
                if shutdown_event.is_set():
                    break
        finally:
            aclose_fn = getattr(quote_iter, "aclose", None)
            if callable(aclose_fn):
                await aclose_fn()

    async def _shutdown_watcher(target_task: asyncio.Task[None]) -> None:
        await shutdown_event.wait()
        if not target_task.done():
            target_task.cancel()

    logger.info(
        "Engine started (Shadow Mode) | exchanges={} | pairs={} | min_spread_pct={}% | "
        "trade_size_usdt={} | max_trades_per_min={} | stream={} | db={}",
        exchanges,
        pairs,
        min_spread_pct,
        trade_size_usdt,
        max_trades_per_min,
        stream_name,
        db_path,
    )

    try:
        async with asyncio.TaskGroup() as tg:
            consumer_task = tg.create_task(_quote_loop(), name="engine-quote-consumer")
            watcher_task = tg.create_task(
                _shutdown_watcher(consumer_task),
                name="engine-shutdown-watcher",
            )
            consumer_task.add_done_callback(
                lambda _t: watcher_task.cancel() if not watcher_task.done() else None
            )
    except* asyncio.CancelledError:
        logger.info("Engine quote stream cancelled during shutdown")
    finally:
        if in_flight_trade is not None and not in_flight_trade.done():
            logger.info("Awaiting in-flight paper trade persistence before exit...")
            await in_flight_trade
        if owns_repo and isinstance(repo, SqliteRepository):
            await repo.close()
        if owns_bus and isinstance(bus, RedisBus):
            await bus.close()
        logger.info("Engine shut down cleanly")


def main() -> None:
    """CLI entry point for the Arbitrage Engine service."""
    config_path = os.environ.get("CONFIG_PATH", "config/config.yaml")
    config = load_config(config_path)
    try:
        asyncio.run(run_engine(config))
    except KeyboardInterrupt:
        logger.info("Engine interrupted via keyboard")


if __name__ == "__main__":
    main()
