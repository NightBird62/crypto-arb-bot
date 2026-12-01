"""Market data Ingestor service entry point."""

import asyncio
import os
from pathlib import Path
import signal
from typing import Any

from loguru import logger
import yaml

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.core.interfaces import ExchangeFeed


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


def build_feeds(config: dict[str, Any]) -> list[ExchangeFeed]:
    """Instantiate configured exchange WebSocket feeds."""
    pairs: list[str] = list(config.get("pairs", []))
    exchanges: list[str] = [str(ex).lower() for ex in config.get("exchanges", [])]

    feeds: list[ExchangeFeed] = []
    for exchange in exchanges:
        if exchange == "binance":
            feeds.append(BinanceFeed(pairs=pairs))
        elif exchange == "bybit":
            feeds.append(BybitFeed(pairs=pairs))
        else:
            logger.warning("Unknown exchange '{}' in configuration; skipping", exchange)

    if not feeds:
        raise ValueError("No valid exchange feeds configured.")
    return feeds


async def _pump_feed(
    feed: ExchangeFeed,
    bus: RedisBus,
    stop_event: asyncio.Event,
) -> None:
    """Stream quotes from a single exchange feed and publish them to RedisBus."""
    feed_name = type(feed).__name__
    logger.info("Starting feed pump for {}", feed_name)
    try:
        async for quote in feed.stream_quotes():
            if stop_event.is_set():
                break
            await bus.publish_quote(quote)
    except asyncio.CancelledError:
        logger.info("Feed pump cancelled for {}", feed_name)
        raise
    finally:
        await feed.disconnect()
        logger.info("Stopped feed pump for {}", feed_name)


async def run_ingestor(config: dict[str, Any]) -> None:
    """Run all configured exchange feeds and publish quotes until shutdown."""
    redis_cfg = config.get("redis", {})
    redis_url = os.environ.get("REDIS_URL") or str(
        redis_cfg.get("url", "redis://localhost:6379/0")
    )
    stream_name = str(redis_cfg.get("stream", "market:quotes"))

    bus = RedisBus(redis_url=redis_url, stream=stream_name)
    feeds = build_feeds(config)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()

    def _handle_shutdown(sig: signal.Signals) -> None:
        if not stop_event.is_set():
            logger.info("Received signal {}; initiating graceful shutdown...", sig.name)
            stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_shutdown, sig)
        except NotImplementedError:
            logger.warning("Signal handler registration not supported for {}", sig.name)

    async def _shutdown_watcher(tasks: list[asyncio.Task[None]]) -> None:
        await stop_event.wait()
        for feed in feeds:
            await feed.disconnect()
        for task in tasks:
            if not task.done():
                task.cancel()

    logger.info(
        "Ingestor started | exchanges={} | pairs={} | redis_stream={}",
        config.get("exchanges", []),
        config.get("pairs", []),
        stream_name,
    )

    try:
        async with asyncio.TaskGroup() as tg:
            pump_tasks = [
                tg.create_task(_pump_feed(feed, bus, stop_event), name=type(feed).__name__)
                for feed in feeds
            ]
            watcher_task = tg.create_task(
                _shutdown_watcher(pump_tasks),
                name="shutdown-watcher",
            )
            # Cancel watcher automatically if all pump tasks finish naturally
            for task in pump_tasks:
                task.add_done_callback(
                    lambda _t: watcher_task.cancel()
                    if all(pt.done() for pt in pump_tasks) and not watcher_task.done()
                    else None
                )
    except* asyncio.CancelledError:
        logger.info("Ingestor tasks cancelled during shutdown")
    finally:
        await bus.close()
        logger.info("Ingestor shut down cleanly")


def main() -> None:
    """CLI entry point for the Ingestor service."""
    config_path = os.environ.get("CONFIG_PATH", "config/config.yaml")
    config = load_config(config_path)
    try:
        asyncio.run(run_ingestor(config))
    except KeyboardInterrupt:
        logger.info("Ingestor interrupted via keyboard")


if __name__ == "__main__":
    main()
