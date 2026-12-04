"""Market data Ingestor service entry point."""

import asyncio
import os
from pathlib import Path
import signal
import time
from typing import Any

from loguru import logger
import yaml

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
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
    sim_cfg = dict(config.get("simulation", {}))
    use_l2 = bool(sim_cfg.get("use_l2_orderbook", False))
    quote_refresh_interval_ms = max(0, int(sim_cfg.get("quote_refresh_interval_ms", 0)))
    max_ws_rtt_ms = max(100, int(sim_cfg.get("max_ws_rtt_ms", 1500)))
    binance_depth_update_ms = int(sim_cfg.get("binance_depth_update_ms", 100))

    feeds: list[ExchangeFeed] = []
    for exchange in exchanges:
        if exchange == "binance":
            feeds.append(
                BinanceFeed(
                    pairs=pairs,
                    stream_type="depth20" if use_l2 else "bookTicker",
                    depth_update_ms=binance_depth_update_ms,
                    quote_refresh_interval_ms=quote_refresh_interval_ms,
                    max_ws_rtt_ms=max_ws_rtt_ms,
                )
            )
        elif exchange == "bybit":
            feeds.append(
                BybitFeed(
                    pairs=pairs,
                    topic_type="orderbook.50" if use_l2 else "orderbook.1",
                    quote_refresh_interval_ms=quote_refresh_interval_ms,
                    max_ws_rtt_ms=max_ws_rtt_ms,
                )
            )
        else:
            logger.warning("Unknown exchange '{}' in configuration; skipping", exchange)

    if not feeds:
        raise ValueError("No valid exchange feeds configured.")
    return feeds


async def _publish_feed_telemetry_once(
    feed: ExchangeFeed,
    bus: RedisBus,
    shared_rest_rtts: dict[str, int] | None = None,
) -> None:
    """Publish current WebSocket health and RTT metrics for `feed` to Redis."""
    get_latency_fn = getattr(feed, "get_latency_metrics", None)
    if not callable(get_latency_fn):
        return
    metrics = get_latency_fn()
    if not isinstance(metrics, dict) or not metrics.get("exchange"):
        return
    ex_key = str(metrics["exchange"]).lower()
    payload = dict(metrics)
    if shared_rest_rtts is not None and ex_key in shared_rest_rtts:
        payload["rest_rtt_ms"] = shared_rest_rtts[ex_key]
    try:
        await bus.publish_exchange_latency(ex_key, payload)
    except Exception as exc:
        logger.debug("Latency telemetry publish skipped for {}: {}", type(feed).__name__, exc)


async def _feed_telemetry_heartbeat(
    feeds: list[ExchangeFeed],
    bus: RedisBus,
    stop_event: asyncio.Event,
    *,
    interval_s: float = 1.0,
    shared_rest_rtts: dict[str, int] | None = None,
) -> None:
    """Continuously publish feed health/RTT telemetry even when a stream is silent/reconnecting."""
    try:
        while not stop_event.is_set():
            for feed in feeds:
                await _publish_feed_telemetry_once(feed, bus, shared_rest_rtts=shared_rest_rtts)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
            except TimeoutError:
                continue
    except asyncio.CancelledError:
        raise


async def _pump_feed(
    feed: ExchangeFeed,
    bus: RedisBus,
    stop_event: asyncio.Event,
    *,
    latency_publish_interval_ms: int = 1000,
    shared_rest_rtts: dict[str, int] | None = None,
) -> None:
    """Stream quotes (and L2 orderbooks when available) and publish them to RedisBus."""
    feed_name = type(feed).__name__
    logger.info("Starting feed pump for {}", feed_name)
    last_latency_pub_ms = 0
    get_latency_fn = getattr(feed, "get_latency_metrics", None)
    get_orderbook_fn = getattr(feed, "get_latest_orderbook", None)
    try:
        async for quote in feed.stream_quotes():
            if stop_event.is_set():
                break
            orderbook = (
                get_orderbook_fn(quote.symbol)
                if callable(get_orderbook_fn)
                else None
            )
            if orderbook is not None:
                await bus.publish_quote(quote, orderbook=orderbook)
            else:
                await bus.publish_quote(quote)
            if callable(get_latency_fn):
                now_mono_ms = time.monotonic_ns() // 1_000_000
                if now_mono_ms - last_latency_pub_ms >= latency_publish_interval_ms:
                    await _publish_feed_telemetry_once(
                        feed,
                        bus,
                        shared_rest_rtts=shared_rest_rtts,
                    )
                    last_latency_pub_ms = now_mono_ms
    except asyncio.CancelledError:
        logger.info("Feed pump cancelled for {}", feed_name)
        raise
    finally:
        await feed.disconnect()
        await _publish_feed_telemetry_once(feed, bus, shared_rest_rtts=shared_rest_rtts)
        logger.info("Stopped feed pump for {}", feed_name)


async def _rest_metadata_loop(
    config: dict[str, Any],
    bus: RedisBus,
    stop_event: asyncio.Event,
    *,
    rest_client: PublicExchangeRestClient | None = None,
    shared_rest_rtts: dict[str, int] | None = None,
) -> None:
    """Periodically fetch public REST symbol filters, wallet status, and REST RTT."""
    exchanges: list[str] = [str(ex).lower() for ex in config.get("exchanges", [])]
    pairs: list[str] = [str(p) for p in config.get("pairs", [])]
    sim_cfg = dict(config.get("simulation", {}))
    metadata_interval_s = max(10, int(sim_cfg.get("rest_metadata_sync_interval_s", 60)))
    probe_interval_s = max(5, int(sim_cfg.get("rest_rtt_probe_interval_s", 15)))

    client = rest_client or PublicExchangeRestClient()
    owns_client = rest_client is None
    last_rules_sync_s = -metadata_interval_s
    last_rtt_probe_s = -probe_interval_s

    try:
        while not stop_event.is_set():
            now_mono_s = time.monotonic()
            if (now_mono_s - last_rules_sync_s) >= metadata_interval_s:
                last_rules_sync_s = now_mono_s
                rules, rtts = await client.fetch_symbol_rules(exchanges, pairs)
                if rules:
                    await bus.publish_exchange_rules(rules)
                wallets = await client.fetch_wallet_statuses(exchanges, pairs)
                if wallets:
                    await bus.publish_wallet_statuses(wallets)
                    suspended = [
                        f"{w.exchange}:{w.asset}(dep={w.deposit_enabled},wd={w.withdraw_enabled})"
                        for w in wallets
                        if not w.deposit_enabled or not w.withdraw_enabled
                    ]
                    if suspended:
                        logger.warning(
                            "Suspended wallet transfers detected via REST | {}",
                            ", ".join(suspended),
                        )
                logger.info(
                    "Synced REST exchange metadata | symbol_rules={} | wallet_statuses={} | rest_rtts={}",
                    len(rules),
                    len(wallets),
                    rtts,
                )
                now_ms = time.time_ns() // 1_000_000
                existing_lat = await bus.fetch_exchange_latencies()
                for ex, rtt_ms in rtts.items():
                    if shared_rest_rtts is not None:
                        shared_rest_rtts[ex] = rtt_ms
                    merged = dict(existing_lat.get(ex, {}))
                    merged.setdefault("updated_at_ms", 0)
                    merged.update({"exchange": ex, "rest_rtt_ms": rtt_ms, "rest_updated_at_ms": now_ms})
                    await bus.publish_exchange_latency(ex, merged)
            elif (now_mono_s - last_rtt_probe_s) >= probe_interval_s:
                last_rtt_probe_s = now_mono_s
                rtts_list = await asyncio.gather(*(client.probe_rest_rtt(ex) for ex in exchanges))
                now_ms = time.time_ns() // 1_000_000
                existing_lat = await bus.fetch_exchange_latencies()
                for ex, rtt_ms in zip(exchanges, rtts_list, strict=True):
                    if rtt_ms is None:
                        continue
                    if shared_rest_rtts is not None:
                        shared_rest_rtts[ex] = rtt_ms
                    merged = dict(existing_lat.get(ex, {}))
                    merged.setdefault("updated_at_ms", 0)
                    merged.update({"exchange": ex, "rest_rtt_ms": rtt_ms, "rest_updated_at_ms": now_ms})
                    await bus.publish_exchange_latency(ex, merged)

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=float(min(probe_interval_s, 5)))
            except TimeoutError:
                continue
    except asyncio.CancelledError:
        logger.info("REST metadata sync loop cancelled")
        raise
    finally:
        if owns_client:
            await client.close()


async def run_ingestor(
    config: dict[str, Any],
    *,
    rest_client: PublicExchangeRestClient | None = None,
) -> None:
    """Run all configured exchange feeds and publish quotes until shutdown."""
    redis_cfg = config.get("redis", {})
    redis_url = os.environ.get("REDIS_URL") or str(
        redis_cfg.get("url", "redis://localhost:6379/0")
    )
    stream_name = str(redis_cfg.get("stream", "market:quotes"))
    sim_cfg = dict(config.get("simulation", {}))
    rest_metadata_enabled = bool(sim_cfg.get("rest_metadata_sync", True))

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
        "Ingestor started | exchanges={} | pairs={} | redis_stream={} | rest_metadata_sync={}",
        config.get("exchanges", []),
        config.get("pairs", []),
        stream_name,
        rest_metadata_enabled,
    )

    shared_rest_rtts: dict[str, int] = {}
    try:
        async with asyncio.TaskGroup() as tg:
            pump_tasks = [
                tg.create_task(
                    _pump_feed(feed, bus, stop_event, shared_rest_rtts=shared_rest_rtts),
                    name=type(feed).__name__,
                )
                for feed in feeds
            ]
            pump_tasks.append(
                tg.create_task(
                    _feed_telemetry_heartbeat(
                        feeds,
                        bus,
                        stop_event,
                        shared_rest_rtts=shared_rest_rtts,
                    ),
                    name="feed-telemetry-heartbeat",
                )
            )
            if rest_metadata_enabled:
                pump_tasks.append(
                    tg.create_task(
                        _rest_metadata_loop(
                            config,
                            bus,
                            stop_event,
                            rest_client=rest_client,
                            shared_rest_rtts=shared_rest_rtts,
                        ),
                        name="rest-metadata-sync",
                    )
                )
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
