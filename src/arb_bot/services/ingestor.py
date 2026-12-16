"""Market data Ingestor service entry point."""

import asyncio
import os
import signal
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from loguru import logger

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.config_loader import load_app_config
from arb_bot.adapters.exchanges.base_ws import BaseWebSocketFeed
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.exchanges.rest_prober import RestLatencyProber, RestProbeStats
from arb_bot.clock import monotonic_ms
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import DomainError
from arb_bot.core.interfaces import ExchangeFeed, MessageBus
from arb_bot.core.models import ExchangeTelemetry, OrderBookSnapshot, Quote
from arb_bot.core.types import ExchangeId
from arb_bot.services.telemetry_sync import merge_exchange_telemetry, publish_merged_telemetry
from arb_bot.services.wiring import register_shutdown_signals, touch_healthcheck_file

_BUS_ERRORS = (OSError, ValueError, DomainError)


def build_feeds(
    config: AppConfig | Mapping[str, Any],
    *,
    clock_offset_provider: Callable[[ExchangeId], int | None] | None = None,
) -> list[ExchangeFeed]:
    app_cfg = config if isinstance(config, AppConfig) else AppConfig.from_mapping(config)
    pairs = list(app_cfg.pairs)
    sim = app_cfg.simulation

    feeds: list[ExchangeFeed] = []
    for exchange in app_cfg.exchanges:
        if exchange is ExchangeId.BINANCE:
            feeds.append(
                BinanceFeed(
                    pairs=pairs,
                    depth_update_ms=sim.binance_depth_update_ms,
                    enable_realtime_bbo=sim.binance_realtime_bbo_overlay,
                    max_ws_rtt_ms=sim.max_ws_rtt_ms,
                    clock_offset_provider=clock_offset_provider,
                )
            )
        elif exchange is ExchangeId.BYBIT:
            feeds.append(
                BybitFeed(
                    pairs=pairs,
                    max_ws_rtt_ms=sim.max_ws_rtt_ms,
                    clock_offset_provider=clock_offset_provider,
                )
            )
        else:
            logger.warning("Unknown exchange '{}' in configuration; skipping", exchange)

    if not feeds:
        raise ValueError("No valid exchange feeds configured.")
    return feeds


async def _publish_feed_telemetry_once(
    feed: ExchangeFeed,
    bus: MessageBus,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    metrics = feed.get_latency_metrics()
    if metrics is None:
        return
    rest_telem = rest_prober.get_telemetry(metrics.exchange) if rest_prober is not None else None
    try:
        await publish_merged_telemetry(bus, ws_telemetry=metrics, rest_telemetry=rest_telem)
    except _BUS_ERRORS as exc:
        logger.debug("Latency telemetry publish skipped for {}: {}", type(feed).__name__, exc)


async def _feed_telemetry_heartbeat(
    feeds: list[ExchangeFeed],
    bus: MessageBus,
    stop_event: asyncio.Event,
    *,
    interval_s: float = 1.0,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    healthcheck_file = os.environ.get("HEALTHCHECK_FILE")
    last_heartbeat_mono_ms: int | None = None
    while not stop_event.is_set():
        for feed in feeds:
            await _publish_feed_telemetry_once(feed, bus, rest_prober=rest_prober)
        now_mono_ms = monotonic_ms()
        if (
            healthcheck_file
            and (last_heartbeat_mono_ms is None or (now_mono_ms - last_heartbeat_mono_ms) >= 5_000)
        ):
            last_heartbeat_mono_ms = now_mono_ms
            await touch_healthcheck_file(healthcheck_file, clock_now_ms())
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
        except TimeoutError:
            continue


def _evict_oldest_queued_item(
    publish_queue: asyncio.Queue[tuple[Quote, OrderBookSnapshot | None] | None],
) -> bool:
    if not publish_queue.full():
        return False
    try:
        publish_queue.get_nowait()
        publish_queue.task_done()
        return True
    except asyncio.QueueEmpty:
        return False


async def _run_publisher_worker(
    feed: ExchangeFeed,
    bus: MessageBus,
    publish_queue: asyncio.Queue[tuple[Quote, OrderBookSnapshot | None] | None],
    *,
    feed_name: str,
    latency_publish_interval_ms: int,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    last_latency_pub_ms = 0
    while True:
        item = await publish_queue.get()
        try:
            if item is None:
                return
            quote, orderbook = item
            try:
                await bus.publish_quote(quote, orderbook=orderbook)
            except asyncio.CancelledError:
                raise
            except _BUS_ERRORS as exc:
                logger.warning("Failed to publish quote from {} to Redis: {}", feed_name, exc)
                continue
            now_mono_ms = monotonic_ms()
            if now_mono_ms - last_latency_pub_ms >= latency_publish_interval_ms:
                await _publish_feed_telemetry_once(feed, bus, rest_prober=rest_prober)
                last_latency_pub_ms = now_mono_ms
        finally:
            publish_queue.task_done()


async def _stop_publisher_worker(
    publisher_task: asyncio.Task[None],
    publish_queue: asyncio.Queue[tuple[Quote, OrderBookSnapshot | None] | None],
    stop_event: asyncio.Event,
    *,
    feed_name: str,
) -> None:
    if publisher_task.done():
        if not publisher_task.cancelled():
            exc = publisher_task.exception()
            if exc is not None:
                logger.error("Publisher worker for {} exited abnormally: {}", feed_name, exc)
        return
    if stop_event.is_set():
        publisher_task.cancel()
    else:
        _evict_oldest_queued_item(publish_queue)
        try:
            publish_queue.put_nowait(None)
        except asyncio.QueueFull:
            publisher_task.cancel()
    try:
        await publisher_task
    except asyncio.CancelledError:
        pass
    except _BUS_ERRORS as exc:
        logger.debug("Publisher worker for {} exited with error: {}", feed_name, exc)


async def _pump_feed(
    feed: ExchangeFeed,
    bus: MessageBus,
    stop_event: asyncio.Event,
    *,
    latency_publish_interval_ms: int = 1000,
    publish_queue_maxsize: int = 2048,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    feed_name = type(feed).__name__
    logger.info("Starting feed pump for {}", feed_name)
    publish_queue: asyncio.Queue[tuple[Quote, OrderBookSnapshot | None] | None] = asyncio.Queue(
        maxsize=max(1, publish_queue_maxsize)
    )
    dropped_count = 0

    publisher_task = asyncio.create_task(
        _run_publisher_worker(
            feed,
            bus,
            publish_queue,
            feed_name=feed_name,
            latency_publish_interval_ms=latency_publish_interval_ms,
            rest_prober=rest_prober,
        ),
        name=f"{feed_name}-redis-publisher",
    )
    try:
        async for quote in feed.stream_quotes():
            if stop_event.is_set():
                break
            if publisher_task.done():
                publisher_task.result()
                raise RuntimeError(f"Publisher worker for {feed_name} exited unexpectedly")
            orderbook = feed.get_latest_orderbook(quote.symbol)
            if _evict_oldest_queued_item(publish_queue):
                dropped_count += 1
                if dropped_count == 1 or dropped_count % 500 == 0:
                    logger.warning(
                        "Backpressure on {} publish queue (maxsize={}); dropped {} stale quotes",
                        feed_name,
                        publish_queue.maxsize,
                        dropped_count,
                    )
            publish_queue.put_nowait((quote, orderbook))
    except asyncio.CancelledError:
        logger.info("Feed pump cancelled for {}", feed_name)
        raise
    finally:
        await _stop_publisher_worker(publisher_task, publish_queue, stop_event, feed_name=feed_name)
        await feed.disconnect()
        await _publish_feed_telemetry_once(feed, bus, rest_prober=rest_prober)
        logger.info("Stopped feed pump for {}", feed_name)


async def _sync_rules_and_wallets_once(
    client: PublicExchangeRestClient,
    bus: MessageBus,
    exchanges: Sequence[ExchangeId],
    pairs: Sequence[str],
) -> None:
    try:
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
                logger.warning("Suspended wallet transfers detected via REST | {}", ", ".join(suspended))
        elif exchanges and pairs:
            logger.warning(
                "REST metadata sync returned 0 wallet statuses for exchanges={}",
                [ex.value for ex in exchanges],
            )
        wallets_by_ex: dict[str, int] = {}
        for w in wallets:
            wallets_by_ex[w.exchange.value] = wallets_by_ex.get(w.exchange.value, 0) + 1
        logger.info(
            "Synced REST exchange metadata | symbol_rules={} | wallet_statuses={} ({}) | rest_rtts={}",
            len(rules),
            len(wallets),
            wallets_by_ex,
            rtts,
        )
    except _BUS_ERRORS as exc:
        logger.warning("REST metadata sync iteration failed (retrying later): {}", exc)


async def _rest_latency_probe_loop(
    prober: RestLatencyProber,
    feeds: Sequence[ExchangeFeed],
    bus: MessageBus,
    stop_event: asyncio.Event,
) -> None:
    seen_first_sample: set[ExchangeId] = set()
    cycle_count = 0

    async def _on_probe_cycle(stats_by_exchange: dict[ExchangeId, RestProbeStats]) -> None:
        nonlocal cycle_count
        cycle_count += 1
        ws_by_exchange = {
            m.exchange: m for feed in feeds if (m := feed.get_latency_metrics()) is not None
        }
        existing_lat: dict[ExchangeId, ExchangeTelemetry] = {}
        if any(ex_id not in ws_by_exchange for ex_id in prober.exchanges):
            try:
                existing_lat = await bus.fetch_exchange_telemetries()
            except _BUS_ERRORS as exc:
                logger.debug("Existing telemetry fetch skipped during REST probe: {}", exc)

        for ex_id in prober.exchanges:
            merged = merge_exchange_telemetry(
                ws_by_exchange.get(ex_id) or existing_lat.get(ex_id),
                prober.get_telemetry(ex_id),
            )
            if merged is not None:
                try:
                    await bus.publish_exchange_telemetry(merged)
                except _BUS_ERRORS as exc:
                    logger.debug("REST probe telemetry publish skipped for {}: {}", ex_id.value, exc)

            stats = stats_by_exchange.get(ex_id)
            if stats is not None and stats.median_rtt_ms is not None:
                is_first = ex_id not in seen_first_sample
                seen_first_sample.add(ex_id)
                if is_first or cycle_count % 30 == 0:
                    logger.info(
                        "REST RTT probe | exchange={} | median_ms={:.2f} | p95_ms={:.2f} | "
                        "samples={} | errors={} | clock_offset_ms={}",
                        ex_id.value,
                        stats.median_rtt_ms,
                        stats.p95_rtt_ms if stats.p95_rtt_ms is not None else stats.median_rtt_ms,
                        stats.sample_count,
                        stats.error_count,
                        stats.clock_offset_ms,
                    )

    await prober.run(stop_event, on_cycle=_on_probe_cycle)


async def _rest_metadata_loop(
    config: AppConfig,
    bus: MessageBus,
    stop_event: asyncio.Event,
    *,
    rest_client: PublicExchangeRestClient | None = None,
) -> None:
    exchanges = list(config.exchanges)
    pairs = list(config.pairs)
    interval_s = float(config.simulation.rest_metadata_sync_interval_s)
    client = rest_client or PublicExchangeRestClient()
    owns_client = rest_client is None
    try:
        while not stop_event.is_set():
            await _sync_rules_and_wallets_once(client, bus, exchanges, pairs)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
            except TimeoutError:
                continue
    except asyncio.CancelledError:
        logger.info("REST metadata sync loop cancelled")
        raise
    finally:
        if owns_client:
            await client.close()


async def run_ingestor(
    config: AppConfig | Mapping[str, Any],
    *,
    rest_client: PublicExchangeRestClient | None = None,
    rest_prober: RestLatencyProber | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Run all configured exchange feeds, REST prober, and metadata sync until shutdown."""
    app_cfg = config if isinstance(config, AppConfig) else AppConfig.from_mapping(config)
    redis_url = os.environ.get("REDIS_URL") or app_cfg.redis.url
    stream_name = app_cfg.redis.stream
    rest_metadata_enabled = app_cfg.simulation.rest_metadata_sync
    rest_prober_enabled = (rest_prober is not None) or app_cfg.simulation.enabled

    bus: MessageBus = RedisBus(redis_url=redis_url, stream=stream_name)
    active_prober: RestLatencyProber | None = (
        rest_prober
        or (
            RestLatencyProber(
                exchanges=app_cfg.exchanges,
                probe_interval_ms=app_cfg.simulation.rest_probe_interval_ms,
                window_size=app_cfg.simulation.rest_probe_window_size,
                timeout_ms=app_cfg.simulation.rest_probe_timeout_ms,
                stale_threshold_ms=app_cfg.simulation.telemetry_ttl_ms,
                clock_offset_window_size=app_cfg.simulation.clock_offset_window_size,
            )
            if rest_prober_enabled
            else None
        )
    )

    def _clock_offset_provider(ex_id: ExchangeId) -> int | None:
        return active_prober.get_stats(ex_id).clock_offset_ms if active_prober is not None else None

    feeds = build_feeds(app_cfg)
    for feed in feeds:
        if isinstance(feed, BaseWebSocketFeed):
            feed.set_clock_offset_provider(_clock_offset_provider)

    register_signals = stop_event is None
    if stop_event is None:
        stop_event = asyncio.Event()
    if register_signals:
        loop = asyncio.get_running_loop()

        def _handle_shutdown(sig: signal.Signals) -> None:
            if not stop_event.is_set():
                logger.info("Received signal {}; initiating graceful shutdown...", sig.name)
                stop_event.set()

        register_shutdown_signals(loop, _handle_shutdown)

    async def _shutdown_watcher(tasks: list[asyncio.Task[None]]) -> None:
        await stop_event.wait()
        for feed in feeds:
            await feed.disconnect()
        for task in tasks:
            if not task.done():
                task.cancel()

    logger.info(
        "Ingestor started | exchanges={} | pairs={} | redis_stream={} | rest_metadata_sync={} | rest_latency_prober={}",
        [ex.value for ex in app_cfg.exchanges],
        list(app_cfg.pairs),
        stream_name,
        rest_metadata_enabled,
        rest_prober_enabled,
    )

    try:
        async with asyncio.TaskGroup() as tg:
            pump_tasks = [
                tg.create_task(
                    _pump_feed(feed, bus, stop_event, rest_prober=active_prober),
                    name=type(feed).__name__,
                )
                for feed in feeds
            ]
            pump_tasks.append(
                tg.create_task(
                    _feed_telemetry_heartbeat(feeds, bus, stop_event, rest_prober=active_prober),
                    name="feed-telemetry-heartbeat",
                )
            )
            if active_prober is not None:
                pump_tasks.append(
                    tg.create_task(
                        _rest_latency_probe_loop(active_prober, feeds, bus, stop_event),
                        name="rest-latency-prober",
                    )
                )
            if rest_metadata_enabled:
                pump_tasks.append(
                    tg.create_task(
                        _rest_metadata_loop(app_cfg, bus, stop_event, rest_client=rest_client),
                        name="rest-metadata-sync",
                    )
                )
            watcher_task = tg.create_task(_shutdown_watcher(pump_tasks), name="shutdown-watcher")
            for task in pump_tasks:
                task.add_done_callback(
                    lambda _t: watcher_task.cancel()
                    if all(pt.done() for pt in pump_tasks) and not watcher_task.done()
                    else None
                )
    except* asyncio.CancelledError:
        logger.info("Ingestor tasks cancelled during shutdown")
    finally:
        try:
            await bus.close()
        except _BUS_ERRORS as exc:
            logger.warning("Error closing message bus during Ingestor shutdown: {}", exc)
        logger.info("Ingestor shut down cleanly")


def main() -> None:
    config_path = os.environ.get("CONFIG_PATH", "config/config.yaml")
    app_config = load_app_config(config_path)
    try:
        asyncio.run(run_ingestor(app_config))
    except KeyboardInterrupt:
        logger.info("Ingestor interrupted via keyboard")


if __name__ == "__main__":
    main()
