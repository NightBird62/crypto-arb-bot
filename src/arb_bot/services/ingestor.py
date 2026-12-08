"""Market data Ingestor service entry point."""

import asyncio
from collections import deque
from collections.abc import Mapping
from dataclasses import replace
import os
import signal
import sys
import time
from typing import Any

from loguru import logger
from redis.exceptions import RedisError

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.config_loader import load_app_config, load_raw_config
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.exchanges.rest_metadata import (
    PublicExchangeRestClient,
    RestTimeProbeResult,
)
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import DomainError
from arb_bot.core.interfaces import ExchangeFeed, MessageBus
from arb_bot.core.models import ExchangeTelemetry, OrderBookSnapshot, Quote
from arb_bot.core.types import ExchangeId, median_int

load_config = load_raw_config

_BUS_ERRORS = (RedisError, OSError, TimeoutError, ConnectionError, ValueError, DomainError)


class RestTelemetryTracker:
    """Maintains per-exchange rolling REST RTT and median clock-offset windows."""

    def __init__(
        self,
        *,
        rtt_window_size: int = 25,
        clock_offset_window_size: int = 9,
    ) -> None:
        if rtt_window_size < 1:
            raise ValueError("rtt_window_size must be at least 1.")
        if clock_offset_window_size < 1:
            raise ValueError("clock_offset_window_size must be at least 1.")
        self._rtt_window_size = rtt_window_size
        self._clock_offset_window_size = clock_offset_window_size
        self._rtt_windows: dict[ExchangeId, deque[int]] = {}
        self._offset_windows: dict[ExchangeId, deque[int]] = {}
        self._updated_at_ms: dict[ExchangeId, int] = {}

    def record_probe(
        self,
        exchange: ExchangeId | str,
        *,
        rtt_ms: int,
        clock_offset_ms: int | None = None,
        timestamp_ms: int | None = None,
    ) -> ExchangeTelemetry:
        """Record a REST /time probe sample and return typed ExchangeTelemetry."""
        ex_key = ExchangeId.parse(exchange)
        ts_ms = timestamp_ms if timestamp_ms is not None else (time.time_ns() // 1_000_000)
        rtt_win = self._rtt_windows.setdefault(ex_key, deque(maxlen=self._rtt_window_size))
        rtt_win.append(int(rtt_ms))
        if clock_offset_ms is not None:
            off_win = self._offset_windows.setdefault(
                ex_key,
                deque(maxlen=self._clock_offset_window_size),
            )
            off_win.append(int(clock_offset_ms))
        self._updated_at_ms[ex_key] = int(ts_ms)
        telemetry = self.get_telemetry(ex_key)
        assert telemetry is not None
        return telemetry

    def get_telemetry(self, exchange: ExchangeId | str) -> ExchangeTelemetry | None:
        """Return latest REST RTT, rolling RTT window, and rolling median clock offset."""
        ex_key = ExchangeId.parse(exchange)
        rtt_win = self._rtt_windows.get(ex_key)
        if not rtt_win:
            return None
        off_win = self._offset_windows.get(ex_key)
        return ExchangeTelemetry(
            exchange=ex_key,
            rest_rtt_ms=int(rtt_win[-1]),
            rest_rtt_samples=tuple(int(v) for v in rtt_win),
            clock_offset_ms=median_int(list(off_win)) if off_win else None,
            rest_updated_at_ms=int(self._updated_at_ms.get(ex_key, 0)),
        )


def build_feeds(config: AppConfig | Mapping[str, Any]) -> list[ExchangeFeed]:
    """Instantiate configured exchange WebSocket feeds."""
    app_cfg = config if isinstance(config, AppConfig) else AppConfig.from_mapping(config)
    pairs = list(app_cfg.pairs)
    sim = app_cfg.simulation
    use_l2 = sim.use_l2_orderbook

    feeds: list[ExchangeFeed] = []
    for exchange in app_cfg.exchanges:
        if exchange is ExchangeId.BINANCE:
            feeds.append(
                BinanceFeed(
                    pairs=pairs,
                    stream_type="depth20" if use_l2 else "bookTicker",
                    depth_update_ms=sim.binance_depth_update_ms,
                    enable_realtime_bbo=use_l2 and sim.binance_realtime_bbo_overlay,
                    quote_refresh_interval_ms=sim.quote_refresh_interval_ms,
                    max_ws_rtt_ms=sim.max_ws_rtt_ms,
                )
            )
        elif exchange is ExchangeId.BYBIT:
            feeds.append(
                BybitFeed(
                    pairs=pairs,
                    topic_type="orderbook.50" if use_l2 else "orderbook.1",
                    quote_refresh_interval_ms=sim.quote_refresh_interval_ms,
                    max_ws_rtt_ms=sim.max_ws_rtt_ms,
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
    shared_rest_rtts: dict[ExchangeId, int] | None = None,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
) -> None:
    """Publish current WebSocket health and RTT metrics for `feed` through MessageBus port."""
    metrics = feed.get_latency_metrics()
    if metrics is None:
        return
    merged = metrics
    if shared_rest_telemetry is not None:
        rest_telem = shared_rest_telemetry.get_telemetry(metrics.exchange)
        if rest_telem is not None:
            merged = replace(
                merged,
                rest_rtt_ms=rest_telem.rest_rtt_ms,
                rest_rtt_samples=rest_telem.rest_rtt_samples,
                clock_offset_ms=rest_telem.clock_offset_ms,
                rest_updated_at_ms=rest_telem.rest_updated_at_ms,
            )
    elif shared_rest_rtts is not None and metrics.exchange in shared_rest_rtts:
        merged = replace(merged, rest_rtt_ms=shared_rest_rtts[metrics.exchange])
    try:
        await bus.publish_exchange_telemetry(merged)
    except _BUS_ERRORS as exc:
        logger.debug("Latency telemetry publish skipped for {}: {}", type(feed).__name__, exc)


async def _feed_telemetry_heartbeat(
    feeds: list[ExchangeFeed],
    bus: MessageBus,
    stop_event: asyncio.Event,
    *,
    interval_s: float = 1.0,
    shared_rest_rtts: dict[ExchangeId, int] | None = None,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
) -> None:
    """Continuously publish feed health/RTT telemetry even when a stream is silent/reconnecting."""
    try:
        while not stop_event.is_set():
            for feed in feeds:
                await _publish_feed_telemetry_once(
                    feed,
                    bus,
                    shared_rest_rtts=shared_rest_rtts,
                    shared_rest_telemetry=shared_rest_telemetry,
                )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
            except TimeoutError:
                continue
    except asyncio.CancelledError:
        raise


async def _pump_feed(
    feed: ExchangeFeed,
    bus: MessageBus,
    stop_event: asyncio.Event,
    *,
    latency_publish_interval_ms: int = 1000,
    publish_queue_maxsize: int = 2048,
    shared_rest_rtts: dict[ExchangeId, int] | None = None,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
) -> None:
    """Stream quotes (and L2 orderbooks when available) and publish them via MessageBus."""
    feed_name = type(feed).__name__
    logger.info("Starting feed pump for {}", feed_name)
    last_latency_pub_ms = 0
    publish_queue: asyncio.Queue[tuple[Quote, OrderBookSnapshot | None] | None] = asyncio.Queue(
        maxsize=max(1, publish_queue_maxsize)
    )
    dropped_count = 0

    async def _publisher_worker() -> None:
        nonlocal last_latency_pub_ms
        try:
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
                        logger.warning(
                            "Failed to publish quote from {} to Redis (skipping): {}",
                            feed_name,
                            exc,
                        )
                        continue
                    now_mono_ms = time.monotonic_ns() // 1_000_000
                    if now_mono_ms - last_latency_pub_ms >= latency_publish_interval_ms:
                        await _publish_feed_telemetry_once(
                            feed,
                            bus,
                            shared_rest_rtts=shared_rest_rtts,
                            shared_rest_telemetry=shared_rest_telemetry,
                        )
                        last_latency_pub_ms = now_mono_ms
                finally:
                    publish_queue.task_done()
        except asyncio.CancelledError:
            raise

    publisher_task = asyncio.create_task(
        _publisher_worker(),
        name=f"{feed_name}-redis-publisher",
    )
    try:
        async for quote in feed.stream_quotes():
            if stop_event.is_set():
                break
            orderbook = feed.get_latest_orderbook(quote.symbol)
            if publish_queue.full():
                try:
                    publish_queue.get_nowait()
                    publish_queue.task_done()
                except asyncio.QueueEmpty:
                    pass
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
        if not publisher_task.done():
            if stop_event.is_set():
                publisher_task.cancel()
            else:
                try:
                    if publish_queue.full():
                        try:
                            publish_queue.get_nowait()
                            publish_queue.task_done()
                        except asyncio.QueueEmpty:
                            pass
                    publish_queue.put_nowait(None)
                except asyncio.QueueFull:
                    publisher_task.cancel()
            try:
                await publisher_task
            except asyncio.CancelledError:
                pass
            except _BUS_ERRORS as exc:
                logger.debug("Publisher worker for {} exited with error: {}", feed_name, exc)
        await feed.disconnect()
        await _publish_feed_telemetry_once(
            feed,
            bus,
            shared_rest_rtts=shared_rest_rtts,
            shared_rest_telemetry=shared_rest_telemetry,
        )
        logger.info("Stopped feed pump for {}", feed_name)


async def _rest_metadata_loop(
    config: AppConfig,
    bus: MessageBus,
    stop_event: asyncio.Event,
    *,
    rest_client: PublicExchangeRestClient | None = None,
    shared_rest_rtts: dict[ExchangeId, int] | None = None,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
) -> None:
    """Periodically fetch public REST symbol filters, wallet status, REST RTT, and clock offset."""
    exchanges = list(config.exchanges)
    pairs = list(config.pairs)
    sim = config.simulation
    metadata_interval_s = sim.rest_metadata_sync_interval_s
    probe_interval_s = sim.rest_rtt_probe_interval_s

    tracker = shared_rest_telemetry or RestTelemetryTracker(
        rtt_window_size=sim.rtt_window_size,
        clock_offset_window_size=sim.clock_offset_window_size,
    )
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

            if (now_mono_s - last_rtt_probe_s) >= probe_interval_s:
                last_rtt_probe_s = now_mono_s
                probes: list[RestTimeProbeResult | None] = list(
                    await asyncio.gather(*(client.probe_rest_time(ex) for ex in exchanges))
                )
                now_ms = time.time_ns() // 1_000_000
                existing_lat = await bus.fetch_exchange_telemetries()
                for ex, probe in zip(exchanges, probes, strict=True):
                    if probe is None:
                        continue
                    rest_telem = tracker.record_probe(
                        ex,
                        rtt_ms=probe.rtt_ms,
                        clock_offset_ms=probe.clock_offset_ms,
                        timestamp_ms=now_ms,
                    )
                    if shared_rest_rtts is not None:
                        shared_rest_rtts[ex] = probe.rtt_ms
                    existing = existing_lat.get(ex)
                    if existing is not None:
                        merged = replace(
                            existing,
                            rest_rtt_ms=rest_telem.rest_rtt_ms,
                            rest_rtt_samples=rest_telem.rest_rtt_samples,
                            clock_offset_ms=rest_telem.clock_offset_ms,
                            rest_updated_at_ms=rest_telem.rest_updated_at_ms,
                        )
                    else:
                        merged = rest_telem
                    await bus.publish_exchange_telemetry(merged)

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
    config: AppConfig | Mapping[str, Any],
    *,
    rest_client: PublicExchangeRestClient | None = None,
) -> None:
    """Run all configured exchange feeds and publish quotes until shutdown."""
    app_cfg = config if isinstance(config, AppConfig) else AppConfig.from_mapping(config)
    redis_url = os.environ.get("REDIS_URL") or app_cfg.redis.url
    stream_name = app_cfg.redis.stream
    rest_metadata_enabled = app_cfg.simulation.rest_metadata_sync

    bus: MessageBus = RedisBus(redis_url=redis_url, stream=stream_name)
    feeds = build_feeds(app_cfg)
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
            try:
                signal.signal(
                    sig,
                    lambda _signum, _frame, s=sig: loop.call_soon_threadsafe(_handle_shutdown, s),
                )
            except (ValueError, OSError):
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
        [ex.value for ex in app_cfg.exchanges],
        list(app_cfg.pairs),
        stream_name,
        rest_metadata_enabled,
    )

    shared_rest_rtts: dict[ExchangeId, int] = {}
    shared_rest_telemetry = RestTelemetryTracker(
        rtt_window_size=app_cfg.simulation.rtt_window_size,
        clock_offset_window_size=app_cfg.simulation.clock_offset_window_size,
    )
    try:
        async with asyncio.TaskGroup() as tg:
            pump_tasks = [
                tg.create_task(
                    _pump_feed(
                        feed,
                        bus,
                        stop_event,
                        shared_rest_rtts=shared_rest_rtts,
                        shared_rest_telemetry=shared_rest_telemetry,
                    ),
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
                        shared_rest_telemetry=shared_rest_telemetry,
                    ),
                    name="feed-telemetry-heartbeat",
                )
            )
            if rest_metadata_enabled:
                pump_tasks.append(
                    tg.create_task(
                        _rest_metadata_loop(
                            app_cfg,
                            bus,
                            stop_event,
                            rest_client=rest_client,
                            shared_rest_rtts=shared_rest_rtts,
                            shared_rest_telemetry=shared_rest_telemetry,
                        ),
                        name="rest-metadata-sync",
                    )
                )
            watcher_task = tg.create_task(
                _shutdown_watcher(pump_tasks),
                name="shutdown-watcher",
            )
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
    if sys.platform != "win32":
        try:
            import uvloop  # type: ignore[import-not-found]

            uvloop.install()
        except ImportError:
            pass
    config_path = os.environ.get("CONFIG_PATH", "config/config.yaml")
    app_config = load_app_config(config_path)
    try:
        asyncio.run(run_ingestor(app_config))
    except KeyboardInterrupt:
        logger.info("Ingestor interrupted via keyboard")


if __name__ == "__main__":
    main()
