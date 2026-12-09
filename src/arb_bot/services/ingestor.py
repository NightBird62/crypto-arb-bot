"""Market data Ingestor service entry point."""

import asyncio
import os
import signal
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from types import FrameType
from typing import Any

from loguru import logger

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.config_loader import load_app_config, load_raw_config
from arb_bot.adapters.exchanges.base_ws import BaseWebSocketFeed
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.exchanges.rest_metadata import (
    PublicExchangeRestClient,
    RestTimeProbeResult,
)
from arb_bot.adapters.exchanges.rest_prober import RestLatencyProber, RestProbeStats
from arb_bot.clock import monotonic_ms
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import DomainError
from arb_bot.core.interfaces import ExchangeFeed, MessageBus
from arb_bot.core.models import ExchangeTelemetry, OrderBookSnapshot, Quote
from arb_bot.core.types import ExchangeId, median_int
from arb_bot.services.telemetry_sync import (
    merge_exchange_telemetry,
    publish_merged_telemetry,
)

load_config = load_raw_config

_BUS_ERRORS = (OSError, ValueError, DomainError)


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
        ts_ms = timestamp_ms if timestamp_ms is not None else clock_now_ms()
        rtt_win = self._rtt_windows.setdefault(ex_key, deque(maxlen=self._rtt_window_size))
        rtt_win.append(int(rtt_ms))
        if clock_offset_ms is not None:
            off_win = self._offset_windows.setdefault(
                ex_key,
                deque(maxlen=self._clock_offset_window_size),
            )
            off_win.append(int(clock_offset_ms))
        self._updated_at_ms[ex_key] = int(ts_ms)
        telemetry = ExchangeTelemetry(
            exchange=ex_key,
            rest_rtt_ms=int(rtt_win[-1]),
            rest_rtt_samples=tuple(int(v) for v in rtt_win),
            clock_offset_ms=median_int(list(off_win)) if off_win else None,
            rest_updated_at_ms=int(self._updated_at_ms.get(ex_key, 0)),
        )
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


def build_feeds(
    config: AppConfig | Mapping[str, Any],
    *,
    clock_offset_provider: Callable[[ExchangeId], int | None] | None = None,
) -> list[ExchangeFeed]:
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
                    clock_offset_provider=clock_offset_provider,
                )
            )
        elif exchange is ExchangeId.BYBIT:
            feeds.append(
                BybitFeed(
                    pairs=pairs,
                    topic_type="orderbook.50" if use_l2 else "orderbook.1",
                    quote_refresh_interval_ms=sim.quote_refresh_interval_ms,
                    max_ws_rtt_ms=sim.max_ws_rtt_ms,
                    clock_offset_provider=clock_offset_provider,
                )
            )
        else:
            logger.warning("Unknown exchange '{}' in configuration; skipping", exchange)

    if not feeds:
        raise ValueError("No valid exchange feeds configured.")
    return feeds


def _resolve_rest_telemetry(
    exchange: ExchangeId,
    *,
    rest_prober: RestLatencyProber | None = None,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
) -> tuple[ExchangeTelemetry | None, int | None]:
    tracker_telem = (
        shared_rest_telemetry.get_telemetry(exchange)
        if shared_rest_telemetry is not None
        else None
    )
    fallback_offset = tracker_telem.clock_offset_ms if tracker_telem is not None else None
    prober_telem = rest_prober.get_telemetry(exchange) if rest_prober is not None else None
    if prober_telem is not None:
        return prober_telem, fallback_offset
    return tracker_telem, fallback_offset


def _resolve_clock_offset_ms(
    exchange: ExchangeId,
    *,
    rest_prober: RestLatencyProber | None = None,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
) -> int | None:
    rest_telem, fallback_offset = _resolve_rest_telemetry(
        exchange,
        rest_prober=rest_prober,
        shared_rest_telemetry=shared_rest_telemetry,
    )
    if rest_telem is not None and rest_telem.clock_offset_ms is not None:
        return rest_telem.clock_offset_ms
    return fallback_offset


async def _publish_feed_telemetry_once(
    feed: ExchangeFeed,
    bus: MessageBus,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    """Publish current WebSocket health and RTT metrics for `feed` through MessageBus port."""
    metrics = feed.get_latency_metrics()
    if metrics is None:
        return
    rest_telem, fallback_offset = _resolve_rest_telemetry(
        metrics.exchange,
        rest_prober=rest_prober,
        shared_rest_telemetry=shared_rest_telemetry,
    )
    try:
        await publish_merged_telemetry(
            bus,
            ws_telemetry=metrics,
            rest_telemetry=rest_telem,
            fallback_clock_offset_ms=fallback_offset,
        )
    except _BUS_ERRORS as exc:
        logger.debug("Latency telemetry publish skipped for {}: {}", type(feed).__name__, exc)


async def _feed_telemetry_heartbeat(
    feeds: list[ExchangeFeed],
    bus: MessageBus,
    stop_event: asyncio.Event,
    *,
    interval_s: float = 1.0,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    """Continuously publish feed health/RTT telemetry even when a stream is silent/reconnecting."""
    try:
        while not stop_event.is_set():
            for feed in feeds:
                await _publish_feed_telemetry_once(
                    feed,
                    bus,
                    shared_rest_telemetry=shared_rest_telemetry,
                    rest_prober=rest_prober,
                )
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
            except TimeoutError:
                continue
    except asyncio.CancelledError:
        raise


def _evict_oldest_queued_item(
    publish_queue: asyncio.Queue[tuple[Quote, OrderBookSnapshot | None] | None],
) -> bool:
    """Drop the oldest queued item to bound memory under backpressure."""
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
    shared_rest_telemetry: RestTelemetryTracker | None,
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
                logger.warning(
                    "Failed to publish quote from {} to Redis (skipping): {}",
                    feed_name,
                    exc,
                )
                continue
            now_mono_ms = monotonic_ms()
            if now_mono_ms - last_latency_pub_ms >= latency_publish_interval_ms:
                await _publish_feed_telemetry_once(
                    feed,
                    bus,
                    shared_rest_telemetry=shared_rest_telemetry,
                    rest_prober=rest_prober,
                )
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
    shared_rest_telemetry: RestTelemetryTracker | None = None,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    """Stream quotes (and L2 orderbooks when available) and publish them via MessageBus."""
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
            shared_rest_telemetry=shared_rest_telemetry,
            rest_prober=rest_prober,
        ),
        name=f"{feed_name}-redis-publisher",
    )
    try:
        async for quote in feed.stream_quotes():
            if stop_event.is_set():
                break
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
        await _publish_feed_telemetry_once(
            feed,
            bus,
            shared_rest_telemetry=shared_rest_telemetry,
            rest_prober=rest_prober,
        )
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
    except _BUS_ERRORS as exc:
        logger.warning("REST metadata sync iteration failed (retrying later): {}", exc)


async def _probe_rest_rtts_once(
    client: PublicExchangeRestClient,
    bus: MessageBus,
    tracker: RestTelemetryTracker,
    exchanges: Sequence[ExchangeId],
    *,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    if not exchanges:
        return
    try:
        probes: list[RestTimeProbeResult | None] = list(
            await asyncio.gather(*(client.probe_rest_time(ex) for ex in exchanges))
        )
        now_ms = clock_now_ms()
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
            effective_rest = (
                rest_prober.get_telemetry(ex) if rest_prober is not None else rest_telem
            )
            merged = merge_exchange_telemetry(
                existing_lat.get(ex),
                effective_rest,
                fallback_clock_offset_ms=rest_telem.clock_offset_ms,
            )
            if merged is not None:
                await bus.publish_exchange_telemetry(merged)
    except _BUS_ERRORS as exc:
        logger.warning("REST RTT probe iteration failed (retrying later): {}", exc)


async def _rest_latency_probe_loop(
    prober: RestLatencyProber,
    feeds: Sequence[ExchangeFeed],
    bus: MessageBus,
    stop_event: asyncio.Event,
    *,
    shared_rest_telemetry: RestTelemetryTracker | None = None,
) -> None:
    """Run active REST RTT probing and publish merged WS + REST telemetry to MessageBus."""
    seen_first_sample: set[ExchangeId] = set()
    cycle_count = 0

    async def _on_probe_cycle(stats_by_exchange: dict[ExchangeId, RestProbeStats]) -> None:
        nonlocal cycle_count
        cycle_count += 1
        ws_by_exchange: dict[ExchangeId, ExchangeTelemetry] = {}
        for feed in feeds:
            ws_metrics = feed.get_latency_metrics()
            if ws_metrics is not None:
                ws_by_exchange[ws_metrics.exchange] = ws_metrics

        existing_lat: dict[ExchangeId, ExchangeTelemetry] = {}
        if any(ex_id not in ws_by_exchange for ex_id in prober.exchanges):
            try:
                existing_lat = await bus.fetch_exchange_telemetries()
            except _BUS_ERRORS as exc:
                logger.debug("Existing telemetry fetch skipped during REST probe: {}", exc)

        for ex_id in prober.exchanges:
            stats = stats_by_exchange.get(ex_id)
            rest_telem, fallback_offset = _resolve_rest_telemetry(
                ex_id,
                rest_prober=prober,
                shared_rest_telemetry=shared_rest_telemetry,
            )
            ws_telem = ws_by_exchange.get(ex_id) or existing_lat.get(ex_id)
            try:
                await publish_merged_telemetry(
                    bus,
                    ws_telemetry=ws_telem,
                    rest_telemetry=rest_telem,
                    fallback_clock_offset_ms=fallback_offset,
                )
            except _BUS_ERRORS as exc:
                logger.debug("REST probe telemetry publish skipped for {}: {}", ex_id.value, exc)

            if stats is not None and stats.median_rtt_ms is not None:
                is_first = ex_id not in seen_first_sample
                if is_first:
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
    shared_rest_telemetry: RestTelemetryTracker | None = None,
    rest_prober: RestLatencyProber | None = None,
) -> None:
    """Periodically fetch public REST symbol filters, wallet status, REST RTT, and clock offset."""
    exchanges = list(config.exchanges)
    probe_exchanges = (
        [ex for ex in exchanges if ex is not ExchangeId.BYBIT]
        if rest_prober is not None
        else exchanges
    )
    pairs = list(config.pairs)
    sim = config.simulation
    metadata_interval_ms = sim.rest_metadata_sync_interval_s * 1000
    probe_interval_ms = sim.rest_rtt_probe_interval_s * 1000

    tracker = shared_rest_telemetry or RestTelemetryTracker(
        rtt_window_size=sim.rtt_window_size,
        clock_offset_window_size=sim.clock_offset_window_size,
    )
    client = rest_client or PublicExchangeRestClient()
    owns_client = rest_client is None
    last_rules_sync_ms: int | None = None
    last_rtt_probe_ms: int | None = None

    try:
        while not stop_event.is_set():
            now_mono_ms = monotonic_ms()
            if last_rules_sync_ms is None or (now_mono_ms - last_rules_sync_ms) >= metadata_interval_ms:
                last_rules_sync_ms = now_mono_ms
                await _sync_rules_and_wallets_once(client, bus, exchanges, pairs)

            if last_rtt_probe_ms is None or (now_mono_ms - last_rtt_probe_ms) >= probe_interval_ms:
                last_rtt_probe_ms = now_mono_ms
                await _probe_rest_rtts_once(
                    client,
                    bus,
                    tracker,
                    probe_exchanges,
                    rest_prober=rest_prober,
                )

            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=float(min(sim.rest_rtt_probe_interval_s, 5)),
                )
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
    """Run all configured exchange feeds and publish quotes until shutdown."""
    app_cfg = config if isinstance(config, AppConfig) else AppConfig.from_mapping(config)
    redis_url = os.environ.get("REDIS_URL") or app_cfg.redis.url
    stream_name = app_cfg.redis.stream
    rest_metadata_enabled = app_cfg.simulation.rest_metadata_sync
    rest_prober_enabled = (rest_prober is not None) or app_cfg.simulation.enabled

    bus: MessageBus = RedisBus(redis_url=redis_url, stream=stream_name)
    shared_rest_telemetry = RestTelemetryTracker(
        rtt_window_size=app_cfg.simulation.rtt_window_size,
        clock_offset_window_size=app_cfg.simulation.clock_offset_window_size,
    )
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
        return _resolve_clock_offset_ms(
            ex_id,
            rest_prober=active_prober,
            shared_rest_telemetry=shared_rest_telemetry,
        )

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

        def _make_sync_handler(
            bound_sig: signal.Signals,
        ) -> Callable[[int, FrameType | None], None]:
            def _handler(_signum: int, _frame: FrameType | None) -> None:
                loop.call_soon_threadsafe(_handle_shutdown, bound_sig)

            return _handler

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handle_shutdown, sig)
            except NotImplementedError:
                try:
                    signal.signal(sig, _make_sync_handler(sig))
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
                    _pump_feed(
                        feed,
                        bus,
                        stop_event,
                        shared_rest_telemetry=shared_rest_telemetry,
                        rest_prober=active_prober,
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
                        shared_rest_telemetry=shared_rest_telemetry,
                        rest_prober=active_prober,
                    ),
                    name="feed-telemetry-heartbeat",
                )
            )
            if active_prober is not None:
                pump_tasks.append(
                    tg.create_task(
                        _rest_latency_probe_loop(
                            active_prober,
                            feeds,
                            bus,
                            stop_event,
                            shared_rest_telemetry=shared_rest_telemetry,
                        ),
                        name="rest-latency-prober",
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
                            shared_rest_telemetry=shared_rest_telemetry,
                            rest_prober=active_prober,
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
        try:
            await bus.close()
        except _BUS_ERRORS as exc:
            logger.warning("Error closing message bus during Ingestor shutdown: {}", exc)
        logger.info("Ingestor shut down cleanly")


def main() -> None:
    """CLI entry point for the Ingestor service."""
    config_path = os.environ.get("CONFIG_PATH", "config/config.yaml")
    app_config = load_app_config(config_path)
    try:
        asyncio.run(run_ingestor(app_config))
    except KeyboardInterrupt:
        logger.info("Ingestor interrupted via keyboard")


if __name__ == "__main__":
    main()
