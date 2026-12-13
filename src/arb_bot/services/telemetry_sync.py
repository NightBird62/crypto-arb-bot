"""Telemetry, symbol rules, and wallet status synchronization service."""

from dataclasses import replace

from loguru import logger

from arb_bot.core.errors import DomainError
from arb_bot.core.exchange_rules import ExchangeRulesRegistry
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.latency import LatencyModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExchangeTelemetry

_SYNC_ERRORS = (OSError, ValueError, DomainError)


def merge_exchange_telemetry(
    ws_telemetry: ExchangeTelemetry | None,
    rest_telemetry: ExchangeTelemetry | None,
    *,
    fallback_clock_offset_ms: int | None = None,
) -> ExchangeTelemetry | None:
    """Merge WebSocket feed telemetry and active REST RTT probe telemetry into one frame."""
    if ws_telemetry is None and rest_telemetry is None:
        return None
    if ws_telemetry is None:
        assert rest_telemetry is not None
        resolved_offset = (
            rest_telemetry.clock_offset_ms
            if rest_telemetry.clock_offset_ms is not None
            else fallback_clock_offset_ms
        )
        if resolved_offset == rest_telemetry.clock_offset_ms:
            return rest_telemetry
        return replace(rest_telemetry, clock_offset_ms=resolved_offset)
    if rest_telemetry is None:
        resolved_offset = (
            ws_telemetry.clock_offset_ms
            if ws_telemetry.clock_offset_ms is not None
            else fallback_clock_offset_ms
        )
        if resolved_offset == ws_telemetry.clock_offset_ms:
            return ws_telemetry
        return replace(ws_telemetry, clock_offset_ms=resolved_offset)

    resolved_offset = (
        rest_telemetry.clock_offset_ms
        if rest_telemetry.clock_offset_ms is not None
        else (
            ws_telemetry.clock_offset_ms
            if ws_telemetry.clock_offset_ms is not None
            else fallback_clock_offset_ms
        )
    )
    return replace(
        ws_telemetry,
        rest_rtt_ms=rest_telemetry.rest_rtt_ms,
        rest_rtt_samples=rest_telemetry.rest_rtt_samples,
        clock_offset_ms=resolved_offset,
        rest_updated_at_ms=rest_telemetry.rest_updated_at_ms,
    )


async def publish_merged_telemetry(
    bus: MessageBus,
    *,
    ws_telemetry: ExchangeTelemetry | None,
    rest_telemetry: ExchangeTelemetry | None,
    fallback_clock_offset_ms: int | None = None,
) -> ExchangeTelemetry | None:
    """Merge WebSocket and REST telemetry and publish onto `bus` when non-empty."""
    merged = merge_exchange_telemetry(
        ws_telemetry,
        rest_telemetry,
        fallback_clock_offset_ms=fallback_clock_offset_ms,
    )
    if merged is None:
        return None
    await bus.publish_exchange_telemetry(merged)
    return merged


class TelemetrySyncService:
    """Periodically synchronizes exchange telemetry, symbol rules, and wallet status via MessageBus."""

    def __init__(
        self,
        *,
        bus: MessageBus,
        market_state: MarketState,
        latency_model: LatencyModel | None,
        rules_registry: ExchangeRulesRegistry | None,
        telemetry_sync_interval_ms: int = 1000,
    ) -> None:
        self._bus = bus
        self._market_state = market_state
        self._latency_model = latency_model
        self._rules_registry = rules_registry
        self._telemetry_sync_interval_ms = telemetry_sync_interval_ms
        self._last_sync_ms = 0
        self._last_logged_rules_count: int | None = None
        self._last_logged_wallet_count: int | None = None
        self._last_logged_suspended: tuple[str, ...] | None = None

    def update_interval(self, interval_ms: int) -> None:
        """Update sync interval during live configuration reload."""
        self._telemetry_sync_interval_ms = interval_ms

    def reset(self) -> None:
        """Reset last-sync timestamp so next sync executes immediately."""
        self._last_sync_ms = 0
        self._last_logged_rules_count = None
        self._last_logged_wallet_count = None
        self._last_logged_suspended = None

    async def sync(self, now_ms: int, *, force: bool = False) -> None:
        """Pull latest telemetry, symbol rules, and wallet rules from the bus if due."""
        effective_interval = self._telemetry_sync_interval_ms
        if self._rules_registry is not None and (
            not self._rules_registry.list_symbol_rules()
            or not self._rules_registry.list_wallet_rules()
        ):
            effective_interval = min(self._telemetry_sync_interval_ms, 500)
        if not force and (now_ms - self._last_sync_ms) < effective_interval:
            return
        self._last_sync_ms = now_ms

        try:
            telemetries = await self._bus.fetch_exchange_telemetries()
            for ex_id, telem in telemetries.items():
                if telem.clock_offset_ms is not None:
                    self._market_state.set_clock_offset(ex_id, telem.clock_offset_ms)
                if not telem.healthy:
                    self._market_state.invalidate_exchange(ex_id)
                if self._latency_model is not None:
                    self._latency_model.record_telemetry(telem, now_ms=now_ms)
        except _SYNC_ERRORS as exc:
            logger.debug("Bus latency telemetry sync skipped: {}", exc)

        if self._rules_registry is not None:
            try:
                for rule in await self._bus.fetch_exchange_rules():
                    self._rules_registry.update_symbol_rules(rule)
            except _SYNC_ERRORS as exc:
                logger.warning("Bus exchange rules sync skipped: {}", exc)

            try:
                for wallet_rule in await self._bus.fetch_wallet_statuses():
                    self._rules_registry.update_wallet_rules(wallet_rule)
            except _SYNC_ERRORS as exc:
                logger.warning("Bus wallet status sync skipped: {}", exc)

            rules_count = len(self._rules_registry.list_symbol_rules())
            wallet_rules = self._rules_registry.list_wallet_rules()
            wallet_count = len(wallet_rules)
            suspended = tuple(
                sorted(
                    f"{w.exchange}:{w.asset}(dep={w.deposit_enabled},wd={w.withdraw_enabled})"
                    for w in wallet_rules
                    if not w.deposit_enabled or not w.withdraw_enabled
                )
            )
            if (rules_count > 0 or wallet_count > 0) and (
                rules_count != self._last_logged_rules_count
                or wallet_count != self._last_logged_wallet_count
                or suspended != self._last_logged_suspended
            ):
                self._last_logged_rules_count = rules_count
                self._last_logged_wallet_count = wallet_count
                self._last_logged_suspended = suspended
                logger.info(
                    "Synced exchange metadata from bus | symbol_rules={} | wallet_statuses={} | suspended={}",
                    rules_count,
                    wallet_count,
                    list(suspended),
                )
