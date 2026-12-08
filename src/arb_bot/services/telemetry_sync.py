"""Telemetry, symbol rules, and wallet status synchronization service."""

from loguru import logger
from redis.exceptions import RedisError

from arb_bot.core.errors import DomainError
from arb_bot.core.exchange_rules import ExchangeRulesRegistry
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.latency import LatencyModel
from arb_bot.core.market_state import MarketState

_SYNC_ERRORS = (RedisError, OSError, TimeoutError, ConnectionError, ValueError, DomainError)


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

    def update_interval(self, interval_ms: int) -> None:
        """Update sync interval during live configuration reload."""
        self._telemetry_sync_interval_ms = interval_ms

    def reset(self) -> None:
        """Reset last-sync timestamp so next sync executes immediately."""
        self._last_sync_ms = 0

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
                if self._latency_model is not None:
                    self._latency_model.record_telemetry(telem, now_ms=now_ms)
        except _SYNC_ERRORS as exc:
            logger.debug("Bus latency telemetry sync skipped: {}", exc)

        if self._rules_registry is not None:
            try:
                for rule in await self._bus.fetch_exchange_rules():
                    self._rules_registry.update_symbol_rules(rule)
            except _SYNC_ERRORS as exc:
                logger.debug("Bus exchange rules sync skipped: {}", exc)

            try:
                for wallet_rule in await self._bus.fetch_wallet_statuses():
                    self._rules_registry.update_wallet_rules(wallet_rule)
            except _SYNC_ERRORS as exc:
                logger.debug("Bus wallet status sync skipped: {}", exc)
