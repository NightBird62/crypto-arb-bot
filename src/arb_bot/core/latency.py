"""Latency models and live-plus-synthetic telemetry abstractions (no float, no sleep)."""

from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
import random
import time

ZERO_DEC = Decimal("0")
ONE_DEC = Decimal("1")
TWO_DEC = Decimal("2")
DEFAULT_EWMA_ALPHA = Decimal("0.3")


@dataclass(frozen=True)
class ExchangeLatencyProfile:
    """Baseline synthetic latency parameters (in milliseconds) for an exchange."""

    base_network_rtt_ms: int = 50
    base_feed_delay_ms: int = 15
    order_processing_ms: int = 25
    fallback_jitter_ms: int = 16

    def __post_init__(self) -> None:
        if (
            self.base_network_rtt_ms < 0
            or self.base_feed_delay_ms < 0
            or self.order_processing_ms < 0
            or self.fallback_jitter_ms < 0
        ):
            raise ValueError("Latency profile durations must be non-negative.")


@dataclass(frozen=True)
class ExchangeLatencySnapshot:
    """Current effective latency breakdown (ms) for an exchange."""

    exchange: str
    network_rtt_ms: int
    feed_delay_ms: int
    order_processing_ms: int
    jitter_ms: int
    sample_count: int
    has_measured_rtt: bool
    has_measured_feed_delay: bool
    updated_at_ms: int
    rest_rtt_ms: int | None = None
    has_measured_rest_rtt: bool = False
    feed_healthy: bool = True
    unhealthy_reason: str | None = None

    @property
    def expected_order_latency_ms(self) -> int:
        """Expected one-way order arrival latency: RTT/2 + order processing + half jitter."""
        effective_rtt = self.rest_rtt_ms if self.has_measured_rest_rtt and self.rest_rtt_ms is not None else self.network_rtt_ms
        return (effective_rtt // 2) + self.order_processing_ms + (self.jitter_ms // 2)


class LatencyModel(ABC):
    """Abstract port for collecting and sampling per-exchange execution latencies."""

    @abstractmethod
    def record_measurement(
        self,
        exchange: str,
        *,
        network_rtt_ms: int | None = None,
        feed_delay_ms: int | None = None,
        rest_rtt_ms: int | None = None,
        timestamp_ms: int | None = None,
        rest_timestamp_ms: int | None = None,
        healthy: bool | None = None,
        unhealthy_reason: str | None = None,
    ) -> None:
        """Ingest a live latency measurement for `exchange`."""

    def is_exchange_ready(
        self,
        exchange: str,
        *,
        now_ms: int | None = None,
        require_live_telemetry: bool = False,
        max_rtt_ms: int | None = None,
    ) -> tuple[bool, str | None]:
        """Return `(ready, reason)` indicating whether `exchange` feed/network is healthy."""
        return True, None

    @abstractmethod
    def sample_leg_latency_ms(
        self,
        exchange: str,
        leg: str = "order",
        now_ms: int | None = None,
    ) -> int:
        """Sample realistic latency in milliseconds for a trade leg (`order` or `feed`)."""

    @abstractmethod
    def get_snapshot(
        self,
        exchange: str,
        now_ms: int | None = None,
    ) -> ExchangeLatencySnapshot:
        """Return effective latency statistics for `exchange`."""

    @abstractmethod
    def reset(self) -> None:
        """Reset any dynamic latency telemetry state."""


class ZeroLatencyModel(LatencyModel):
    """Deterministic zero-latency model for baseline tests."""

    def record_measurement(
        self,
        exchange: str,
        *,
        network_rtt_ms: int | None = None,
        feed_delay_ms: int | None = None,
        rest_rtt_ms: int | None = None,
        timestamp_ms: int | None = None,
        rest_timestamp_ms: int | None = None,
        healthy: bool | None = None,
        unhealthy_reason: str | None = None,
    ) -> None:
        return None

    def sample_leg_latency_ms(
        self,
        exchange: str,
        leg: str = "order",
        now_ms: int | None = None,
    ) -> int:
        return 0

    def get_snapshot(
        self,
        exchange: str,
        now_ms: int | None = None,
    ) -> ExchangeLatencySnapshot:
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        return ExchangeLatencySnapshot(
            exchange=exchange.lower(),
            network_rtt_ms=0,
            feed_delay_ms=0,
            order_processing_ms=0,
            jitter_ms=0,
            sample_count=0,
            has_measured_rtt=False,
            has_measured_feed_delay=False,
            updated_at_ms=ts_ms,
        )

    def reset(self) -> None:
        return None


def _sample_bounded_jitter_ms(rng: random.Random, max_jitter_ms: int) -> int:
    """Sample positive right-skewed integer jitter in [0, max_jitter_ms] without floats."""
    if max_jitter_ms <= 0:
        return 0
    half = max_jitter_ms // 2
    rem = max_jitter_ms - half
    # Sum of two uniforms approximates a bell/triangular spread; occasional tail spike
    base_jitter = rng.randint(0, half) + rng.randint(0, rem)
    if rng.randint(1, 20) == 1:
        return min(max_jitter_ms * 2, base_jitter + half)
    return base_jitter


class SyntheticLatencyModel(LatencyModel):
    """Purely synthetic per-exchange latency model using configured profiles and jitter."""

    def __init__(
        self,
        profiles: Mapping[str, ExchangeLatencyProfile] | None = None,
        default_profile: ExchangeLatencyProfile | None = None,
        seed: int | None = None,
    ) -> None:
        self._profiles: dict[str, ExchangeLatencyProfile] = {
            ex.lower(): prof for ex, prof in (profiles or {}).items()
        }
        self._default_profile = default_profile or ExchangeLatencyProfile()
        self._rng = random.Random(seed)

    def _profile_for(self, exchange: str) -> ExchangeLatencyProfile:
        return self._profiles.get(exchange.lower(), self._default_profile)

    def record_measurement(
        self,
        exchange: str,
        *,
        network_rtt_ms: int | None = None,
        feed_delay_ms: int | None = None,
        rest_rtt_ms: int | None = None,
        timestamp_ms: int | None = None,
        rest_timestamp_ms: int | None = None,
        healthy: bool | None = None,
        unhealthy_reason: str | None = None,
    ) -> None:
        return None

    def sample_leg_latency_ms(
        self,
        exchange: str,
        leg: str = "order",
        now_ms: int | None = None,
    ) -> int:
        profile = self._profile_for(exchange)
        jitter = _sample_bounded_jitter_ms(self._rng, profile.fallback_jitter_ms)
        if leg == "feed":
            return profile.base_feed_delay_ms + (jitter // 2)
        return (profile.base_network_rtt_ms // 2) + profile.order_processing_ms + jitter

    def get_snapshot(
        self,
        exchange: str,
        now_ms: int | None = None,
    ) -> ExchangeLatencySnapshot:
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        profile = self._profile_for(exchange)
        return ExchangeLatencySnapshot(
            exchange=exchange.lower(),
            network_rtt_ms=profile.base_network_rtt_ms,
            feed_delay_ms=profile.base_feed_delay_ms,
            order_processing_ms=profile.order_processing_ms,
            jitter_ms=profile.fallback_jitter_ms,
            sample_count=0,
            has_measured_rtt=False,
            has_measured_feed_delay=False,
            updated_at_ms=ts_ms,
        )

    def reset(self) -> None:
        return None


@dataclass
class _ExchangeTelemetryState:
    rtt_ewma: Decimal | None = None
    rtt_updated_ms: int = 0
    rtt_samples: deque[int] | None = None
    feed_ewma: Decimal | None = None
    feed_updated_ms: int = 0
    rest_rtt_ewma: Decimal | None = None
    rest_rtt_updated_ms: int = 0
    rest_rtt_samples: deque[int] | None = None
    ws_healthy: bool | None = None
    ws_unhealthy_reason: str | None = None
    ws_health_updated_ms: int = 0
    sample_count: int = 0

    def __post_init__(self) -> None:
        if self.rtt_samples is None:
            self.rtt_samples = deque(maxlen=32)
        if self.rest_rtt_samples is None:
            self.rest_rtt_samples = deque(maxlen=32)


class HybridLatencyModel(LatencyModel):
    """Combines live exchange telemetry with artificial fallback and order-engine overhead."""

    def __init__(
        self,
        profiles: Mapping[str, ExchangeLatencyProfile] | None = None,
        default_profile: ExchangeLatencyProfile | None = None,
        *,
        telemetry_ttl_ms: int = 60_000,
        ewma_alpha: Decimal = DEFAULT_EWMA_ALPHA,
        seed: int | None = None,
    ) -> None:
        if telemetry_ttl_ms <= 0:
            raise ValueError("telemetry_ttl_ms must be strictly positive.")
        if ewma_alpha <= ZERO_DEC or ewma_alpha > ONE_DEC:
            raise ValueError("ewma_alpha must be in (0, 1].")

        self._profiles: dict[str, ExchangeLatencyProfile] = {
            ex.lower(): prof for ex, prof in (profiles or {}).items()
        }
        self._default_profile = default_profile or ExchangeLatencyProfile()
        self._telemetry_ttl_ms = telemetry_ttl_ms
        self._ewma_alpha = ewma_alpha
        self._one_minus_alpha = ONE_DEC - ewma_alpha
        self._rng = random.Random(seed)
        self._telemetry: dict[str, _ExchangeTelemetryState] = {}

    def _profile_for(self, exchange: str) -> ExchangeLatencyProfile:
        return self._profiles.get(exchange.lower(), self._default_profile)

    @staticmethod
    def _quantize_ms(value: Decimal) -> int:
        return int(value.quantize(ONE_DEC, rounding=ROUND_HALF_UP))

    def record_measurement(
        self,
        exchange: str,
        *,
        network_rtt_ms: int | None = None,
        feed_delay_ms: int | None = None,
        rest_rtt_ms: int | None = None,
        timestamp_ms: int | None = None,
        rest_timestamp_ms: int | None = None,
        healthy: bool | None = None,
        unhealthy_reason: str | None = None,
    ) -> None:
        ex_key = exchange.lower()
        ts_ms = timestamp_ms if timestamp_ms is not None else int(time.time() * 1000)
        rest_ts_ms = rest_timestamp_ms if rest_timestamp_ms is not None else ts_ms
        state = self._telemetry.setdefault(ex_key, _ExchangeTelemetryState())

        if healthy is not None and ts_ms > 0:
            state.ws_healthy = bool(healthy)
            state.ws_unhealthy_reason = None if healthy else unhealthy_reason
            state.ws_health_updated_ms = ts_ms

        if network_rtt_ms is not None and network_rtt_ms >= 0 and ts_ms > 0:
            val = Decimal(network_rtt_ms)
            state.rtt_ewma = (
                val
                if state.rtt_ewma is None
                else (self._ewma_alpha * val) + (self._one_minus_alpha * state.rtt_ewma)
            )
            state.rtt_updated_ms = ts_ms
            if state.rtt_samples is not None:
                state.rtt_samples.append(network_rtt_ms)
            state.sample_count += 1

        if feed_delay_ms is not None and feed_delay_ms >= 0 and ts_ms > 0:
            val = Decimal(feed_delay_ms)
            state.feed_ewma = (
                val
                if state.feed_ewma is None
                else (self._ewma_alpha * val) + (self._one_minus_alpha * state.feed_ewma)
            )
            state.feed_updated_ms = ts_ms
            state.sample_count += 1

        if rest_rtt_ms is not None and rest_rtt_ms >= 0 and rest_ts_ms > 0:
            val = Decimal(rest_rtt_ms)
            state.rest_rtt_ewma = (
                val
                if state.rest_rtt_ewma is None
                else (self._ewma_alpha * val) + (self._one_minus_alpha * state.rest_rtt_ewma)
            )
            state.rest_rtt_updated_ms = rest_ts_ms
            if state.rest_rtt_samples is not None:
                state.rest_rtt_samples.append(rest_rtt_ms)
            state.sample_count += 1

    def get_snapshot(
        self,
        exchange: str,
        now_ms: int | None = None,
    ) -> ExchangeLatencySnapshot:
        ex_key = exchange.lower()
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        profile = self._profile_for(ex_key)
        state = self._telemetry.get(ex_key)

        has_rtt = (
            state is not None
            and state.rtt_ewma is not None
            and (ts_ms - state.rtt_updated_ms) <= self._telemetry_ttl_ms
        )
        has_feed = (
            state is not None
            and state.feed_ewma is not None
            and (ts_ms - state.feed_updated_ms) <= self._telemetry_ttl_ms
        )
        has_rest_rtt = (
            state is not None
            and state.rest_rtt_ewma is not None
            and (ts_ms - state.rest_rtt_updated_ms) <= self._telemetry_ttl_ms
        )

        network_rtt_ms = (
            self._quantize_ms(state.rtt_ewma)
            if has_rtt and state is not None and state.rtt_ewma is not None
            else profile.base_network_rtt_ms
        )
        feed_delay_ms = (
            self._quantize_ms(state.feed_ewma)
            if has_feed and state is not None and state.feed_ewma is not None
            else profile.base_feed_delay_ms
        )
        rest_rtt_ms = (
            self._quantize_ms(state.rest_rtt_ewma)
            if has_rest_rtt and state is not None and state.rest_rtt_ewma is not None
            else None
        )

        jitter_ms = profile.fallback_jitter_ms
        if has_rest_rtt and state is not None and state.rest_rtt_samples and len(state.rest_rtt_samples) >= 2:
            observed_spread = max(state.rest_rtt_samples) - min(state.rest_rtt_samples)
            jitter_ms = max(observed_spread, profile.fallback_jitter_ms // 2)
        elif has_rtt and state is not None and state.rtt_samples and len(state.rtt_samples) >= 2:
            observed_spread = max(state.rtt_samples) - min(state.rtt_samples)
            # Combine observed spread with minimal synthetic jitter floor
            jitter_ms = max(observed_spread, profile.fallback_jitter_ms // 2)

        updated_at_ms = ts_ms
        if state is not None and (has_rtt or has_feed or has_rest_rtt):
            updated_at_ms = max(
                state.rtt_updated_ms,
                state.feed_updated_ms,
                state.rest_rtt_updated_ms,
            )

        feed_healthy = True
        unhealthy_reason: str | None = None
        if state is not None and state.ws_healthy is False:
            feed_healthy = False
            unhealthy_reason = state.ws_unhealthy_reason or "feed_unhealthy"

        return ExchangeLatencySnapshot(
            exchange=ex_key,
            network_rtt_ms=network_rtt_ms,
            feed_delay_ms=feed_delay_ms,
            order_processing_ms=profile.order_processing_ms,
            jitter_ms=jitter_ms,
            sample_count=state.sample_count if state is not None else 0,
            has_measured_rtt=has_rtt,
            has_measured_feed_delay=has_feed,
            updated_at_ms=updated_at_ms,
            rest_rtt_ms=rest_rtt_ms,
            has_measured_rest_rtt=has_rest_rtt,
            feed_healthy=feed_healthy,
            unhealthy_reason=unhealthy_reason,
        )

    def is_exchange_ready(
        self,
        exchange: str,
        *,
        now_ms: int | None = None,
        require_live_telemetry: bool = False,
        max_rtt_ms: int | None = None,
    ) -> tuple[bool, str | None]:
        """Verify WebSocket feed health, telemetry freshness, and RTT ceiling."""
        ex_key = exchange.lower()
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        state = self._telemetry.get(ex_key)
        snap = self.get_snapshot(ex_key, now_ms=ts_ms)

        if not snap.feed_healthy:
            return False, f"{ex_key} WebSocket unhealthy ({snap.unhealthy_reason or 'degraded'})"

        if require_live_telemetry:
            has_fresh_ws_health = (
                state is not None
                and state.ws_healthy is True
                and state.ws_health_updated_ms > 0
                and (ts_ms - state.ws_health_updated_ms) <= self._telemetry_ttl_ms
            )
            if not (has_fresh_ws_health or snap.has_measured_rtt):
                return False, f"{ex_key} WebSocket telemetry missing or stale"

        if max_rtt_ms is not None and max_rtt_ms > 0:
            if snap.has_measured_rtt and snap.network_rtt_ms > max_rtt_ms:
                return (
                    False,
                    f"{ex_key} WebSocket RTT {snap.network_rtt_ms}ms exceeds limit {max_rtt_ms}ms",
                )
            if snap.has_measured_rest_rtt and snap.rest_rtt_ms is not None and snap.rest_rtt_ms > max_rtt_ms:
                return (
                    False,
                    f"{ex_key} REST RTT {snap.rest_rtt_ms}ms exceeds limit {max_rtt_ms}ms",
                )

        return True, None

    def sample_leg_latency_ms(
        self,
        exchange: str,
        leg: str = "order",
        now_ms: int | None = None,
    ) -> int:
        snap = self.get_snapshot(exchange, now_ms=now_ms)
        jitter = _sample_bounded_jitter_ms(self._rng, snap.jitter_ms)
        if leg == "feed":
            return snap.feed_delay_ms + (jitter // 2)
        # REST order flight uses measured HTTP REST RTT when available, else WS/baseline RTT
        effective_rtt = (
            snap.rest_rtt_ms
            if snap.has_measured_rest_rtt and snap.rest_rtt_ms is not None
            else snap.network_rtt_ms
        )
        return (effective_rtt // 2) + snap.order_processing_ms + jitter

    def reset(self) -> None:
        self._telemetry.clear()
