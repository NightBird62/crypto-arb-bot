"""Latency models and live-plus-synthetic telemetry abstractions (no float, no time, no sleep)."""

import random
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

from arb_bot.core.errors import (
    ExchangeReadinessCode,
    ExchangeReadinessResult,
    LatencyWarmupError,
)
from arb_bot.core.models import ExchangeTelemetry
from arb_bot.core.types import (
    ONE,
    ZERO,
    ExchangeId,
    LatencyLeg,
    LatencyMode,
    median_int,
    to_strict_decimal,
)

DEFAULT_EWMA_ALPHA = Decimal("0.3")


@dataclass(frozen=True, slots=True)
class ExchangeLatencyProfile:
    """Baseline synthetic latency parameters (in milliseconds) for an exchange."""

    base_network_rtt_ms: int = 50
    base_feed_delay_ms: int = 15
    order_processing_ms: int = 25
    fallback_jitter_ms: int = 16
    base_order_processing_ms: Decimal | None = None

    def __post_init__(self) -> None:
        if (
            self.base_network_rtt_ms < 0
            or self.base_feed_delay_ms < 0
            or self.order_processing_ms < 0
            or self.fallback_jitter_ms < 0
        ):
            raise ValueError("Latency profile durations must be non-negative.")
        if self.base_order_processing_ms is not None:
            parsed = to_strict_decimal(
                self.base_order_processing_ms,
                "base_order_processing_ms",
            )
            if parsed < ZERO:
                raise ValueError("base_order_processing_ms must be non-negative.")
            object.__setattr__(self, "base_order_processing_ms", parsed)

    @property
    def effective_base_order_processing_ms(self) -> Decimal:
        """Return configured Decimal base_order_processing_ms or fallback order_processing_ms."""
        if self.base_order_processing_ms is not None:
            return self.base_order_processing_ms
        return Decimal(self.order_processing_ms)


@dataclass(frozen=True, slots=True)
class ExchangeLatencySnapshot:
    """Current effective latency breakdown (ms) for an exchange."""

    exchange: ExchangeId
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
    rest_rtt_sample_count: int = 0
    feed_healthy: bool = True
    unhealthy_reason: str | None = None

    @property
    def effective_rtt_ms(self) -> int:
        """Return measured REST RTT if available, otherwise WebSocket/profile network RTT."""
        if self.has_measured_rest_rtt and self.rest_rtt_ms is not None:
            return self.rest_rtt_ms
        return self.network_rtt_ms

    @property
    def expected_order_latency_ms(self) -> int:
        """Expected one-way order arrival latency: RTT/2 + order processing + half jitter."""
        return (self.effective_rtt_ms // 2) + self.order_processing_ms + (self.jitter_ms // 2)


class LatencyModel(ABC):
    """Abstract port for collecting and sampling per-exchange execution latencies."""

    @abstractmethod
    def record_measurement(
        self,
        exchange: ExchangeId | str,
        *,
        network_rtt_ms: int | None = None,
        feed_delay_ms: int | None = None,
        rest_rtt_ms: int | None = None,
        rest_rtt_samples: Sequence[int] | None = None,
        timestamp_ms: int,
        rest_timestamp_ms: int | None = None,
        healthy: bool | None = None,
        unhealthy_reason: str | None = None,
    ) -> None:
        """Ingest a live latency measurement for `exchange` at `timestamp_ms`."""

    def record_telemetry(self, telemetry: ExchangeTelemetry, *, now_ms: int | None = None) -> None:
        """Ingest a typed ExchangeTelemetry frame."""
        has_ws_payload = (
            telemetry.updated_at_ms > 0
            or telemetry.network_rtt_ms is not None
            or telemetry.feed_delay_ms is not None
            or telemetry.unhealthy_reason is not None
            or not telemetry.healthy
        )
        ts_ms = (
            telemetry.updated_at_ms
            if telemetry.updated_at_ms > 0
            else ((now_ms or 0) if has_ws_payload else 0)
        )
        rest_ts_ms = (
            telemetry.rest_updated_at_ms
            if telemetry.rest_updated_at_ms is not None
            else (ts_ms if ts_ms > 0 else (now_ms or 0))
        )
        self.record_measurement(
            telemetry.exchange,
            network_rtt_ms=telemetry.network_rtt_ms,
            feed_delay_ms=telemetry.feed_delay_ms,
            rest_rtt_ms=telemetry.rest_rtt_ms,
            rest_rtt_samples=telemetry.rest_rtt_samples or None,
            timestamp_ms=ts_ms,
            rest_timestamp_ms=rest_ts_ms,
            healthy=telemetry.healthy if has_ws_payload else None,
            unhealthy_reason=telemetry.unhealthy_reason if has_ws_payload else None,
        )

    def is_exchange_ready(
        self,
        exchange: ExchangeId | str,
        *,
        now_ms: int,
        require_live_telemetry: bool = False,
        max_rtt_ms: int | None = None,
    ) -> ExchangeReadinessResult:
        """Return ExchangeReadinessResult indicating whether `exchange` feed/network is healthy."""
        return ExchangeReadinessResult(ready=True)

    @abstractmethod
    def sample_leg_latency_ms(
        self,
        exchange: ExchangeId | str,
        leg: LatencyLeg | str = LatencyLeg.ORDER,
        *,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> int:
        """Sample realistic latency in milliseconds for a trade leg (`order` or `feed`)."""

    @abstractmethod
    def get_snapshot(
        self,
        exchange: ExchangeId | str,
        *,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> ExchangeLatencySnapshot:
        """Return effective latency statistics for `exchange`."""

    @abstractmethod
    def reset(self) -> None:
        """Reset any dynamic latency telemetry state."""


class ZeroLatencyModel(LatencyModel):
    """Deterministic zero-latency model for baseline tests."""

    def record_measurement(
        self,
        exchange: ExchangeId | str,
        *,
        network_rtt_ms: int | None = None,
        feed_delay_ms: int | None = None,
        rest_rtt_ms: int | None = None,
        rest_rtt_samples: Sequence[int] | None = None,
        timestamp_ms: int,
        rest_timestamp_ms: int | None = None,
        healthy: bool | None = None,
        unhealthy_reason: str | None = None,
    ) -> None:
        return None

    def sample_leg_latency_ms(
        self,
        exchange: ExchangeId | str,
        leg: LatencyLeg | str = LatencyLeg.ORDER,
        *,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> int:
        return 0

    def get_snapshot(
        self,
        exchange: ExchangeId | str,
        *,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> ExchangeLatencySnapshot:
        return ExchangeLatencySnapshot(
            exchange=ExchangeId.parse(exchange),
            network_rtt_ms=0,
            feed_delay_ms=0,
            order_processing_ms=0,
            jitter_ms=0,
            sample_count=0,
            has_measured_rtt=False,
            has_measured_feed_delay=False,
            updated_at_ms=now_ms,
        )

    def reset(self) -> None:
        return None


def _sample_bounded_jitter_ms(
    rng: random.Random,
    max_jitter_ms: int,
    *,
    tail_spike_pct: int = 5,
) -> int:
    """Sample positive right-skewed integer jitter in [0, max_jitter_ms] without floats."""
    if max_jitter_ms <= 0:
        return 0
    half = max_jitter_ms // 2
    rem = max_jitter_ms - half
    base_jitter = rng.randint(0, half) + rng.randint(0, rem)
    clamped_pct = max(0, min(100, tail_spike_pct))
    if clamped_pct > 0 and rng.randint(1, 100) <= clamped_pct:
        return min(max_jitter_ms * 2, base_jitter + half)
    return base_jitter


class SyntheticLatencyModel(LatencyModel):
    """Purely synthetic per-exchange latency model using configured profiles and jitter."""

    def __init__(
        self,
        profiles: (
            Mapping[ExchangeId, ExchangeLatencyProfile]
            | Mapping[str, ExchangeLatencyProfile]
            | None
        ) = None,
        default_profile: ExchangeLatencyProfile | None = None,
        seed: int | None = None,
    ) -> None:
        self._profiles: dict[ExchangeId, ExchangeLatencyProfile] = {
            ExchangeId.parse(ex): prof for ex, prof in (profiles or {}).items()
        }
        self._default_profile = default_profile or ExchangeLatencyProfile()
        self._rng = random.Random(seed)

    def _profile_for(self, exchange: ExchangeId) -> ExchangeLatencyProfile:
        return self._profiles.get(exchange, self._default_profile)

    def record_measurement(
        self,
        exchange: ExchangeId | str,
        *,
        network_rtt_ms: int | None = None,
        feed_delay_ms: int | None = None,
        rest_rtt_ms: int | None = None,
        rest_rtt_samples: Sequence[int] | None = None,
        timestamp_ms: int,
        rest_timestamp_ms: int | None = None,
        healthy: bool | None = None,
        unhealthy_reason: str | None = None,
    ) -> None:
        return None

    def sample_leg_latency_ms(
        self,
        exchange: ExchangeId | str,
        leg: LatencyLeg | str = LatencyLeg.ORDER,
        *,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> int:
        ex_id = ExchangeId.parse(exchange)
        parsed_leg = LatencyLeg.parse(leg)
        profile = self._profile_for(ex_id)
        jitter = _sample_bounded_jitter_ms(self._rng, profile.fallback_jitter_ms)
        if parsed_leg is LatencyLeg.FEED:
            return profile.base_feed_delay_ms + (jitter // 2)
        return (profile.base_network_rtt_ms // 2) + profile.order_processing_ms + jitter

    def get_snapshot(
        self,
        exchange: ExchangeId | str,
        *,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> ExchangeLatencySnapshot:
        ex_id = ExchangeId.parse(exchange)
        profile = self._profile_for(ex_id)
        return ExchangeLatencySnapshot(
            exchange=ex_id,
            network_rtt_ms=profile.base_network_rtt_ms,
            feed_delay_ms=profile.base_feed_delay_ms,
            order_processing_ms=profile.order_processing_ms,
            jitter_ms=profile.fallback_jitter_ms,
            sample_count=0,
            has_measured_rtt=False,
            has_measured_feed_delay=False,
            updated_at_ms=now_ms,
        )

    def reset(self) -> None:
        return None


@dataclass(slots=True)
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
    rest_window_size: int = 25

    def __post_init__(self) -> None:
        if self.rtt_samples is None:
            self.rtt_samples = deque(maxlen=32)
        if self.rest_rtt_samples is None:
            self.rest_rtt_samples = deque(maxlen=self.rest_window_size)


class HybridLatencyModel(LatencyModel):
    """Combines live exchange telemetry with artificial fallback and order-engine overhead."""

    def __init__(
        self,
        profiles: (
            Mapping[ExchangeId, ExchangeLatencyProfile]
            | Mapping[str, ExchangeLatencyProfile]
            | None
        ) = None,
        default_profile: ExchangeLatencyProfile | None = None,
        *,
        telemetry_ttl_ms: int = 60_000,
        ewma_alpha: Decimal = DEFAULT_EWMA_ALPHA,
        seed: int | None = None,
        latency_mode: LatencyMode | str = LatencyMode.HYBRID,
        min_live_rtt_samples: int = 5,
        rtt_window_size: int = 25,
        load_processing_scale_ms: Decimal = ZERO,
    ) -> None:
        if telemetry_ttl_ms <= 0:
            raise ValueError("telemetry_ttl_ms must be strictly positive.")
        if ewma_alpha <= ZERO or ewma_alpha > ONE:
            raise ValueError("ewma_alpha must be in (0, 1].")
        norm_mode = LatencyMode.parse(latency_mode)
        if min_live_rtt_samples < 1:
            raise ValueError("min_live_rtt_samples must be at least 1.")
        if rtt_window_size < 1:
            raise ValueError("rtt_window_size must be at least 1.")
        parsed_scale = to_strict_decimal(load_processing_scale_ms, "load_processing_scale_ms")
        if parsed_scale < ZERO:
            raise ValueError("load_processing_scale_ms must be non-negative.")

        self._profiles: dict[ExchangeId, ExchangeLatencyProfile] = {
            ExchangeId.parse(ex): prof for ex, prof in (profiles or {}).items()
        }
        self._default_profile = default_profile or ExchangeLatencyProfile()
        self._telemetry_ttl_ms = telemetry_ttl_ms
        self._ewma_alpha = ewma_alpha
        self._one_minus_alpha = ONE - ewma_alpha
        self._latency_mode = norm_mode
        self._min_live_rtt_samples = min_live_rtt_samples
        self._rtt_window_size = rtt_window_size
        self._load_processing_scale_ms = parsed_scale
        self._rng = random.Random(seed)
        self._telemetry: dict[ExchangeId, _ExchangeTelemetryState] = {}

    @property
    def latency_mode(self) -> LatencyMode:
        """Current latency operating mode: LIVE, HYBRID, or STATIC."""
        return self._latency_mode

    @property
    def min_live_rtt_samples(self) -> int:
        """Minimum fresh REST RTT samples required per exchange in 'live' mode."""
        return self._min_live_rtt_samples

    @property
    def rtt_window_size(self) -> int:
        """Maximum rolling window size for REST RTT samples."""
        return self._rtt_window_size

    @property
    def load_processing_scale_ms(self) -> Decimal:
        """Additional matching-engine processing latency (ms) per L2 update/sec."""
        return self._load_processing_scale_ms

    def update_parameters(
        self,
        *,
        profiles: (
            Mapping[ExchangeId, ExchangeLatencyProfile]
            | Mapping[str, ExchangeLatencyProfile]
            | None
        ) = None,
        telemetry_ttl_ms: int | None = None,
        latency_mode: LatencyMode | str | None = None,
        min_live_rtt_samples: int | None = None,
        rtt_window_size: int | None = None,
        load_processing_scale_ms: Decimal | None = None,
    ) -> None:
        """Dynamically update latency model parameters during live configuration reload."""
        if telemetry_ttl_ms is not None:
            if telemetry_ttl_ms <= 0:
                raise ValueError("telemetry_ttl_ms must be strictly positive.")
            self._telemetry_ttl_ms = telemetry_ttl_ms
        if latency_mode is not None:
            self._latency_mode = LatencyMode.parse(latency_mode)
        if min_live_rtt_samples is not None:
            if min_live_rtt_samples < 1:
                raise ValueError("min_live_rtt_samples must be at least 1.")
            self._min_live_rtt_samples = min_live_rtt_samples
        if rtt_window_size is not None:
            if rtt_window_size < 1:
                raise ValueError("rtt_window_size must be at least 1.")
            self._rtt_window_size = rtt_window_size
            for state in self._telemetry.values():
                state.rest_window_size = rtt_window_size
                if state.rest_rtt_samples is not None:
                    state.rest_rtt_samples = deque(
                        list(state.rest_rtt_samples)[-rtt_window_size:],
                        maxlen=rtt_window_size,
                    )
        if load_processing_scale_ms is not None:
            parsed_scale = to_strict_decimal(load_processing_scale_ms, "load_processing_scale_ms")
            if parsed_scale < ZERO:
                raise ValueError("load_processing_scale_ms must be non-negative.")
            self._load_processing_scale_ms = parsed_scale
        if profiles is not None:
            self._profiles = {
                ExchangeId.parse(ex): prof for ex, prof in profiles.items()
            }

    def _profile_for(self, exchange: ExchangeId) -> ExchangeLatencyProfile:
        return self._profiles.get(exchange, self._default_profile)

    @staticmethod
    def _quantize_ms(value: Decimal) -> int:
        return int(value.quantize(ONE, rounding=ROUND_HALF_UP))

    @staticmethod
    def _update_ewma(prev: Decimal | None, sample: int, alpha: Decimal) -> Decimal:
        val = Decimal(sample)
        if prev is None:
            return val
        return (alpha * val) + ((ONE - alpha) * prev)

    def _effective_order_processing_ms(
        self,
        profile: ExchangeLatencyProfile,
        update_rate: Decimal | None,
    ) -> int:
        if self._latency_mode is LatencyMode.STATIC:
            return profile.order_processing_ms

        rate = update_rate if update_rate is not None and update_rate > ZERO else ZERO
        if rate > ZERO and self._load_processing_scale_ms > ZERO:
            scaled = profile.effective_base_order_processing_ms + (
                self._load_processing_scale_ms * rate
            )
            return self._quantize_ms(scaled)

        match self._latency_mode:
            case LatencyMode.LIVE:
                return self._quantize_ms(profile.effective_base_order_processing_ms)
            case LatencyMode.HYBRID:
                if update_rate is not None and profile.base_order_processing_ms is not None:
                    return self._quantize_ms(profile.base_order_processing_ms)
                return profile.order_processing_ms
            case LatencyMode.STATIC:
                return profile.order_processing_ms

    def _compute_observed_jitter_ms(
        self,
        *,
        profile: ExchangeLatencyProfile,
        state: _ExchangeTelemetryState | None,
        has_rtt: bool,
        has_rest_rtt: bool,
    ) -> int:
        if (
            has_rest_rtt
            and state is not None
            and state.rest_rtt_samples
            and len(state.rest_rtt_samples) >= 2
        ):
            observed_spread = max(state.rest_rtt_samples) - min(state.rest_rtt_samples)
            if self._latency_mode is LatencyMode.LIVE:
                return observed_spread
            return max(observed_spread, profile.fallback_jitter_ms // 2)
        if has_rtt and state is not None and state.rtt_samples and len(state.rtt_samples) >= 2:
            observed_spread = max(state.rtt_samples) - min(state.rtt_samples)
            return max(observed_spread, profile.fallback_jitter_ms // 2)
        return profile.fallback_jitter_ms

    def record_measurement(
        self,
        exchange: ExchangeId | str,
        *,
        network_rtt_ms: int | None = None,
        feed_delay_ms: int | None = None,
        rest_rtt_ms: int | None = None,
        rest_rtt_samples: Sequence[int] | None = None,
        timestamp_ms: int,
        rest_timestamp_ms: int | None = None,
        healthy: bool | None = None,
        unhealthy_reason: str | None = None,
    ) -> None:
        ex_key = ExchangeId.parse(exchange)
        rest_ts_ms = rest_timestamp_ms if rest_timestamp_ms is not None else timestamp_ms
        state = self._telemetry.setdefault(
            ex_key,
            _ExchangeTelemetryState(rest_window_size=self._rtt_window_size),
        )

        if healthy is not None and timestamp_ms > 0:
            state.ws_healthy = bool(healthy)
            state.ws_unhealthy_reason = None if healthy else unhealthy_reason
            state.ws_health_updated_ms = timestamp_ms

        if network_rtt_ms is not None and network_rtt_ms >= 0 and timestamp_ms > 0:
            state.rtt_ewma = self._update_ewma(state.rtt_ewma, network_rtt_ms, self._ewma_alpha)
            state.rtt_updated_ms = timestamp_ms
            if state.rtt_samples is not None:
                state.rtt_samples.append(network_rtt_ms)
            state.sample_count += 1

        if feed_delay_ms is not None and feed_delay_ms >= 0 and timestamp_ms > 0:
            state.feed_ewma = self._update_ewma(state.feed_ewma, feed_delay_ms, self._ewma_alpha)
            state.feed_updated_ms = timestamp_ms
            state.sample_count += 1

        if rest_rtt_samples is not None and rest_ts_ms > 0:
            valid_samples = [
                int(s)
                for s in rest_rtt_samples
                if not isinstance(s, bool) and isinstance(s, int) and s >= 0
            ]
            if valid_samples:
                trimmed = valid_samples[-self._rtt_window_size :]
                state.rest_rtt_samples = deque(trimmed, maxlen=self._rtt_window_size)
                state.rest_rtt_updated_ms = rest_ts_ms
                state.rest_rtt_ewma = (
                    Decimal(rest_rtt_ms)
                    if rest_rtt_ms is not None and rest_rtt_ms >= 0
                    else Decimal(median_int(trimmed))
                )
                state.sample_count += 1
        elif rest_rtt_ms is not None and rest_rtt_ms >= 0 and rest_ts_ms > 0:
            state.rest_rtt_ewma = self._update_ewma(
                state.rest_rtt_ewma, rest_rtt_ms, self._ewma_alpha
            )
            state.rest_rtt_updated_ms = rest_ts_ms
            if state.rest_rtt_samples is not None:
                state.rest_rtt_samples.append(rest_rtt_ms)
            state.sample_count += 1

    def get_snapshot(
        self,
        exchange: ExchangeId | str,
        *,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> ExchangeLatencySnapshot:
        ex_key = ExchangeId.parse(exchange)
        profile = self._profile_for(ex_key)
        order_processing_ms = self._effective_order_processing_ms(profile, update_rate)

        if self._latency_mode is LatencyMode.STATIC:
            return ExchangeLatencySnapshot(
                exchange=ex_key,
                network_rtt_ms=profile.base_network_rtt_ms,
                feed_delay_ms=profile.base_feed_delay_ms,
                order_processing_ms=order_processing_ms,
                jitter_ms=profile.fallback_jitter_ms,
                sample_count=0,
                has_measured_rtt=False,
                has_measured_feed_delay=False,
                updated_at_ms=now_ms,
                rest_rtt_ms=None,
                has_measured_rest_rtt=False,
                rest_rtt_sample_count=0,
                feed_healthy=True,
                unhealthy_reason=None,
            )

        state = self._telemetry.get(ex_key)

        has_rtt = (
            state is not None
            and state.rtt_ewma is not None
            and (now_ms - state.rtt_updated_ms) <= self._telemetry_ttl_ms
        )
        has_feed = (
            state is not None
            and state.feed_ewma is not None
            and (now_ms - state.feed_updated_ms) <= self._telemetry_ttl_ms
        )
        has_rest_rtt = (
            state is not None
            and state.rest_rtt_ewma is not None
            and state.rest_rtt_updated_ms > 0
            and (now_ms - state.rest_rtt_updated_ms) <= self._telemetry_ttl_ms
        )
        rest_rtt_sample_count = (
            len(state.rest_rtt_samples)
            if has_rest_rtt and state is not None and state.rest_rtt_samples is not None
            else 0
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

        jitter_ms = self._compute_observed_jitter_ms(
            profile=profile,
            state=state,
            has_rtt=has_rtt,
            has_rest_rtt=has_rest_rtt,
        )

        updated_at_ms = now_ms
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
            order_processing_ms=order_processing_ms,
            jitter_ms=jitter_ms,
            sample_count=state.sample_count if state is not None else 0,
            has_measured_rtt=has_rtt,
            has_measured_feed_delay=has_feed,
            updated_at_ms=updated_at_ms,
            rest_rtt_ms=rest_rtt_ms,
            has_measured_rest_rtt=has_rest_rtt,
            rest_rtt_sample_count=rest_rtt_sample_count,
            feed_healthy=feed_healthy,
            unhealthy_reason=unhealthy_reason,
        )

    def is_exchange_ready(
        self,
        exchange: ExchangeId | str,
        *,
        now_ms: int,
        require_live_telemetry: bool = False,
        max_rtt_ms: int | None = None,
    ) -> ExchangeReadinessResult:
        """Verify WebSocket feed health, live REST RTT warm-up, telemetry freshness, and RTT ceiling."""
        if self._latency_mode is LatencyMode.STATIC:
            return ExchangeReadinessResult(ready=True)

        ex_key = ExchangeId.parse(exchange)
        state = self._telemetry.get(ex_key)
        snap = self.get_snapshot(ex_key, now_ms=now_ms)

        if not snap.feed_healthy:
            return ExchangeReadinessResult(
                ready=False,
                code=ExchangeReadinessCode.FEED_UNHEALTHY,
                reason=f"{ex_key} WebSocket unhealthy ({snap.unhealthy_reason or 'degraded'})",
            )

        if self._latency_mode is LatencyMode.LIVE and (
            not snap.has_measured_rest_rtt
            or snap.rest_rtt_sample_count < self._min_live_rtt_samples
        ):
            return ExchangeReadinessResult(
                ready=False,
                code=ExchangeReadinessCode.WARMUP_INCOMPLETE,
                reason=(
                    f"{ex_key} live REST RTT warm-up incomplete "
                    f"({snap.rest_rtt_sample_count}/{self._min_live_rtt_samples} fresh samples)"
                ),
            )

        if require_live_telemetry:
            has_fresh_ws_health = (
                state is not None
                and state.ws_healthy is True
                and state.ws_health_updated_ms > 0
                and (now_ms - state.ws_health_updated_ms) <= self._telemetry_ttl_ms
            )
            if not (has_fresh_ws_health or snap.has_measured_rtt):
                return ExchangeReadinessResult(
                    ready=False,
                    code=ExchangeReadinessCode.TELEMETRY_STALE,
                    reason=f"{ex_key} WebSocket telemetry missing or stale",
                )

        if max_rtt_ms is not None and max_rtt_ms > 0:
            if snap.has_measured_rtt and snap.network_rtt_ms > max_rtt_ms:
                return ExchangeReadinessResult(
                    ready=False,
                    code=ExchangeReadinessCode.WS_RTT_EXCEEDED,
                    reason=f"{ex_key} WebSocket RTT {snap.network_rtt_ms}ms exceeds limit {max_rtt_ms}ms",
                )
            if (
                snap.has_measured_rest_rtt
                and snap.rest_rtt_ms is not None
                and snap.rest_rtt_ms > max_rtt_ms
            ):
                return ExchangeReadinessResult(
                    ready=False,
                    code=ExchangeReadinessCode.REST_RTT_EXCEEDED,
                    reason=f"{ex_key} REST RTT {snap.rest_rtt_ms}ms exceeds limit {max_rtt_ms}ms",
                )

        return ExchangeReadinessResult(ready=True)

    def sample_leg_latency_ms(
        self,
        exchange: ExchangeId | str,
        leg: LatencyLeg | str = LatencyLeg.ORDER,
        *,
        now_ms: int,
        update_rate: Decimal | None = None,
    ) -> int:
        ex_key = ExchangeId.parse(exchange)
        parsed_leg = LatencyLeg.parse(leg)
        snap = self.get_snapshot(ex_key, now_ms=now_ms, update_rate=update_rate)

        match self._latency_mode:
            case LatencyMode.STATIC:
                jitter = _sample_bounded_jitter_ms(self._rng, snap.jitter_ms)
                if parsed_leg is LatencyLeg.FEED:
                    return snap.feed_delay_ms + (jitter // 2)
                return (snap.network_rtt_ms // 2) + snap.order_processing_ms + jitter
            case LatencyMode.LIVE:
                state = self._telemetry.get(ex_key)
                if parsed_leg is LatencyLeg.FEED:
                    if (
                        snap.has_measured_rest_rtt
                        and state is not None
                        and state.rest_rtt_samples is not None
                        and len(state.rest_rtt_samples) >= self._min_live_rtt_samples
                    ):
                        samples = list(state.rest_rtt_samples)
                        median_rtt = median_int(samples)
                        deviations = [sample_rtt - median_rtt for sample_rtt in samples]
                        empirical_jitter = self._rng.choice(deviations)
                        return max(0, snap.feed_delay_ms + (empirical_jitter // 2))
                    jitter = _sample_bounded_jitter_ms(self._rng, snap.jitter_ms)
                    return max(0, snap.feed_delay_ms + (jitter // 2))

                if (
                    not snap.has_measured_rest_rtt
                    or state is None
                    or state.rest_rtt_samples is None
                    or len(state.rest_rtt_samples) < self._min_live_rtt_samples
                ):
                    raise LatencyWarmupError(
                        f"{ex_key} live REST RTT warm-up incomplete "
                        f"({snap.rest_rtt_sample_count}/{self._min_live_rtt_samples} fresh samples)"
                    )
                samples = list(state.rest_rtt_samples)
                median_rtt = median_int(samples)
                deviations = [sample_rtt - median_rtt for sample_rtt in samples]
                empirical_jitter = self._rng.choice(deviations)
                effective_rtt = snap.rest_rtt_ms if snap.rest_rtt_ms is not None else median_rtt
                network_one_way = max(0, (effective_rtt // 2) + empirical_jitter)
                return network_one_way + snap.order_processing_ms
            case LatencyMode.HYBRID:
                tail_spike_pct = (
                    min(50, 5 + int(update_rate))
                    if update_rate is not None and update_rate > ZERO
                    else 5
                )
                jitter = _sample_bounded_jitter_ms(
                    self._rng,
                    snap.jitter_ms,
                    tail_spike_pct=tail_spike_pct,
                )
                if parsed_leg is LatencyLeg.FEED:
                    return snap.feed_delay_ms + (jitter // 2)
                return (snap.effective_rtt_ms // 2) + snap.order_processing_ms + jitter

    def reset(self) -> None:
        self._telemetry.clear()
