"""Shadow-mode REST order payload builder, rate limiter, and dispatch simulator.

Strictly Shadow Mode: constructs realistic exchange REST payloads and validates
rate limits and filters in memory without API keys, signatures, or network calls.
"""

from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
import random
import uuid

from loguru import logger

from arb_bot.core.exchange_rules import ExchangeRulesRegistry

ZERO = Decimal("0")


def _to_exchange_symbol(pair: str) -> str:
    return pair.replace("/", "").upper()


@dataclass(frozen=True)
class ExchangeRestLimitConfig:
    """Sliding-window REST order rate limit for an exchange."""

    max_orders: int = 50
    window_ms: int = 10_000


class RestRateLimiter:
    """Tracks per-exchange REST order request timestamps in a sliding window."""

    def __init__(
        self,
        limits: Mapping[str, ExchangeRestLimitConfig] | None = None,
        default_limit: ExchangeRestLimitConfig | None = None,
    ) -> None:
        self._limits: dict[str, ExchangeRestLimitConfig] = {
            ex.lower(): cfg for ex, cfg in (limits or {}).items()
        }
        self._default_limit = default_limit or ExchangeRestLimitConfig()
        self._history: dict[str, deque[int]] = {}

    def reset(self) -> None:
        """Clear all recorded REST request timestamps."""
        self._history.clear()

    def _prune(self, ex_key: str, now_ms: int, window_ms: int) -> deque[int]:
        bucket = self._history.setdefault(ex_key, deque())
        cutoff = now_ms - window_ms
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()
        return bucket

    def try_acquire(self, exchange: str, now_ms: int) -> tuple[bool, str | None]:
        """Attempt to consume one REST order slot for `exchange` at `now_ms`."""
        ex_key = exchange.lower()
        cfg = self._limits.get(ex_key, self._default_limit)
        if cfg.max_orders <= 0:
            return False, f"REST order placement disabled on {ex_key} (max_orders=0)."
        bucket = self._prune(ex_key, now_ms, cfg.window_ms)
        if len(bucket) >= cfg.max_orders:
            return (
                False,
                f"HTTP 429 REST rate limit exceeded on {ex_key} "
                f"({len(bucket)}/{cfg.max_orders} orders in {cfg.window_ms}ms)",
            )
        bucket.append(now_ms)
        return True, None


@dataclass(frozen=True)
class SimulatedRestOrderAck:
    """Result of dry-run REST order validation and dispatch simulation."""

    accepted: bool
    exchange: str
    endpoint: str
    client_order_id: str
    payload: dict[str, str]
    http_status: int
    error_code: str | None = None
    error_message: str | None = None
    ambiguous_fill: bool = False


class SimulatedRestOrderClient:
    """Builds and validates realistic Binance/Bybit REST order requests in Shadow Mode."""

    def __init__(
        self,
        *,
        rules_registry: ExchangeRulesRegistry | None = None,
        rate_limiter: RestRateLimiter | None = None,
        order_type: str = "limit_ioc",
        transient_5xx_bps: int = 0,
        timeout_bps: int = 0,
        timeout_fill_prob_bps: int = 5_000,
        seed: int | None = None,
    ) -> None:
        normalized_type = order_type.strip().lower()
        if normalized_type not in {"market", "limit_ioc"}:
            raise ValueError(
                f"Unsupported REST order_type '{order_type}'; expected 'market' or 'limit_ioc'."
            )
        self._rules = rules_registry
        self._rate_limiter = rate_limiter or RestRateLimiter()
        self._order_type = normalized_type
        self._transient_5xx_bps = self._validate_bps(transient_5xx_bps, "transient_5xx_bps")
        self._timeout_bps = self._validate_bps(timeout_bps, "timeout_bps")
        self._timeout_fill_prob_bps = self._validate_bps(
            timeout_fill_prob_bps,
            "timeout_fill_prob_bps",
        )
        self._rng = random.Random(seed)

    @staticmethod
    def _validate_bps(value: int, field_name: str) -> int:
        if isinstance(value, (float, bool)) or not isinstance(value, int):
            raise ValueError(f"{field_name} must be an integer in [0, 10000].")
        if value < 0 or value > 10_000:
            raise ValueError(f"{field_name} must be in [0, 10000].")
        return value

    def update_parameters(
        self,
        *,
        order_type: str | None = None,
        transient_5xx_bps: int | None = None,
        timeout_bps: int | None = None,
        timeout_fill_prob_bps: int | None = None,
    ) -> None:
        """Dynamically update REST fault-injection parameters during SIGHUP reload."""
        if order_type is not None:
            norm = order_type.strip().lower()
            if norm not in {"market", "limit_ioc"}:
                raise ValueError(
                    f"Unsupported REST order_type '{order_type}'; expected 'market' or 'limit_ioc'."
                )
            self._order_type = norm
        if transient_5xx_bps is not None:
            self._transient_5xx_bps = self._validate_bps(transient_5xx_bps, "transient_5xx_bps")
        if timeout_bps is not None:
            self._timeout_bps = self._validate_bps(timeout_bps, "timeout_bps")
        if timeout_fill_prob_bps is not None:
            self._timeout_fill_prob_bps = self._validate_bps(
                timeout_fill_prob_bps,
                "timeout_fill_prob_bps",
            )

    def reconcile_ambiguous_order(self, ack: SimulatedRestOrderAck) -> bool:
        """Resolve an ambiguous HTTP 504 timeout via simulated order-status reconciliation."""
        if not ack.ambiguous_fill:
            return ack.accepted
        if self._timeout_fill_prob_bps <= 0:
            return False
        if self._timeout_fill_prob_bps >= 10_000:
            return True
        return self._rng.randint(1, 10_000) <= self._timeout_fill_prob_bps

    @property
    def order_type(self) -> str:
        """Configured REST order type ('market' or 'limit_ioc')."""
        return self._order_type

    @staticmethod
    def build_payload(
        *,
        exchange: str,
        pair: str,
        side: str,
        qty: Decimal,
        price: Decimal,
        order_type: str,
        client_order_id: str,
    ) -> tuple[str, dict[str, str]]:
        """Build exchange-accurate dry-run REST endpoint and JSON parameters."""
        ex_key = exchange.lower()
        ex_symbol = _to_exchange_symbol(pair)
        side_up = side.upper()
        is_limit = order_type == "limit_ioc"

        if ex_key == "bybit":
            payload: dict[str, str] = {
                "category": "spot",
                "symbol": ex_symbol,
                "side": "Buy" if side_up == "BUY" else "Sell",
                "orderType": "Limit" if is_limit else "Market",
                "qty": str(qty),
                "orderLinkId": client_order_id,
            }
            if is_limit:
                payload["price"] = str(price)
                payload["timeInForce"] = "IOC"
            else:
                payload["marketUnit"] = "baseCoin"
            return "POST /v5/order/create", payload

        # Default / Binance Spot REST v3
        payload = {
            "symbol": ex_symbol,
            "side": side_up,
            "type": "LIMIT" if is_limit else "MARKET",
            "quantity": str(qty),
            "newClientOrderId": client_order_id,
        }
        if is_limit:
            payload["price"] = str(price)
            payload["timeInForce"] = "IOC"
        return "POST /api/v3/order", payload

    def dispatch_shadow_order(
        self,
        *,
        exchange: str,
        pair: str,
        side: str,
        qty: Decimal,
        price: Decimal,
        now_ms: int,
        order_type: str | None = None,
    ) -> SimulatedRestOrderAck:
        """Validate rate limits and symbol filters, then emit a Shadow Mode REST ack."""
        ex_key = exchange.lower()
        eff_type = (order_type or self._order_type).strip().lower()
        client_id = f"shadow-{uuid.uuid4().hex[:20]}"
        endpoint, payload = self.build_payload(
            exchange=ex_key,
            pair=pair,
            side=side,
            qty=qty,
            price=price,
            order_type=eff_type,
            client_order_id=client_id,
        )

        allowed, rate_err = self._rate_limiter.try_acquire(ex_key, now_ms)
        if not allowed:
            logger.warning(
                "Shadow REST order rejected (429) | exchange={} | endpoint={} | err={}",
                ex_key,
                endpoint,
                rate_err,
            )
            return SimulatedRestOrderAck(
                accepted=False,
                exchange=ex_key,
                endpoint=endpoint,
                client_order_id=client_id,
                payload=payload,
                http_status=429,
                error_code="RATE_LIMIT",
                error_message=rate_err,
            )

        if self._rules is not None:
            sym_rules = self._rules.get_symbol_rules(ex_key, pair)
            if sym_rules is not None:
                filter_err = sym_rules.validate_order(qty, price)
                if filter_err is not None:
                    logger.warning(
                        "Shadow REST order rejected (400 filter) | exchange={} | endpoint={} | err={}",
                        ex_key,
                        endpoint,
                        filter_err,
                    )
                    return SimulatedRestOrderAck(
                        accepted=False,
                        exchange=ex_key,
                        endpoint=endpoint,
                        client_order_id=client_id,
                        payload=payload,
                        http_status=400,
                        error_code="FILTER_FAILURE",
                        error_message=filter_err,
                    )

        if self._transient_5xx_bps > 0 and self._rng.randint(1, 10_000) <= self._transient_5xx_bps:
            err_5xx = f"HTTP 503 transient exchange error on {ex_key} ({endpoint})"
            logger.warning(
                "Shadow REST order failed (503) | exchange={} | endpoint={} | cid={}",
                ex_key,
                endpoint,
                client_id,
            )
            return SimulatedRestOrderAck(
                accepted=False,
                exchange=ex_key,
                endpoint=endpoint,
                client_order_id=client_id,
                payload=payload,
                http_status=503,
                error_code="TRANSIENT_5XX",
                error_message=err_5xx,
                ambiguous_fill=False,
            )

        if self._timeout_bps > 0 and self._rng.randint(1, 10_000) <= self._timeout_bps:
            err_to = f"HTTP 504 REST timeout on {ex_key} ({endpoint}); order state ambiguous"
            logger.warning(
                "Shadow REST order timed out (504 ambiguous) | exchange={} | endpoint={} | cid={}",
                ex_key,
                endpoint,
                client_id,
            )
            return SimulatedRestOrderAck(
                accepted=False,
                exchange=ex_key,
                endpoint=endpoint,
                client_order_id=client_id,
                payload=payload,
                http_status=504,
                error_code="REST_TIMEOUT",
                error_message=err_to,
                ambiguous_fill=True,
            )

        logger.debug(
            "Shadow REST order dispatched | exchange={} | endpoint={} | payload={}",
            ex_key,
            endpoint,
            payload,
        )
        return SimulatedRestOrderAck(
            accepted=True,
            exchange=ex_key,
            endpoint=endpoint,
            client_order_id=client_id,
            payload=payload,
            http_status=200,
        )
