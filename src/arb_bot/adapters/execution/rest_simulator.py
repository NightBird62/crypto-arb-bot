"""Shadow-mode REST order payload builder, rate limiter, and dispatch simulator.

Strictly Shadow Mode: constructs realistic exchange REST payloads and validates
rate limits and filters in memory without API keys, signatures, or network calls.
"""

import random
import uuid
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal

from loguru import logger

from arb_bot.core.exchange_rules import ExchangeRulesRegistry
from arb_bot.core.types import ExchangeId, OrderType, Side, to_exchange_symbol


@dataclass(frozen=True, slots=True)
class ExchangeRestLimitConfig:
    """Sliding-window REST order rate limit for an exchange."""

    max_orders: int = 50
    window_ms: int = 10_000


class RestRateLimiter:
    """Tracks per-exchange REST order request timestamps in a sliding window."""

    def __init__(
        self,
        limits: (
            Mapping[ExchangeId, ExchangeRestLimitConfig]
            | Mapping[str, ExchangeRestLimitConfig]
            | None
        ) = None,
        default_limit: ExchangeRestLimitConfig | None = None,
        *,
        ip_ban_after_429_strikes: int = 0,
        ip_ban_duration_ms: int = 60_000,
    ) -> None:
        if ip_ban_after_429_strikes < 0:
            raise ValueError("ip_ban_after_429_strikes must be non-negative.")
        if ip_ban_duration_ms <= 0:
            raise ValueError("ip_ban_duration_ms must be strictly positive.")
        self._limits: dict[ExchangeId, ExchangeRestLimitConfig] = {
            ExchangeId.parse(ex): cfg for ex, cfg in (limits or {}).items()
        }
        self._default_limit = default_limit or ExchangeRestLimitConfig()
        self._ip_ban_after_429_strikes = ip_ban_after_429_strikes
        self._ip_ban_duration_ms = ip_ban_duration_ms
        self._history: dict[ExchangeId, deque[int]] = {}
        self._429_strikes: dict[ExchangeId, int] = {}
        self._banned_until_ms: dict[ExchangeId, int] = {}

    def reset(self) -> None:
        """Clear all recorded REST request timestamps and IP ban states."""
        self._history.clear()
        self._429_strikes.clear()
        self._banned_until_ms.clear()

    def _prune(self, ex_key: ExchangeId, now_ms: int, window_ms: int) -> deque[int]:
        bucket = self._history.setdefault(ex_key, deque())
        cutoff = now_ms - window_ms
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()
        return bucket

    def try_acquire_status(
        self,
        exchange: ExchangeId | str,
        now_ms: int,
    ) -> tuple[bool, int, str | None]:
        """Attempt to consume one REST order slot; return `(allowed, http_status, error)`."""
        ex_key = ExchangeId.parse(exchange)
        banned_until = self._banned_until_ms.get(ex_key, 0)
        if banned_until > now_ms:
            return (
                False,
                418,
                f"HTTP 418 IP auto-ban active on {ex_key} for {banned_until - now_ms}ms",
            )
        cfg = self._limits.get(ex_key, self._default_limit)
        if cfg.max_orders <= 0:
            return False, 429, f"REST order placement disabled on {ex_key} (max_orders=0)."
        bucket = self._prune(ex_key, now_ms, cfg.window_ms)
        if len(bucket) >= cfg.max_orders:
            strikes = self._429_strikes.get(ex_key, 0) + 1
            self._429_strikes[ex_key] = strikes
            if self._ip_ban_after_429_strikes > 0 and strikes >= self._ip_ban_after_429_strikes:
                self._banned_until_ms[ex_key] = now_ms + self._ip_ban_duration_ms
                return (
                    False,
                    418,
                    f"HTTP 418 IP auto-ban triggered on {ex_key} after {strikes} HTTP 429 violations",
                )
            return (
                False,
                429,
                f"HTTP 429 REST rate limit exceeded on {ex_key} "
                f"({len(bucket)}/{cfg.max_orders} orders in {cfg.window_ms}ms)",
            )
        self._429_strikes[ex_key] = 0
        bucket.append(now_ms)
        return True, 200, None

    def try_acquire(self, exchange: ExchangeId | str, now_ms: int) -> tuple[bool, str | None]:
        """Attempt to consume one REST order slot for `exchange` at `now_ms`."""
        allowed, _status, err = self.try_acquire_status(exchange, now_ms)
        return allowed, err


@dataclass(frozen=True, slots=True)
class SimulatedRestOrderAck:
    """Result of dry-run REST order validation and dispatch simulation."""

    accepted: bool
    exchange: ExchangeId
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
        order_type: OrderType | str = OrderType.LIMIT_IOC,
        transient_5xx_bps: int = 0,
        timeout_bps: int = 0,
        timeout_fill_prob_bps: int = 5_000,
        seed: int | None = None,
    ) -> None:
        self._rules = rules_registry
        self._rate_limiter = rate_limiter or RestRateLimiter()
        self._order_type = OrderType.parse(order_type)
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
        order_type: OrderType | str | None = None,
        transient_5xx_bps: int | None = None,
        timeout_bps: int | None = None,
        timeout_fill_prob_bps: int | None = None,
    ) -> None:
        """Dynamically update REST fault-injection parameters during SIGHUP reload."""
        if order_type is not None:
            self._order_type = OrderType.parse(order_type)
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
    def order_type(self) -> OrderType:
        """Configured REST order type (MARKET or LIMIT_IOC)."""
        return self._order_type

    @staticmethod
    def build_payload(
        *,
        exchange: ExchangeId | str,
        pair: str,
        side: Side | str,
        qty: Decimal,
        price: Decimal,
        order_type: OrderType | str,
        client_order_id: str,
    ) -> tuple[str, dict[str, str]]:
        """Build exchange-accurate dry-run REST endpoint and JSON parameters."""
        ex_key = ExchangeId.parse(exchange)
        ex_symbol = to_exchange_symbol(pair)
        parsed_side = Side.parse(side)
        side_up = parsed_side.value.upper()
        is_limit = OrderType.parse(order_type) is OrderType.LIMIT_IOC

        if ex_key is ExchangeId.BYBIT:
            payload: dict[str, str] = {
                "category": "spot",
                "symbol": ex_symbol,
                "side": "Buy" if parsed_side is Side.BUY else "Sell",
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

        if ex_key is ExchangeId.BINANCE:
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

        raise ValueError(f"Unsupported exchange for REST order payload: '{ex_key}'.")

    def dispatch_shadow_order(
        self,
        *,
        exchange: ExchangeId | str,
        pair: str,
        side: Side | str,
        qty: Decimal,
        price: Decimal,
        now_ms: int,
        order_type: OrderType | str | None = None,
    ) -> SimulatedRestOrderAck:
        """Validate rate limits and symbol filters, then emit a Shadow Mode REST ack."""
        ex_key = ExchangeId.parse(exchange)
        eff_type = OrderType.parse(order_type) if order_type is not None else self._order_type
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

        allowed, rate_status, rate_err = self._rate_limiter.try_acquire_status(ex_key, now_ms)
        if not allowed:
            err_code = "IP_BANNED" if rate_status == 418 else "RATE_LIMIT"
            logger.warning(
                "Shadow REST order rejected ({}) | exchange={} | endpoint={} | err={}",
                rate_status,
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
                http_status=rate_status,
                error_code=err_code,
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
