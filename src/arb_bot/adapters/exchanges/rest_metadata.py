"""Public read-only REST metadata & latency probe adapter for Binance and Bybit.

SECURITY INVARIANT (v0.1 Shadow Mode): Strictly unauthenticated public market
and network-status GET endpoints. Zero API keys, zero HMAC/Ed25519 signing,
zero private order or withdrawal endpoints.
"""

import asyncio
import json
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

import aiohttp
from loguru import logger

from arb_bot.adapters.exchanges._http_common import (
    ExchangeHttpBackoffGate,
    ExchangeQuarantinedError,
    close_owned_session,
    compute_ntp_clock_offset_ms,
    loads_decimal,
    parse_exchange_server_time_ms,
)
from arb_bot.clock import monotonic_ms
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.errors import DomainError
from arb_bot.core.exchange_rules import (
    DEFAULT_STEP_SIZE,
    DEFAULT_TICK_SIZE,
    CoinNetworkInfo,
    CoinTransferRules,
    SymbolTradingRules,
)
from arb_bot.core.models import Quote
from arb_bot.core.types import ZERO, ExchangeId, split_pair, to_exchange_symbol

_HTTP_ERRORS = (
    aiohttp.ClientError,
    ExchangeQuarantinedError,
    OSError,
    TimeoutError,
    UnicodeDecodeError,
    json.JSONDecodeError,
    ValueError,
    KeyError,
    TypeError,
    InvalidOperation,
    DomainError,
)


@dataclass(frozen=True, slots=True)
class RestTimeProbeResult:
    """Result of a public REST /time probe with NTP-style midpoint clock offset."""

    exchange: ExchangeId
    local_send_ms: int
    rtt_ms: int
    server_time_ms: int | None
    clock_offset_ms: int | None


def _extract_assets_from_pairs(pairs: Sequence[str]) -> list[str]:
    assets: set[str] = {"USDT"}
    for pair in pairs:
        try:
            base, quote = split_pair(pair)
            assets.add(base)
            assets.add(quote)
        except ValueError:
            continue
    return sorted(assets)


def _precision_decimals_to_step(decimals: int) -> Decimal:
    if decimals <= 0:
        return Decimal("1")
    return Decimal("1").scaleb(-decimals)


def _infer_exchange_from_url(url: str) -> ExchangeId | None:
    lowered = url.lower()
    if "binance" in lowered:
        return ExchangeId.BINANCE
    if "bybit" in lowered:
        return ExchangeId.BYBIT
    return None


class PublicExchangeRestClient:
    """Async aiohttp client fetching live symbol filters, wallet status, and REST RTT."""

    BINANCE_EXCHANGE_INFO_URL = "https://api.binance.com/api/v3/exchangeInfo"
    BINANCE_TIME_URL = "https://api.binance.com/api/v3/time"
    BINANCE_WALLET_STATUS_URL = (
        "https://www.binance.com/bapi/capital/v1/public/capital/getNetworkCoinAll"
    )
    BYBIT_INSTRUMENTS_URL = "https://api.bybit.com/v5/market/instruments-info"
    BYBIT_TIME_URL = "https://api.bybit.com/v5/market/time"
    BINANCE_BOOK_TICKER_URL = "https://api.binance.com/api/v3/ticker/bookTicker"
    BYBIT_ORDERBOOK_URL = "https://api.bybit.com/v5/market/orderbook"
    BYBIT_DEPOSIT_ALLOWED_URL = "https://api.bybit.com/v5/asset/deposit/query-allowed-list"
    _DEFAULT_HEADERS: Mapping[str, str] = {
        "Accept": "application/json",
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
    }

    def __init__(
        self,
        *,
        timeout_s: int = 10,
        max_concurrent_requests: int = 5,
        max_5xx_retries: int = 1,
        base_5xx_backoff_ms: int = 250,
        session: aiohttp.ClientSession | None = None,
        backoff_gate: ExchangeHttpBackoffGate | None = None,
        now_ms_fn: Callable[[], int] = clock_now_ms,
    ) -> None:
        if max_concurrent_requests < 1:
            raise ValueError("max_concurrent_requests must be at least 1.")
        if max_5xx_retries < 0:
            raise ValueError("max_5xx_retries must be non-negative.")
        self._timeout = aiohttp.ClientTimeout(total=timeout_s)
        self._request_semaphore = asyncio.Semaphore(max_concurrent_requests)
        self._max_5xx_retries = max_5xx_retries
        self._external_session = session
        self._session: aiohttp.ClientSession | None = session
        self._now_ms_fn = now_ms_fn
        self._backoff_gate = backoff_gate or ExchangeHttpBackoffGate(
            base_5xx_ms=base_5xx_backoff_ms,
            now_ms_fn=now_ms_fn,
        )

    @property
    def backoff_gate(self) -> ExchangeHttpBackoffGate:
        """Return the per-exchange HTTP 429/418 quarantine and 5xx backoff gate."""
        return self._backoff_gate

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=self._timeout,
                headers=dict(self._DEFAULT_HEADERS),
            )
        return self._session

    async def close(self) -> None:
        """Close the owned aiohttp ClientSession if any."""
        await close_owned_session(self._session, self._external_session)
        if self._session is not self._external_session:
            self._session = None

    async def _get_json_timed_with_send_ms(
        self,
        url: str,
        *,
        params: Mapping[str, str | int] | None = None,
        exchange: ExchangeId | None = None,
    ) -> tuple[dict[str, Any], int, int]:
        ex_id = exchange if exchange is not None else _infer_exchange_from_url(url)
        session = await self._get_session()

        for attempt in range(self._max_5xx_retries + 1):
            if ex_id is not None:
                self._backoff_gate.assert_not_quarantined(ex_id)

            local_send_ms = self._now_ms_fn()
            start_mono_ms = monotonic_ms()
            try:
                async with session.get(url, params=params) as resp:
                    status = int(resp.status)
                    if status >= 400:
                        resp.raise_for_status()
                        raise ValueError(f"HTTP {status} error from {url}")
                    raw_body = await resp.read()
            except aiohttp.ClientResponseError as exc:
                delay_ms = (
                    self._backoff_gate.record_http_error(
                        ex_id,
                        exc.status,
                        exc.headers,
                    )
                    if ex_id is not None
                    else 0
                )
                if 500 <= exc.status < 600 and attempt < self._max_5xx_retries:
                    await asyncio.sleep(max(0.01, delay_ms / 1000.0))
                    continue
                raise

            rtt_ms = max(1, monotonic_ms() - start_mono_ms)
            payload = loads_decimal(raw_body)
            if not isinstance(payload, dict):
                raise ValueError(
                    f"Expected JSON object from {url}, got {type(payload).__name__}"
                )
            if ex_id is not None:
                self._backoff_gate.record_success(ex_id)
            return payload, rtt_ms, local_send_ms

        raise RuntimeError(f"Exhausted HTTP retries for {url}")

    async def _get_json_timed(
        self,
        url: str,
        *,
        params: Mapping[str, str | int] | None = None,
    ) -> tuple[dict[str, Any], int]:
        payload, rtt_ms, _ = await self._get_json_timed_with_send_ms(url, params=params)
        return payload, rtt_ms

    @staticmethod
    def compute_clock_offset_ms(
        local_send_ms: int,
        rtt_ms: int,
        server_time_ms: int,
    ) -> int:
        """Compute exchange clock offset (ms): server_time_ms - (local_send_ms + rtt_ms // 2)."""
        return compute_ntp_clock_offset_ms(local_send_ms, rtt_ms, server_time_ms)

    @staticmethod
    def parse_server_time_ms(exchange: ExchangeId | str, payload: Mapping[str, Any]) -> int | None:
        """Parse server timestamp (ms) from Binance `/api/v3/time` or Bybit `/v5/market/time`."""
        return parse_exchange_server_time_ms(exchange, payload)

    @staticmethod
    def _extract_binance_filters(
        raw_filters: object,
    ) -> tuple[Decimal, Decimal, Decimal, Decimal | None, Decimal, Decimal | None]:
        tick_size = DEFAULT_TICK_SIZE
        step_size = DEFAULT_STEP_SIZE
        min_qty = ZERO
        max_qty: Decimal | None = None
        min_notional = ZERO
        max_notional: Decimal | None = None

        if not isinstance(raw_filters, list):
            return tick_size, step_size, min_qty, max_qty, min_notional, max_notional

        for flt in raw_filters:
            if not isinstance(flt, dict):
                continue
            match flt.get("filterType"):
                case "PRICE_FILTER":
                    tick_raw = Decimal(str(flt.get("tickSize", DEFAULT_TICK_SIZE)))
                    if tick_raw > ZERO:
                        tick_size = tick_raw.normalize()
                case "LOT_SIZE":
                    step_raw = Decimal(str(flt.get("stepSize", DEFAULT_STEP_SIZE)))
                    if step_raw > ZERO:
                        step_size = step_raw.normalize()
                    min_qty = Decimal(str(flt.get("minQty", "0"))).normalize()
                    max_q_raw = flt.get("maxQty")
                    if max_q_raw is not None:
                        parsed_max_q = Decimal(str(max_q_raw))
                        if parsed_max_q > ZERO:
                            max_qty = parsed_max_q.normalize()
                case "NOTIONAL" | "MIN_NOTIONAL":
                    min_n_raw = flt.get("minNotional")
                    if min_n_raw is not None:
                        min_notional = max(min_notional, Decimal(str(min_n_raw)).normalize())
                    max_n_raw = flt.get("maxNotional")
                    if max_n_raw is not None and bool(flt.get("applyMaxToMarket", False)):
                        parsed_max_n = Decimal(str(max_n_raw))
                        if parsed_max_n > ZERO:
                            max_notional = parsed_max_n.normalize()
        return tick_size, step_size, min_qty, max_qty, min_notional, max_notional

    @classmethod
    def _parse_binance_symbol_rules(
        cls,
        item: dict[str, Any],
        pair: str,
        updated_at_ms: int,
    ) -> SymbolTradingRules:
        status = str(item.get("status", "TRADING"))
        quote_prec = int(item.get("quoteAssetPrecision", 8))
        tick_size, step_size, min_qty, max_qty, min_notional, max_notional = (
            cls._extract_binance_filters(item.get("filters"))
        )
        return SymbolTradingRules(
            exchange=ExchangeId.BINANCE,
            symbol=pair,
            status=status,
            tick_size=tick_size,
            step_size=step_size,
            quote_precision=_precision_decimals_to_step(quote_prec),
            min_qty=min_qty,
            max_qty=max_qty,
            min_notional=min_notional,
            max_notional=max_notional,
            updated_at_ms=updated_at_ms,
        )

    @classmethod
    def parse_binance_exchange_info(
        cls,
        payload: dict[str, Any],
        pairs: Sequence[str],
        *,
        updated_at_ms: int,
    ) -> list[SymbolTradingRules]:
        """Parse Binance `/api/v3/exchangeInfo` JSON into `SymbolTradingRules`."""
        pair_by_ex_sym = {to_exchange_symbol(p): p.upper() for p in pairs}
        rules_list: list[SymbolTradingRules] = []

        raw_symbols = payload.get("symbols", [])
        if not isinstance(raw_symbols, list):
            return rules_list

        for item in raw_symbols:
            if not isinstance(item, dict):
                continue
            ex_sym = str(item.get("symbol", "")).upper()
            pair = pair_by_ex_sym.get(ex_sym)
            if pair is None:
                continue
            try:
                rules_list.append(cls._parse_binance_symbol_rules(item, pair, updated_at_ms))
            except (ValueError, KeyError, TypeError, InvalidOperation, DomainError) as exc:
                logger.warning("Skipping malformed Binance exchangeInfo symbol {}: {}", pair, exc)
        return rules_list

    @staticmethod
    def parse_bybit_instruments_info(
        payload: dict[str, Any],
        pairs: Sequence[str],
        *,
        updated_at_ms: int,
    ) -> list[SymbolTradingRules]:
        """Parse Bybit `/v5/market/instruments-info` JSON into `SymbolTradingRules`."""
        pair_by_ex_sym = {to_exchange_symbol(p): p.upper() for p in pairs}
        result = payload.get("result", {})
        items = result.get("list", []) if isinstance(result, dict) else []
        if not isinstance(items, list):
            return []
        rules_list: list[SymbolTradingRules] = []

        for item in items:
            if not isinstance(item, dict):
                continue
            ex_sym = str(item.get("symbol", "")).upper()
            pair = pair_by_ex_sym.get(ex_sym)
            if pair is None:
                continue
            try:
                status = str(item.get("status", "Trading"))
                lot_flt = item.get("lotSizeFilter") or {}
                px_flt = item.get("priceFilter") or {}
                if not isinstance(lot_flt, dict) or not isinstance(px_flt, dict):
                    raise TypeError("Invalid filter object in Bybit instrument")

                tick_size = Decimal(str(px_flt.get("tickSize", DEFAULT_TICK_SIZE))).normalize()
                step_size = Decimal(str(lot_flt.get("basePrecision", DEFAULT_STEP_SIZE))).normalize()
                quote_prec = Decimal(
                    str(lot_flt.get("quotePrecision", DEFAULT_STEP_SIZE))
                ).normalize()
                min_qty = Decimal(str(lot_flt.get("minOrderQty", "0"))).normalize()
                max_q_raw = lot_flt.get("maxMarketOrderQty") or lot_flt.get("maxOrderQty")
                max_qty = Decimal(str(max_q_raw)).normalize() if max_q_raw else None
                min_notional = Decimal(str(lot_flt.get("minOrderAmt", "0"))).normalize()
                max_n_raw = lot_flt.get("maxOrderAmt")
                max_notional = Decimal(str(max_n_raw)).normalize() if max_n_raw else None

                rules_list.append(
                    SymbolTradingRules(
                        exchange=ExchangeId.BYBIT,
                        symbol=pair,
                        status=status,
                        tick_size=tick_size,
                        step_size=step_size,
                        quote_precision=quote_prec,
                        min_qty=min_qty,
                        max_qty=max_qty,
                        min_notional=min_notional,
                        max_notional=max_notional,
                        updated_at_ms=updated_at_ms,
                    )
                )
            except (ValueError, KeyError, TypeError, InvalidOperation, DomainError) as exc:
                logger.warning("Skipping malformed Bybit instrument {}: {}", pair, exc)
        return rules_list

    @staticmethod
    def parse_binance_wallet_list(
        payload: dict[str, Any],
        assets: Iterable[str],
        *,
        updated_at_ms: int,
    ) -> list[CoinTransferRules]:
        """Parse Binance public `getNetworkCoinAll` JSON into `CoinTransferRules`."""
        wanted = {a.strip().upper() for a in assets}
        results: list[CoinTransferRules] = []

        code = payload.get("code")
        if code is not None and str(code) != "000000":
            logger.warning(
                "Unexpected Binance public wallet status response code={} message={}",
                code,
                payload.get("message"),
            )
            return results

        raw_data = payload.get("data", [])
        if not isinstance(raw_data, list):
            logger.warning(
                "Malformed Binance public wallet status payload: expected list in 'data', got {}",
                type(raw_data).__name__,
            )
            return results

        for item in raw_data:
            if not isinstance(item, dict):
                continue
            coin = str(item.get("coin", "")).upper()
            if coin not in wanted:
                continue

            networks: list[CoinNetworkInfo] = []
            raw_nets = item.get("networkList", [])
            if isinstance(raw_nets, list):
                for net in raw_nets:
                    if not isinstance(net, dict):
                        continue
                    try:
                        networks.append(
                            CoinNetworkInfo(
                                network=str(net.get("network", "")),
                                deposit_enabled=bool(net.get("depositEnable", False)),
                                withdraw_enabled=bool(net.get("withdrawEnable", False)),
                                withdraw_fee=Decimal(str(net.get("withdrawFee", "0"))),
                                min_withdraw=Decimal(str(net.get("withdrawMin", "0"))),
                                min_confirm=int(net.get("minConfirm", 1) or 1),
                            )
                        )
                    except (ValueError, KeyError, TypeError, InvalidOperation) as exc:
                        logger.debug("Skipping malformed Binance network entry for {}: {}", coin, exc)

            dep_all = bool(item.get("depositAllEnable", False))
            wd_all = bool(item.get("withdrawAllEnable", False))
            dep_enabled = dep_all and (any(n.deposit_enabled for n in networks) if networks else True)
            wd_enabled = wd_all and (any(n.withdraw_enabled for n in networks) if networks else True)

            results.append(
                CoinTransferRules(
                    exchange=ExchangeId.BINANCE,
                    asset=coin,
                    deposit_enabled=dep_enabled,
                    withdraw_enabled=wd_enabled,
                    networks=tuple(networks),
                    withdraw_status_known=True,
                    updated_at_ms=updated_at_ms,
                )
            )
        return results

    @staticmethod
    def parse_bybit_deposit_allowed(
        payload: dict[str, Any],
        asset: str,
        *,
        updated_at_ms: int,
    ) -> CoinTransferRules | None:
        """Parse Bybit public `/v5/asset/deposit/query-allowed-list` into `CoinTransferRules`."""
        result = payload.get("result")
        if not isinstance(result, dict):
            return None
        cfg_list = result.get("configList")
        if not isinstance(cfg_list, list):
            return None
        if not cfg_list:
            ret_code = payload.get("retCode")
            if ret_code is not None and int(ret_code) != 0:
                return None
            return CoinTransferRules(
                exchange=ExchangeId.BYBIT,
                asset=asset.strip().upper(),
                deposit_enabled=False,
                withdraw_enabled=False,
                networks=(),
                withdraw_status_known=False,
                updated_at_ms=updated_at_ms,
            )

        networks: list[CoinNetworkInfo] = []
        any_wd_field = False
        for item in cfg_list:
            if not isinstance(item, dict):
                continue
            try:
                dep_ok = str(item.get("depositSwitch", "0")) == "1"
                raw_wd = item.get("withdrawSwitch")
                if raw_wd is not None:
                    any_wd_field = True
                    wd_ok = str(raw_wd) == "1"
                else:
                    wd_ok = dep_ok
                networks.append(
                    CoinNetworkInfo(
                        network=str(item.get("chain", "")),
                        deposit_enabled=dep_ok,
                        withdraw_enabled=wd_ok,
                        withdraw_fee=ZERO,
                        min_withdraw=ZERO,
                        min_confirm=int(item.get("blockConfirmNumber", 1) or 1),
                    )
                )
            except (ValueError, KeyError, TypeError, InvalidOperation) as exc:
                logger.debug("Skipping malformed Bybit network entry for {}: {}", asset, exc)

        any_dep_open = any(n.deposit_enabled for n in networks)
        any_wd_open = any(n.withdraw_enabled for n in networks)
        return CoinTransferRules(
            exchange=ExchangeId.BYBIT,
            asset=asset.strip().upper(),
            deposit_enabled=any_dep_open,
            withdraw_enabled=any_wd_open,
            networks=tuple(networks),
            withdraw_status_known=any_wd_field,
            updated_at_ms=updated_at_ms,
        )

    async def probe_rest_time(self, exchange: ExchangeId | str) -> RestTimeProbeResult | None:
        """Probe public REST `/time` endpoint to measure RTT and midpoint clock offset."""
        ex_key = ExchangeId.parse(exchange)
        if ex_key is ExchangeId.BINANCE:
            url = self.BINANCE_TIME_URL
        elif ex_key is ExchangeId.BYBIT:
            url = self.BYBIT_TIME_URL
        else:
            logger.debug("Public REST /time probe unsupported for exchange {}", ex_key)
            return None
        try:
            payload, rtt_ms, local_send_ms = await self._get_json_timed_with_send_ms(url)
            server_time_ms = self.parse_server_time_ms(ex_key, payload)
            clock_offset_ms = (
                self.compute_clock_offset_ms(local_send_ms, rtt_ms, server_time_ms)
                if server_time_ms is not None
                else None
            )
            return RestTimeProbeResult(
                exchange=ex_key,
                local_send_ms=local_send_ms,
                rtt_ms=rtt_ms,
                server_time_ms=server_time_ms,
                clock_offset_ms=clock_offset_ms,
            )
        except _HTTP_ERRORS as exc:
            logger.debug("Public REST /time probe failed for {}: {}", ex_key, exc)
            return None

    async def probe_rest_rtt(self, exchange: ExchangeId | str) -> int | None:
        """Measure actual public HTTP REST round-trip latency in milliseconds."""
        probe = await self.probe_rest_time(exchange)
        return probe.rtt_ms if probe is not None else None

    async def fetch_symbol_rules(
        self,
        exchanges: Sequence[ExchangeId | str],
        pairs: Sequence[str],
    ) -> tuple[list[SymbolTradingRules], dict[ExchangeId, int]]:
        """Fetch live symbol rules and measured REST RTTs for configured exchanges."""
        now_ms = self._now_ms_fn()
        rules: list[SymbolTradingRules] = []
        rtts: dict[ExchangeId, int] = {}
        ex_set = {ExchangeId.parse(ex) for ex in exchanges}

        if ExchangeId.BINANCE in ex_set and pairs:
            symbols_json = json.dumps([to_exchange_symbol(p) for p in pairs], separators=(",", ":"))
            try:
                payload, rtt_ms = await self._get_json_timed(
                    self.BINANCE_EXCHANGE_INFO_URL,
                    params={"symbols": symbols_json},
                )
                rtts[ExchangeId.BINANCE] = rtt_ms
                rules.extend(
                    self.parse_binance_exchange_info(payload, pairs, updated_at_ms=now_ms)
                )
            except _HTTP_ERRORS as exc:
                logger.warning("Failed to fetch Binance exchangeInfo REST rules: {}", exc)

        if ExchangeId.BYBIT in ex_set and pairs:
            async def _fetch_bybit_pair(pair: str) -> tuple[list[SymbolTradingRules], int | None]:
                sym = to_exchange_symbol(pair)
                try:
                    async with self._request_semaphore:
                        payload, rtt_ms = await self._get_json_timed(
                            self.BYBIT_INSTRUMENTS_URL,
                            params={"category": "spot", "symbol": sym},
                        )
                    return (
                        self.parse_bybit_instruments_info(payload, [pair], updated_at_ms=now_ms),
                        rtt_ms,
                    )
                except _HTTP_ERRORS as exc:
                    logger.warning("Failed to fetch Bybit instruments-info for {}: {}", pair, exc)
                    return [], None

            bybit_results = await asyncio.gather(*(_fetch_bybit_pair(p) for p in pairs))
            bybit_rtts: list[int] = []
            for pair_rules, pair_rtt_ms in bybit_results:
                rules.extend(pair_rules)
                if pair_rtt_ms is not None:
                    bybit_rtts.append(pair_rtt_ms)
            if bybit_rtts:
                rtts[ExchangeId.BYBIT] = sum(bybit_rtts) // len(bybit_rtts)

        return rules, rtts

    async def fetch_wallet_statuses(
        self,
        exchanges: Sequence[ExchangeId | str],
        pairs: Sequence[str],
    ) -> list[CoinTransferRules]:
        """Fetch live public deposit/withdrawal statuses for all assets in `pairs` + USDT."""
        now_ms = self._now_ms_fn()
        assets = _extract_assets_from_pairs(pairs)
        ex_set = {ExchangeId.parse(ex) for ex in exchanges}
        statuses: list[CoinTransferRules] = []

        if ExchangeId.BINANCE in ex_set:
            try:
                payload, _ = await self._get_json_timed(self.BINANCE_WALLET_STATUS_URL)
                binance_wallets = self.parse_binance_wallet_list(
                    payload, assets, updated_at_ms=now_ms
                )
                if not binance_wallets and assets:
                    logger.warning(
                        "Binance public wallet status returned 0 matching assets (expected {})",
                        len(assets),
                    )
                statuses.extend(binance_wallets)
            except _HTTP_ERRORS as exc:
                logger.warning("Failed to fetch Binance public wallet status: {}", exc)

        if ExchangeId.BYBIT in ex_set:
            async def _fetch_bybit_coin(coin: str) -> CoinTransferRules | None:
                try:
                    merged_cfg: list[dict[str, Any]] = []
                    cursor: str | None = None
                    last_payload: dict[str, Any] | None = None
                    for _page in range(5):
                        req_params: dict[str, str | int] = {"coin": coin, "limit": 35}
                        if cursor:
                            req_params["cursor"] = cursor
                        async with self._request_semaphore:
                            payload, _ = await self._get_json_timed(
                                self.BYBIT_DEPOSIT_ALLOWED_URL,
                                params=req_params,
                            )
                        last_payload = payload
                        res_obj = payload.get("result")
                        if not isinstance(res_obj, dict):
                            break
                        page_list = res_obj.get("configList")
                        if isinstance(page_list, list):
                            merged_cfg.extend(
                                item for item in page_list if isinstance(item, dict)
                            )
                        next_cursor = res_obj.get("nextPageCursor")
                        if not isinstance(next_cursor, str) or not next_cursor or not page_list:
                            break
                        cursor = next_cursor
                    if last_payload is None:
                        return None
                    combined_payload: dict[str, Any] = {
                        "retCode": last_payload.get("retCode"),
                        "result": {"configList": merged_cfg},
                    }
                    return self.parse_bybit_deposit_allowed(
                        combined_payload,
                        coin,
                        updated_at_ms=now_ms,
                    )
                except _HTTP_ERRORS as exc:
                    logger.warning("Failed to fetch Bybit deposit status for {}: {}", coin, exc)
                    return None

            bybit_coins = await asyncio.gather(*(_fetch_bybit_coin(c) for c in assets))
            bybit_wallets = [item for item in bybit_coins if item is not None]
            if not bybit_wallets and assets:
                logger.warning(
                    "Bybit public wallet status returned 0 matching assets (expected {})",
                    len(assets),
                )
            statuses.extend(bybit_wallets)

        return statuses

    async def fetch_live_bbo_quotes(
        self,
        exchanges: Sequence[ExchangeId | str],
        pair: str,
    ) -> dict[ExchangeId, Quote]:
        """Fetch live public REST top-of-book Quotes for `pair` across `exchanges`."""
        ex_sym = to_exchange_symbol(pair)
        norm_pair = pair.upper()
        ex_set = {ExchangeId.parse(ex) for ex in exchanges}
        quotes: dict[ExchangeId, Quote] = {}

        async def _fetch_binance() -> None:
            try:
                payload, _ = await self._get_json_timed(
                    self.BINANCE_BOOK_TICKER_URL,
                    params={"symbol": ex_sym},
                )
                now_ms = self._now_ms_fn()
                quotes[ExchangeId.BINANCE] = Quote(
                    exchange=ExchangeId.BINANCE,
                    symbol=norm_pair,
                    bid_price=Decimal(str(payload["bidPrice"])),
                    bid_volume=Decimal(str(payload["bidQty"])),
                    ask_price=Decimal(str(payload["askPrice"])),
                    ask_volume=Decimal(str(payload["askQty"])),
                    timestamp_ms=now_ms,
                )
            except _HTTP_ERRORS as exc:
                logger.debug("Failed to fetch Binance bookTicker for {}: {}", norm_pair, exc)

        async def _fetch_bybit() -> None:
            try:
                payload, _ = await self._get_json_timed(
                    self.BYBIT_ORDERBOOK_URL,
                    params={"category": "spot", "symbol": ex_sym, "limit": 1},
                )
                now_ms = self._now_ms_fn()
                result = payload.get("result", {})
                bids = result.get("b", []) if isinstance(result, dict) else []
                asks = result.get("a", []) if isinstance(result, dict) else []
                if bids and asks:
                    ts_raw = result.get("ts") or payload.get("time")
                    ts_ms = (
                        int(ts_raw)
                        if ts_raw is not None and not isinstance(ts_raw, bool)
                        else now_ms
                    )
                    quotes[ExchangeId.BYBIT] = Quote(
                        exchange=ExchangeId.BYBIT,
                        symbol=norm_pair,
                        bid_price=Decimal(str(bids[0][0])),
                        bid_volume=Decimal(str(bids[0][1])),
                        ask_price=Decimal(str(asks[0][0])),
                        ask_volume=Decimal(str(asks[0][1])),
                        timestamp_ms=ts_ms,
                    )
            except _HTTP_ERRORS as exc:
                logger.debug("Failed to fetch Bybit orderbook for {}: {}", norm_pair, exc)

        tasks = []
        if ExchangeId.BINANCE in ex_set:
            tasks.append(_fetch_binance())
        if ExchangeId.BYBIT in ex_set:
            tasks.append(_fetch_bybit())
        if tasks:
            await asyncio.gather(*tasks)
        return quotes
