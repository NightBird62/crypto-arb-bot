"""Public read-only REST metadata & latency probe adapter for Binance and Bybit.

SECURITY INVARIANT (v0.1 Shadow Mode): Strictly unauthenticated public market
and network-status GET endpoints. Zero API keys, zero HMAC/Ed25519 signing,
zero private order or withdrawal endpoints.
"""

import asyncio
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import json
import sys
import time
from typing import Any
from urllib.parse import quote as url_quote

import aiohttp
from loguru import logger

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
    OSError,
    TimeoutError,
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

    def __init__(
        self,
        *,
        timeout_s: int = 10,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        self._timeout = aiohttp.ClientTimeout(total=timeout_s)
        self._external_session = session
        self._session: aiohttp.ClientSession | None = session

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self._timeout)
        return self._session

    async def close(self) -> None:
        """Close the owned aiohttp ClientSession if any."""
        if self._session is not None and self._session is not self._external_session:
            if not self._session.closed:
                await self._session.close()
                if sys.platform == "win32":
                    await asyncio.sleep(0.25)
            self._session = None

    async def _get_json_timed_with_send_ms(
        self,
        url: str,
    ) -> tuple[dict[str, Any], int, int]:
        session = await self._get_session()
        local_send_ms = time.time_ns() // 1_000_000
        start_ns = time.monotonic_ns()
        async with session.get(url) as resp:
            resp.raise_for_status()
            payload = await resp.json(loads=json.loads)
        rtt_ms = max(1, (time.monotonic_ns() - start_ns) // 1_000_000)
        if not isinstance(payload, dict):
            raise ValueError(f"Expected JSON object from {url}, got {type(payload).__name__}")
        return payload, rtt_ms, local_send_ms

    async def _get_json_timed(self, url: str) -> tuple[dict[str, Any], int]:
        payload, rtt_ms, _ = await self._get_json_timed_with_send_ms(url)
        return payload, rtt_ms

    @staticmethod
    def compute_clock_offset_ms(
        local_send_ms: int,
        rtt_ms: int,
        server_time_ms: int,
    ) -> int:
        """Compute exchange clock offset (ms): server_time_ms - (local_send_ms + rtt_ms // 2)."""
        return server_time_ms - (local_send_ms + (rtt_ms // 2))

    @staticmethod
    def parse_server_time_ms(exchange: ExchangeId | str, payload: dict[str, Any]) -> int | None:
        """Parse server timestamp (ms) from Binance `/api/v3/time` or Bybit `/v5/market/time`."""
        ex_key = ExchangeId.parse(exchange)
        if ex_key is ExchangeId.BINANCE:
            raw = payload.get("serverTime")
            if raw is not None and not isinstance(raw, bool):
                try:
                    return int(raw)
                except (TypeError, ValueError):
                    return None
            return None

        result = payload.get("result")
        if isinstance(result, dict):
            time_nano = result.get("timeNano")
            if time_nano is not None and not isinstance(time_nano, bool):
                try:
                    return int(str(time_nano)) // 1_000_000
                except (TypeError, ValueError):
                    pass
        top_time = payload.get("time")
        if top_time is not None and not isinstance(top_time, bool):
            try:
                return int(top_time)
            except (TypeError, ValueError):
                pass
        if isinstance(result, dict):
            time_sec = result.get("timeSecond")
            if time_sec is not None and not isinstance(time_sec, bool):
                try:
                    return int(str(time_sec)) * 1000
                except (TypeError, ValueError):
                    pass
        return None

    @staticmethod
    def parse_binance_exchange_info(
        payload: dict[str, Any],
        pairs: Sequence[str],
        *,
        updated_at_ms: int,
    ) -> list[SymbolTradingRules]:
        """Parse Binance `/api/v3/exchangeInfo` JSON into `SymbolTradingRules`."""
        pair_by_ex_sym = {to_exchange_symbol(p): p.upper() for p in pairs}
        rules_list: list[SymbolTradingRules] = []

        for item in payload.get("symbols", []):
            if not isinstance(item, dict):
                continue
            ex_sym = str(item.get("symbol", "")).upper()
            pair = pair_by_ex_sym.get(ex_sym)
            if pair is None:
                continue

            status = str(item.get("status", "TRADING"))
            quote_prec = int(item.get("quoteAssetPrecision", 8))
            tick_size = DEFAULT_TICK_SIZE
            step_size = DEFAULT_STEP_SIZE
            min_qty = ZERO
            max_qty: Decimal | None = None
            min_notional = ZERO
            max_notional: Decimal | None = None

            for flt in item.get("filters", []):
                if not isinstance(flt, dict):
                    continue
                ftype = flt.get("filterType")
                if ftype == "PRICE_FILTER":
                    tick_raw = Decimal(str(flt.get("tickSize", DEFAULT_TICK_SIZE)))
                    if tick_raw > ZERO:
                        tick_size = tick_raw.normalize()
                elif ftype == "LOT_SIZE":
                    step_raw = Decimal(str(flt.get("stepSize", DEFAULT_STEP_SIZE)))
                    if step_raw > ZERO:
                        step_size = step_raw.normalize()
                    min_qty = Decimal(str(flt.get("minQty", "0"))).normalize()
                    max_q_raw = flt.get("maxQty")
                    if max_q_raw is not None:
                        parsed_max_q = Decimal(str(max_q_raw))
                        if parsed_max_q > ZERO:
                            max_qty = parsed_max_q.normalize()
                elif ftype in {"NOTIONAL", "MIN_NOTIONAL"}:
                    min_n_raw = flt.get("minNotional")
                    if min_n_raw is not None:
                        min_notional = max(min_notional, Decimal(str(min_n_raw)).normalize())
                    max_n_raw = flt.get("maxNotional")
                    if max_n_raw is not None and bool(flt.get("applyMaxToMarket", False)):
                        parsed_max_n = Decimal(str(max_n_raw))
                        if parsed_max_n > ZERO:
                            max_notional = parsed_max_n.normalize()

            rules_list.append(
                SymbolTradingRules(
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
            )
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
        rules_list: list[SymbolTradingRules] = []

        for item in items:
            if not isinstance(item, dict):
                continue
            ex_sym = str(item.get("symbol", "")).upper()
            pair = pair_by_ex_sym.get(ex_sym)
            if pair is None:
                continue

            status = str(item.get("status", "Trading"))
            lot_flt = item.get("lotSizeFilter") or {}
            px_flt = item.get("priceFilter") or {}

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

        for item in payload.get("data", []):
            if not isinstance(item, dict):
                continue
            coin = str(item.get("coin", "")).upper()
            if coin not in wanted:
                continue

            networks: list[CoinNetworkInfo] = []
            for net in item.get("networkList", []):
                if not isinstance(net, dict):
                    continue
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
        for item in cfg_list:
            if not isinstance(item, dict):
                continue
            dep_ok = str(item.get("depositSwitch", "0")) == "1"
            networks.append(
                CoinNetworkInfo(
                    network=str(item.get("chain", "")),
                    deposit_enabled=dep_ok,
                    withdraw_enabled=dep_ok,
                    withdraw_fee=ZERO,
                    min_withdraw=ZERO,
                    min_confirm=int(item.get("blockConfirmNumber", 1) or 1),
                )
            )

        any_dep_open = any(n.deposit_enabled for n in networks)
        return CoinTransferRules(
            exchange=ExchangeId.BYBIT,
            asset=asset.strip().upper(),
            deposit_enabled=any_dep_open,
            withdraw_enabled=any_dep_open,
            networks=tuple(networks),
            withdraw_status_known=False,
            updated_at_ms=updated_at_ms,
        )

    async def probe_rest_time(self, exchange: ExchangeId | str) -> RestTimeProbeResult | None:
        """Probe public REST `/time` endpoint to measure RTT and midpoint clock offset."""
        ex_key = ExchangeId.parse(exchange)
        url = self.BINANCE_TIME_URL if ex_key is ExchangeId.BINANCE else self.BYBIT_TIME_URL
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
        now_ms = time.time_ns() // 1_000_000
        rules: list[SymbolTradingRules] = []
        rtts: dict[ExchangeId, int] = {}
        ex_set = {ExchangeId.parse(ex) for ex in exchanges}

        if ExchangeId.BINANCE in ex_set and pairs:
            symbols_json = json.dumps([to_exchange_symbol(p) for p in pairs], separators=(",", ":"))
            url = f"{self.BINANCE_EXCHANGE_INFO_URL}?symbols={url_quote(symbols_json)}"
            try:
                payload, rtt_ms = await self._get_json_timed(url)
                rtts[ExchangeId.BINANCE] = rtt_ms
                rules.extend(
                    self.parse_binance_exchange_info(payload, pairs, updated_at_ms=now_ms)
                )
            except _HTTP_ERRORS as exc:
                logger.warning("Failed to fetch Binance exchangeInfo REST rules: {}", exc)

        if ExchangeId.BYBIT in ex_set and pairs:
            async def _fetch_bybit_pair(pair: str) -> tuple[list[SymbolTradingRules], int | None]:
                sym = to_exchange_symbol(pair)
                url = f"{self.BYBIT_INSTRUMENTS_URL}?category=spot&symbol={sym}"
                try:
                    payload, rtt_ms = await self._get_json_timed(url)
                    return (
                        self.parse_bybit_instruments_info(payload, [pair], updated_at_ms=now_ms),
                        rtt_ms,
                    )
                except _HTTP_ERRORS as exc:
                    logger.warning("Failed to fetch Bybit instruments-info for {}: {}", pair, exc)
                    return [], None

            bybit_results = await asyncio.gather(*(_fetch_bybit_pair(p) for p in pairs))
            bybit_rtts: list[int] = []
            for pair_rules, rtt_ms in bybit_results:
                rules.extend(pair_rules)
                if rtt_ms is not None:
                    bybit_rtts.append(rtt_ms)
            if bybit_rtts:
                rtts[ExchangeId.BYBIT] = sum(bybit_rtts) // len(bybit_rtts)

        return rules, rtts

    async def fetch_wallet_statuses(
        self,
        exchanges: Sequence[ExchangeId | str],
        pairs: Sequence[str],
    ) -> list[CoinTransferRules]:
        """Fetch live public deposit/withdrawal statuses for all assets in `pairs` + USDT."""
        now_ms = time.time_ns() // 1_000_000
        assets = _extract_assets_from_pairs(pairs)
        ex_set = {ExchangeId.parse(ex) for ex in exchanges}
        statuses: list[CoinTransferRules] = []

        if ExchangeId.BINANCE in ex_set:
            try:
                payload, _ = await self._get_json_timed(self.BINANCE_WALLET_STATUS_URL)
                statuses.extend(
                    self.parse_binance_wallet_list(payload, assets, updated_at_ms=now_ms)
                )
            except _HTTP_ERRORS as exc:
                logger.warning("Failed to fetch Binance public wallet status: {}", exc)

        if ExchangeId.BYBIT in ex_set:
            async def _fetch_bybit_coin(coin: str) -> CoinTransferRules | None:
                url = f"{self.BYBIT_DEPOSIT_ALLOWED_URL}?coin={coin}"
                try:
                    payload, _ = await self._get_json_timed(url)
                    return self.parse_bybit_deposit_allowed(
                        payload,
                        coin,
                        updated_at_ms=now_ms,
                    )
                except _HTTP_ERRORS as exc:
                    logger.debug("Failed to fetch Bybit deposit status for {}: {}", coin, exc)
                    return None

            bybit_coins = await asyncio.gather(*(_fetch_bybit_coin(c) for c in assets))
            statuses.extend(item for item in bybit_coins if item is not None)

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
            url = f"{self.BINANCE_BOOK_TICKER_URL}?symbol={ex_sym}"
            try:
                payload, _ = await self._get_json_timed(url)
                now_ms = time.time_ns() // 1_000_000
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
            url = f"{self.BYBIT_ORDERBOOK_URL}?category=spot&symbol={ex_sym}&limit=1"
            try:
                payload, _ = await self._get_json_timed(url)
                now_ms = time.time_ns() // 1_000_000
                result = payload.get("result", {})
                bids = result.get("b", []) if isinstance(result, dict) else []
                asks = result.get("a", []) if isinstance(result, dict) else []
                if bids and asks:
                    ts_raw = result.get("ts") or payload.get("time")
                    ts_ms = int(ts_raw) if ts_raw is not None else now_ms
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
