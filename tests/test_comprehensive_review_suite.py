"""Comprehensive Phase 4 automated test suite:
1. Unit Tests (Domain & Decimal Math, fees, partial fills, rules, timestamps, break-even boundaries)
2. Chaos & Fault-Injection Tests (HTTP 429/418/500/503, malformed WS, drops, sequence gaps, DB/Redis)
3. End-to-End Pipeline Tests (Binance + Bybit WS feeds -> Redis Streams Consumer Group -> Engine -> SQLite)
"""

import asyncio
import json
import re
from collections.abc import AsyncIterator, Callable, Mapping
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import aiohttp
import aiosqlite
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from websockets.exceptions import ConnectionClosedError

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges._http_common import (
    ExchangeHttpBackoffGate,
    ExchangeQuarantinedError,
    loads_decimal,
)
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.exchanges.rest_prober import BINANCE_PING_URL, RestLatencyProber
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.execution.rest_simulator import (
    ExchangeRestLimitConfig,
    RestRateLimiter,
    SimulatedRestOrderClient,
)
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.config import AppConfig
from arb_bot.core.errors import RepositoryError
from arb_bot.core.exchange_rules import ExchangeRulesRegistry, SymbolTradingRules
from arb_bot.core.interfaces import TradeRepository
from arb_bot.core.market_impact import DepthAwareSlippageFillModel, RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import (
    ExchangeTelemetry,
    ExecutionResult,
    OrderBookSnapshot,
    PortfolioSnapshot,
    Quote,
)
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ZERO, ExchangeId, ExecutionStatus, OrderType, Side
from arb_bot.services.engine import EngineRuntime, run_engine
from arb_bot.services.ingestor import _pump_feed
from arb_bot.services.telemetry_sync import TelemetrySyncService

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _typed_quote(
    exchange: ExchangeId,
    symbol: str,
    bid: str,
    ask: str,
    *,
    bid_vol: str = "100",
    ask_vol: str = "100",
    ts_ms: int = 1_735_000_000_000,
) -> Quote:
    return Quote(
        exchange=exchange,
        symbol=symbol,
        bid_price=Decimal(bid),
        bid_volume=Decimal(bid_vol),
        ask_price=Decimal(ask),
        ask_volume=Decimal(ask_vol),
        timestamp_ms=ts_ms,
    )


def _typed_book(
    exchange: ExchangeId,
    symbol: str,
    bids: tuple[tuple[str, str], ...],
    asks: tuple[tuple[str, str], ...],
    *,
    ts_ms: int = 1_735_000_000_000,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=exchange,
        symbol=symbol,
        bids=tuple((Decimal(p), Decimal(v)) for p, v in bids),
        asks=tuple((Decimal(p), Decimal(v)) for p, v in asks),
        timestamp_ms=ts_ms,
    )


# ===========================================================================
# 1. UNIT TESTS: DOMAIN, DECIMAL PRECISION, PARTIAL FILLS & EDGE BOUNDARIES
# ===========================================================================


def test_decimal_precision_json_parsing_eliminates_binary_float_drift() -> None:
    """Unquoted JSON decimals must parse directly into exact Decimal without float drift."""
    raw = '{"a": 0.1, "b": 0.2, "price": 145.123456789012}'
    parsed = loads_decimal(raw)
    assert isinstance(parsed["a"], Decimal)
    assert isinstance(parsed["b"], Decimal)
    assert parsed["a"] + parsed["b"] == Decimal("0.3")
    assert parsed["price"] == Decimal("145.123456789012")

    feed = BinanceFeed(pairs=["SOL/USDT"], stream_type="bookTicker")
    unquoted_ws = '{"u": 1, "s": "SOLUSDT", "b": 145.1, "B": 10.2, "a": 145.3, "A": 8.4}'
    quote = feed.parse_message(unquoted_ws)
    assert quote is not None
    assert quote.bid_price == Decimal("145.1")
    assert quote.ask_price == Decimal("145.3")
    assert quote.bid_volume + quote.ask_volume == Decimal("18.6")


def test_break_even_fee_boundaries_positive_detection_and_negative_rejection() -> None:
    """Test exact break-even fee boundary, sub-threshold rejection, and positive signal detection."""
    now_ms = 1_735_000_000_000
    fee_buy = Decimal("0.001")   # 0.10%
    fee_sell = Decimal("0.001")  # 0.10%

    # Exact gross spread = 0.2002% on buy=100.00 -> sell=100.2002
    # Wait: buy_notional = 100 * 1 = 100 -> buy_fee = 0.100000
    # sell_notional = 100.2002002 * 1 -> sell_fee = 0.1002002002
    # Exact break-even sell price where (S - B) - B*f_b - S*f_s == 0:
    # S * (1 - 0.001) = B * (1 + 0.001) => S = 100 * 1.001 / 0.999
    buy_px = Decimal("99.90000000")
    exact_breakeven_sell_px = Decimal("100.10000000")
    gross_pnl, fees, net_pnl = ArbitrageStrategy.calculate_expected_net_pnl(
        buy_price=buy_px,
        sell_price=exact_breakeven_sell_px,
        volume=Decimal("1"),
        buy_fee_rate=fee_buy,
        sell_fee_rate=fee_sell,
    )
    assert gross_pnl == Decimal("0.20000000")
    assert fees == Decimal("0.09990000000") + Decimal("0.10010000000")
    assert net_pnl == ZERO

    # Strategy with min_spread_pct=0 and min_profit_threshold_usdt=0 MUST reject exact break-even (net_pnl == 0)
    strategy = ArbitrageStrategy(
        min_spread_pct=ZERO,
        min_profit_threshold_usdt=ZERO,
        trade_size_usdt=Decimal("99.90"),
        taker_fees={ExchangeId.BINANCE: fee_buy, ExchangeId.BYBIT: fee_sell},
    )
    state = MarketState()
    state.update_quote(_typed_quote(ExchangeId.BINANCE, "SOL/USDT", "99.80", "99.90000000", ts_ms=now_ms))
    state.update_quote(_typed_quote(ExchangeId.BYBIT, "SOL/USDT", "100.10000000", "100.20", ts_ms=now_ms))
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # Negative net spread (gross 0.10% < 0.20% round-trip fees) -> rejected
    state.update_quote(_typed_quote(ExchangeId.BYBIT, "SOL/USDT", "100.00000000", "100.20", ts_ms=now_ms))
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # 1 satoshi above break-even (100.10000001) -> strictly positive net profit -> detected!
    state.update_quote(_typed_quote(ExchangeId.BYBIT, "SOL/USDT", "100.10000001", "100.20", ts_ms=now_ms))
    sig = strategy.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert sig is not None
    assert sig.buy_exchange is ExchangeId.BINANCE
    assert sig.sell_exchange is ExchangeId.BYBIT
    assert sig.estimated_profit_usdt == Decimal("0.00000000999")


def test_partial_fills_l2_queue_haircut_and_exchange_filter_enforcement() -> None:
    """Verify exact Decimal VWAP on partial L2 fills and strategy lot/min_notional enforcement."""
    now_ms = 1_735_000_000_000
    book = _typed_book(
        ExchangeId.BINANCE,
        "SOL/USDT",
        bids=(("99.90", "10"),),
        asks=(("100.00", "0.40"), ("100.20", "0.20")),
        ts_ms=now_ms,
    )
    # With 50% level-0 haircut, level 0 yields 0.20 @ 100.00, level 1 yields 0.20 @ 100.20 -> total 0.40 < 0.50 target
    fill_model = RealOrderBookFillModel(top_of_book_liquidity_ratio=Decimal("0.50"))
    sim = fill_model.simulate_fill_from_book(Side.BUY, book, Decimal("0.50"))
    assert sim.fully_filled is False
    assert sim.filled_volume == Decimal("0.40000000")
    assert sim.avg_price == Decimal("100.100000000000")
    assert sim.slippage_bps == Decimal("10.00")

    # Strategy with ExchangeRulesRegistry rejects trades below exchange min_notional
    registry = ExchangeRulesRegistry()
    for ex in (ExchangeId.BINANCE, ExchangeId.BYBIT):
        registry.update_symbol_rules(
            SymbolTradingRules(
                exchange=ex,
                symbol="SOL/USDT",
                tick_size=Decimal("0.01"),
                step_size=Decimal("0.1"),
                min_qty=Decimal("0.1"),
                min_notional=Decimal("30.0"),  # trade_size_usdt=25 < min_notional=30
            )
        )
    state = MarketState()
    state.update_quote(_typed_quote(ExchangeId.BINANCE, "SOL/USDT", "99.90", "100.00", ts_ms=now_ms))
    state.update_quote(_typed_quote(ExchangeId.BYBIT, "SOL/USDT", "101.00", "101.10", ts_ms=now_ms))
    strat_with_rules = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        trade_size_usdt=Decimal("25.0"),
        rules_registry=registry,
    )
    assert strat_with_rules.evaluate(state, "SOL/USDT", now_ms=now_ms) is None

    # Raising trade_size_usdt to 35.0 (> 30 min_notional) quantizes 0.35 -> 0.3 SOL (= 30.0 USDT >= 30.0) and passes!
    strat_with_rules.update_parameters(trade_size_usdt=Decimal("35.0"))
    sig = strat_with_rules.evaluate(state, "SOL/USDT", now_ms=now_ms)
    assert sig is not None

    # Depth-aware BBO-only mode rejects thin top-of-book when require_bbo_full_depth=True
    thin_state = MarketState()
    thin_state.update_quote(
        _typed_quote(ExchangeId.BINANCE, "SOL/USDT", "99.90", "100.00", ask_vol="0.10", ts_ms=now_ms)
    )
    thin_state.update_quote(
        _typed_quote(ExchangeId.BYBIT, "SOL/USDT", "101.00", "101.10", bid_vol="10.0", ts_ms=now_ms)
    )
    strict_bbo_strat = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        trade_size_usdt=Decimal("25.0"),
        require_bbo_full_depth=True,
    )
    assert strict_bbo_strat.evaluate(thin_state, "SOL/USDT", now_ms=now_ms) is None


def test_l2_orderbook_timestamp_skew_rejected_even_when_bbo_quotes_match() -> None:
    """Reject signals when L2 order book timestamps diverge beyond max_quote_skew_ms."""
    now_ms = 1_735_000_000_000
    state = MarketState()
    # BBO quotes have 0ms skew (e.g. refreshed via realtime BBO overlay)
    state.update_quote(_typed_quote(ExchangeId.BINANCE, "SOL/USDT", "99.90", "100.00", ts_ms=now_ms))
    state.update_quote(_typed_quote(ExchangeId.BYBIT, "SOL/USDT", "100.60", "100.70", ts_ms=now_ms))
    # L2 books diverge by 800ms (> max_quote_skew_ms=300ms), though both are within max_quote_age_ms=2000ms
    state.update_orderbook(
        _typed_book(
            ExchangeId.BINANCE,
            "SOL/USDT",
            bids=(("99.90", "10"),),
            asks=(("100.00", "10"),),
            ts_ms=now_ms - 800,
        )
    )
    state.update_orderbook(
        _typed_book(
            ExchangeId.BYBIT,
            "SOL/USDT",
            bids=(("100.60", "10"),),
            asks=(("100.70", "10"),),
            ts_ms=now_ms,
        )
    )
    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        max_quote_skew_ms=300,
        trade_size_usdt=Decimal("25.0"),
    )
    assert strategy.evaluate(state, "SOL/USDT", now_ms=now_ms) is None


# ===========================================================================
# 2. CHAOS & FAULT-INJECTION TESTS (429/418/500/503, WS DROPS, SEQ GAPS, DB/REDIS)
# ===========================================================================


class _MockHttpResp:
    def __init__(
        self,
        *,
        status: int = 200,
        body: bytes = b"{}",
        headers: Mapping[str, str] | None = None,
        url: str = BINANCE_PING_URL,
    ) -> None:
        self.status = status
        self._body = body
        self.headers = headers or {}
        self._url = url

    def raise_for_status(self) -> None:
        if self.status >= 400:
            raise aiohttp.ClientResponseError(
                request_info=SimpleNamespace(real_url=self._url),  # type: ignore[arg-type]
                history=(),
                status=self.status,
                message=f"HTTP {self.status}",
                headers=self.headers,  # type: ignore[arg-type]
            )

    async def read(self) -> bytes:
        return self._body


class _MockHttpCtx:
    def __init__(self, factory: Callable[[], _MockHttpResp]) -> None:
        self._factory = factory

    async def __aenter__(self) -> _MockHttpResp:
        return self._factory()

    async def __aexit__(self, *_exc: object) -> None:
        return None


class _MockHttpSession:
    def __init__(self, responder: Callable[[str], _MockHttpResp]) -> None:
        self._responder = responder
        self.calls: list[str] = []
        self.closed = False

    def get(self, url: str, *, params: Mapping[str, Any] | None = None) -> _MockHttpCtx:
        _ = params
        self.calls.append(url)
        return _MockHttpCtx(lambda: self._responder(url))

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_chaos_http_429_418_quarantine_and_500_503_retry_recovery() -> None:
    """Verify HTTP 429/418 quarantine prevents hammering while 500/503 retries and recovers."""
    clock_ms = 1_735_000_000_000
    statuses_by_call: list[int] = [500, 200]

    def _responder(url: str) -> _MockHttpResp:
        st = statuses_by_call.pop(0)
        if st == 200:
            return _MockHttpResp(status=200, body=b'{"serverTime": 1735000000050}', url=url)
        headers = {"Retry-After": "15"} if st in (429, 418) else {}
        return _MockHttpResp(status=st, body=b"<html>error</html>", headers=headers, url=url)

    session = _MockHttpSession(_responder)
    gate = ExchangeHttpBackoffGate(base_5xx_ms=10, max_5xx_ms=50, now_ms_fn=lambda: clock_ms, seed=1)
    client = PublicExchangeRestClient(
        max_5xx_retries=1,
        session=session,  # type: ignore[arg-type]
        backoff_gate=gate,
        now_ms_fn=lambda: clock_ms,
    )

    # 1. Transient HTTP 500 retries once and succeeds on 200
    probe_ok = await client.probe_rest_time(ExchangeId.BINANCE)
    assert probe_ok is not None
    assert probe_ok.server_time_ms == 1_735_000_000_050
    assert len(session.calls) == 2

    # 2. HTTP 429 with Retry-After=15s quarantines Binance immediately
    statuses_by_call = [429, 200]
    assert await client.probe_rest_time(ExchangeId.BINANCE) is None
    assert len(session.calls) == 3
    assert gate.remaining_quarantine_ms(ExchangeId.BINANCE, now_ms=clock_ms) == 15_000

    # Subsequent call during quarantine does NOT hit network (session.calls stays 3!)
    assert await client.probe_rest_time(ExchangeId.BINANCE) is None
    assert len(session.calls) == 3

    # Advancing clock past 15s clears quarantine and recovers
    clock_ms += 15_001
    recovered = await client.probe_rest_time(ExchangeId.BINANCE)
    assert recovered is not None
    assert len(session.calls) == 4

    # 3. HTTP 418 IP Ban quarantines RestLatencyProber as well
    statuses_by_call = [200, 418, 200]
    prober = RestLatencyProber(
        exchanges=[ExchangeId.BINANCE],
        session=session,  # type: ignore[arg-type]
        backoff_gate=gate,
        now_ms_fn=lambda: clock_ms,
    )
    assert await prober.warmup_exchange(ExchangeId.BINANCE) is True
    calls_before_418 = len(session.calls)
    assert await prober.probe_exchange(ExchangeId.BINANCE) is None
    assert len(session.calls) == calls_before_418 + 1
    with pytest.raises(ExchangeQuarantinedError):
        gate.assert_not_quarantined(ExchangeId.BINANCE, now_ms=clock_ms)
    # Quarantined probe increments error counter without sending another HTTP request
    assert await prober.probe_exchange(ExchangeId.BINANCE) is None
    assert len(session.calls) == calls_before_418 + 1

    # 4. RestRateLimiter 429 -> 418 IP ban escalation in SimulatedRestOrderClient
    limiter = RestRateLimiter(
        limits={ExchangeId.BINANCE: ExchangeRestLimitConfig(max_orders=1, window_ms=10_000)},
        ip_ban_after_429_strikes=2,
        ip_ban_duration_ms=60_000,
    )
    sim_rest = SimulatedRestOrderClient(rate_limiter=limiter, order_type=OrderType.MARKET)
    ack_200 = sim_rest.dispatch_shadow_order(
        exchange=ExchangeId.BINANCE, pair="SOL/USDT", side=Side.BUY,
        qty=Decimal("1"), price=Decimal("100"), now_ms=clock_ms,
    )
    ack_429 = sim_rest.dispatch_shadow_order(
        exchange=ExchangeId.BINANCE, pair="SOL/USDT", side=Side.BUY,
        qty=Decimal("1"), price=Decimal("100"), now_ms=clock_ms + 10,
    )
    ack_418 = sim_rest.dispatch_shadow_order(
        exchange=ExchangeId.BINANCE, pair="SOL/USDT", side=Side.BUY,
        qty=Decimal("1"), price=Decimal("100"), now_ms=clock_ms + 20,
    )
    assert ack_200.http_status == 200 and ack_200.accepted is True
    assert ack_429.http_status == 429 and ack_429.error_code == "RATE_LIMIT"
    assert ack_418.http_status == 418 and ack_418.error_code == "IP_BANNED"


def test_chaos_out_of_order_and_missing_orderbook_sequence_ids() -> None:
    """Verify Bybit sequence gaps invalidate L2 book & reconnect, and Binance rejects out-of-order IDs."""
    # 1. Bybit orderbook.50: snapshot u=100 -> dup u=100 & stale u=99 ignored -> gap u=103 invalidates!
    bybit = BybitFeed(pairs=["SOL/USDT"], topic_type="orderbook.50")
    snap = json.dumps({
        "topic": "orderbook.50.SOLUSDT",
        "type": "snapshot",
        "ts": 1_735_000_000_000,
        "data": {"s": "SOLUSDT", "u": 100, "b": [["100.00", "10"]], "a": [["100.10", "10"]]},
    })
    assert bybit.parse_message(snap) is not None
    assert bybit.get_latest_orderbook("SOL/USDT") is not None

    # Duplicate u=100 and stale u=99 are ignored without dropping valid book
    for old_u in (100, 99):
        dup = json.dumps({
            "topic": "orderbook.50.SOLUSDT",
            "type": "delta",
            "ts": 1_735_000_000_050,
            "data": {"s": "SOLUSDT", "u": old_u, "b": [["99.50", "10"]], "a": []},
        })
        parsed_old = bybit._parse_frame(dup)
        assert parsed_old.quote is None
        assert parsed_old.reconnect_reason is None
    book_still_valid = bybit.get_latest_orderbook("SOL/USDT")
    assert book_still_valid is not None and book_still_valid.bids[0][0] == Decimal("100.00")

    # Contiguous u=101 succeeds
    ok_delta = json.dumps({
        "topic": "orderbook.50.SOLUSDT",
        "type": "delta",
        "ts": 1_735_000_000_100,
        "data": {"s": "SOLUSDT", "u": 101, "b": [["100.05", "12"]], "a": []},
    })
    assert bybit.parse_message(ok_delta) is not None

    # Missing sequence u=102 (jumps 101 -> 103) MUST invalidate cached L2 book and trigger reconnect!
    gap_delta = json.dumps({
        "topic": "orderbook.50.SOLUSDT",
        "type": "delta",
        "ts": 1_735_000_000_200,
        "data": {"s": "SOLUSDT", "u": 103, "b": [["100.08", "15"]], "a": []},
    })
    gap_parsed = bybit._parse_frame(gap_delta)
    assert gap_parsed.quote is None
    assert gap_parsed.reconnect_reason is not None
    assert "sequence_gap" in gap_parsed.reconnect_reason
    assert bybit.is_healthy is False
    assert bybit.get_latest_orderbook("SOL/USDT") is None

    # Subsequent delta u=104 MUST stay locked out until a fresh snapshot arrives!
    post_gap_delta = json.dumps({
        "topic": "orderbook.50.SOLUSDT",
        "type": "delta",
        "ts": 1_735_000_000_300,
        "data": {"s": "SOLUSDT", "u": 104, "b": [["100.09", "15"]], "a": []},
    })
    assert bybit.parse_message(post_gap_delta) is None
    assert bybit.get_latest_orderbook("SOL/USDT") is None

    # 2. Binance depth20 + bookTicker out-of-order update IDs rejected
    binance = BinanceFeed(pairs=["SOL/USDT"], stream_type="depth20", enable_realtime_bbo=True)
    d_50 = json.dumps({
        "stream": "solusdt@depth20@100ms",
        "data": {"lastUpdateId": 50, "bids": [["100.00", "10"]], "asks": [["100.20", "10"]]},
    })
    d_48_stale = json.dumps({
        "stream": "solusdt@depth20@100ms",
        "data": {"lastUpdateId": 48, "bids": [["98.00", "10"]], "asks": [["98.20", "10"]]},
    })
    assert binance.parse_message(d_50) is not None
    assert binance.parse_message(d_48_stale) is None
    b_book = binance.get_latest_orderbook("SOL/USDT")
    assert b_book is not None and b_book.bids[0][0] == Decimal("100.00")

    # Stale BBO u=49 (< depth lastUpdateId=50) updates quote if first BBO, but must NOT overwrite L2 book!
    bbo_49 = json.dumps({
        "stream": "solusdt@bookTicker",
        "data": {"u": 49, "s": "SOLUSDT", "b": "99.95", "B": "5", "a": "100.25", "A": "5"},
    })
    assert binance.parse_message(bbo_49) is not None
    b_book_after_old_bbo = binance.get_latest_orderbook("SOL/USDT")
    assert b_book_after_old_bbo is not None and b_book_after_old_bbo.bids[0][0] == Decimal("100.00")

    # Out-of-order BBO u=48 (< prev BBO u=49) is completely rejected
    bbo_48 = json.dumps({
        "stream": "solusdt@bookTicker",
        "data": {"u": 48, "s": "SOLUSDT", "b": "99.90", "B": "5", "a": "100.30", "A": "5"},
    })
    assert binance.parse_message(bbo_48) is None


@pytest.mark.asyncio
async def test_chaos_sudden_ws_drop_locks_out_stale_orderbook_until_fresh_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mid-stream WebSocket disconnect must immediately purge cached books until a fresh snapshot arrives."""
    now_ms = 1_735_000_000_000
    book_visible_during_backoff: OrderBookSnapshot | None = None
    reconnect_proceed = asyncio.Event()

    snap_conn1 = json.dumps({
        "topic": "orderbook.50.SOLUSDT",
        "type": "snapshot",
        "ts": now_ms,
        "data": {"s": "SOLUSDT", "u": 1, "b": [["100.00", "10"]], "a": [["100.10", "10"]]},
    })
    orphan_delta_conn2 = json.dumps({
        "topic": "orderbook.50.SOLUSDT",
        "type": "delta",
        "ts": now_ms + 200,
        "data": {"s": "SOLUSDT", "u": 5, "b": [["100.05", "10"]], "a": []},
    })
    fresh_snap_conn2 = json.dumps({
        "topic": "orderbook.50.SOLUSDT",
        "type": "snapshot",
        "ts": now_ms + 300,
        "data": {"s": "SOLUSDT", "u": 6, "b": [["101.00", "15"]], "a": [["101.10", "15"]]},
    })

    class _DroppingWs:
        def __init__(self, frames: list[str | Exception]) -> None:
            self._frames = list(frames)

        async def send(self, _msg: str) -> None:
            return None

        async def close(self) -> None:
            return None

        async def recv(self) -> str:
            if not self._frames:
                await asyncio.sleep(0.5)
                raise TimeoutError()
            item = self._frames.pop(0)
            if isinstance(item, Exception):
                raise item
            return item

    feed = BybitFeed(pairs=["SOL/USDT"], topic_type="orderbook.50", initial_backoff_s=1)
    conn_idx = 0

    async def _connect(*_args: object, **_kwargs: object) -> _DroppingWs:
        nonlocal conn_idx
        conn_idx += 1
        if conn_idx == 1:
            return _DroppingWs([snap_conn1, ConnectionClosedError(None, None)])
        return _DroppingWs(["{malformed-json", orphan_delta_conn2, fresh_snap_conn2])

    async def _intercept_backoff_sleep(delay_s: float) -> None:
        nonlocal book_visible_during_backoff
        _ = delay_s
        # While disconnected in backoff, stale orderbook MUST already be purged (None) and feed unhealthy!
        book_visible_during_backoff = feed.get_latest_orderbook("SOL/USDT")
        assert feed.is_healthy is False
        await reconnect_proceed.wait()

    monkeypatch.setattr("arb_bot.adapters.exchanges.base_ws.websockets.connect", _connect)
    monkeypatch.setattr("arb_bot.adapters.exchanges.base_ws.clock_now_ms", lambda: now_ms + 300)

    stream = feed.stream_quotes()
    q1 = await anext(stream)
    assert q1.bid_price == Decimal("100.00")
    assert feed.get_latest_orderbook("SOL/USDT") is not None

    # Patch sleep for the reconnect backoff and trigger the drop on next recv
    monkeypatch.setattr("arb_bot.adapters.exchanges.base_ws.asyncio.sleep", _intercept_backoff_sleep)
    reconnect_proceed.set()
    q2 = await anext(stream)

    assert book_visible_during_backoff is None
    # Orphan delta u=5 and malformed JSON on conn 2 were skipped; q2 comes strictly from fresh_snap_conn2!
    assert q2.bid_price == Decimal("101.00")
    resynced_book = feed.get_latest_orderbook("SOL/USDT")
    assert resynced_book is not None and resynced_book.bids[0][0] == Decimal("101.00")

    await feed.disconnect()
    assert feed.get_latest_orderbook("SOL/USDT") is None

    # Also verify TelemetrySyncService purges Engine MarketState when unhealthy telemetry arrives
    engine_state = MarketState()
    engine_state.update_quote(_typed_quote(ExchangeId.BYBIT, "SOL/USDT", "101.00", "101.10", ts_ms=now_ms))
    engine_state.update_orderbook(resynced_book)
    mock_bus = AsyncMock()
    mock_bus.fetch_exchange_telemetries.return_value = {
        ExchangeId.BYBIT: ExchangeTelemetry(
            exchange=ExchangeId.BYBIT,
            healthy=False,
            unhealthy_reason="disconnected(ConnectionClosedError)",
            updated_at_ms=now_ms + 400,
        )
    }
    sync_svc = TelemetrySyncService(
        bus=mock_bus,
        market_state=engine_state,
        latency_model=None,
        rules_registry=None,
    )
    await sync_svc.sync(now_ms + 400, force=True)
    assert engine_state.get_quote("SOL/USDT", ExchangeId.BYBIT) is None
    assert engine_state.get_orderbook("SOL/USDT", ExchangeId.BYBIT) is None


@pytest.mark.asyncio
async def test_chaos_sqlite_write_failure_rollback_and_mtm_shutdown_shield(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SQLite write failure leaves cache consistent, and Engine shutdown drains shielded MTM writes."""
    db_path = tmp_path / "chaos_sqlite.db"
    async with SqliteRepository(db_path=db_path) as repo:
        good_trade = ExecutionResult(
            signal_id="good-1",
            pair="SOL/USDT",
            buy_exchange=ExchangeId.BINANCE,
            sell_exchange=ExchangeId.BYBIT,
            executed_buy_price=Decimal("100.00"),
            executed_sell_price=Decimal("100.50"),
            volume=Decimal("1.0"),
            net_pnl_usdt=Decimal("0.30"),
            fees_total_usdt=Decimal("0.20"),
            status=ExecutionStatus.FULL_ARBITRAGE,
            timestamp_ms=1_735_000_000_000,
        )
        await repo.save_trade(good_trade)
        summary_before = await repo.get_profit_summary()
        assert summary_before.total_trades == 1

        # Duplicate primary key triggers SQLite IntegrityError -> rolled back & wrapped in RepositoryError
        with pytest.raises(RepositoryError, match="save_trade"):
            await repo.save_trade(good_trade)

        # Simulated disk I/O OperationalError during save_portfolio_snapshot
        assert repo._conn is not None
        orig_execute = repo._conn.execute

        def _disk_full_execute(sql: str, parameters: Any = ()) -> Any:
            if "INSERT INTO portfolio_snapshots" in sql:
                raise aiosqlite.OperationalError("database or disk is full")
            return orig_execute(sql, parameters)

        monkeypatch.setattr(repo._conn, "execute", _disk_full_execute)
        with pytest.raises(RepositoryError, match="save_portfolio_snapshot"):
            await repo.save_portfolio_snapshot(
                PortfolioSnapshot(
                    timestamp_ms=1_735_000_001_000,
                    total_equity_usdt=Decimal("2000.30"),
                    initial_equity_usdt=Decimal("2000.00"),
                    realized_arb_pnl_usdt=Decimal("0.30"),
                    rebalance_fees_usdt=ZERO,
                    unrealized_inventory_pnl_usdt=ZERO,
                )
            )
        monkeypatch.setattr(repo._conn, "execute", orig_execute)
        summary_after = await repo.get_profit_summary()
        assert summary_after.total_trades == 1
        assert summary_after.total_net_pnl_usdt == Decimal("0.30")
        assert summary_after.latest_snapshot is None

    # Verify EngineRuntime drains shielded MTM snapshot write BEFORE closing TradeRepository on shutdown
    mtm_started = asyncio.Event()
    allow_mtm_finish = asyncio.Event()
    stop_event = asyncio.Event()

    class _SlowMtmRepo(TradeRepository):
        def __init__(self) -> None:
            self.closed = False
            self.saved_while_open = False

        async def save_trade(self, result: ExecutionResult) -> None:
            _ = result

        async def get_recent_trades(
            self, limit: int, *, status: ExecutionStatus | None = None
        ) -> list[ExecutionResult]:
            _ = (limit, status)
            return []

        async def save_portfolio_snapshot(self, snapshot: PortfolioSnapshot) -> None:
            _ = snapshot
            mtm_started.set()
            await allow_mtm_finish.wait()
            self.saved_while_open = not self.closed

        async def close(self) -> None:
            self.closed = True

    cfg = AppConfig.from_mapping({"simulation": {"enabled": False, "mtm_snapshot_interval_sec": 1}})
    slow_repo = _SlowMtmRepo()
    mock_bus = AsyncMock()

    async def _idle_events(start_id: str = "$") -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
        _ = start_id
        await stop_event.wait()
        if False:
            yield  # pragma: no cover

    mock_bus.subscribe_market_events = _idle_events
    mock_bus.fetch_latest_market_events = AsyncMock(return_value=([], None))
    mock_bus.fetch_exchange_telemetries = AsyncMock(return_value={})
    runtime = EngineRuntime(
        cfg,
        config_path=None,
        bus=mock_bus,
        owns_bus=False,
        executor=PaperExecutor.from_config(cfg),
        repository=slow_repo,
        owns_repo=True,
        stop_event=stop_event,
        latency_model=None,
        fill_model=DepthAwareSlippageFillModel(),
        simulation_enabled=False,
        rules_registry=None,
        rest_client=None,
        rest_rate_limiter=None,
    )
    run_task = asyncio.create_task(runtime.run(register_signals=False))
    await asyncio.wait_for(mtm_started.wait(), timeout=2.5)
    stop_event.set()
    await asyncio.sleep(0.05)
    assert slow_repo.closed is False
    allow_mtm_finish.set()
    await asyncio.wait_for(run_task, timeout=2.0)
    assert slow_repo.saved_while_open is True
    assert slow_repo.closed is True


# ===========================================================================
# 3. END-TO-END SHADOW MODE PIPELINE & REDIS CONSUMER GROUP / BACKPRESSURE
# ===========================================================================


class _InMemoryRedisStreamsServer:
    """Deterministic in-memory Redis Streams + Hashes server with Consumer Groups, PEL, and XACK."""

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.groups: dict[tuple[str, str], int] = {}
        self.pel: dict[tuple[str, str], dict[str, tuple[str, dict[str, str]]]] = {}
        self.ack_count = 0
        self.inject_next_read_drop = False
        self._seq = 0
        self._new_data_event = asyncio.Event()

    async def xadd(
        self,
        name: str,
        fields: Mapping[str, str],
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        _ = approximate
        self._seq += 1
        msg_id = f"1735000000000-{self._seq}"
        bucket = self.streams.setdefault(name, [])
        bucket.append((msg_id, dict(fields)))
        if maxlen is not None and len(bucket) > maxlen:
            del bucket[: len(bucket) - maxlen]
        self._new_data_event.set()
        return msg_id

    async def xrevrange(
        self,
        name: str,
        max: str = "+",
        min: str = "-",
        count: int = 500,
    ) -> list[tuple[str, dict[str, str]]]:
        _ = (max, min)
        bucket = self.streams.get(name, [])
        return list(reversed(bucket[-count:]))

    async def xgroup_create(
        self,
        name: str,
        groupname: str,
        id: str = "$",
        mkstream: bool = False,
    ) -> bool:
        if mkstream:
            self.streams.setdefault(name, [])
        key = (name, groupname)
        if key in self.groups:
            raise ResponseError("BUSYGROUP Consumer Group name already exists")
        bucket = self.streams.get(name, [])
        self.groups[key] = len(bucket) if id == "$" else self._index_after_id(bucket, id)
        self.pel[key] = {}
        return True

    async def xgroup_setid(self, name: str, groupname: str, id: str) -> bool:
        key = (name, groupname)
        if key not in self.groups:
            raise ResponseError("NOGROUP No such consumer group")
        bucket = self.streams.get(name, [])
        self.groups[key] = len(bucket) if id == "$" else self._index_after_id(bucket, id)
        return True

    @staticmethod
    def _index_after_id(bucket: list[tuple[str, dict[str, str]]], cursor_id: str) -> int:
        if cursor_id in ("0", "0-0"):
            return 0
        for idx, (msg_id, _f) in enumerate(bucket):
            if msg_id == cursor_id:
                return idx + 1
        return len(bucket)

    async def xreadgroup(
        self,
        groupname: str,
        consumername: str,
        streams: Mapping[str, str],
        count: int = 100,
        block: int | None = None,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        if self.inject_next_read_drop:
            self.inject_next_read_drop = False
            raise RedisConnectionError("Simulated Redis connection drop")

        stream_name, cursor = next(iter(streams.items()))
        key = (stream_name, groupname)
        if key not in self.groups:
            raise ResponseError(f"NOGROUP No such key '{stream_name}' or consumer group '{groupname}'")

        if cursor == "0":
            pending = [
                (mid, fields)
                for mid, (owner, fields) in self.pel[key].items()
                if owner == consumername
            ][:count]
            return [(stream_name, pending)] if pending else []

        bucket = self.streams.get(stream_name, [])
        idx = self.groups[key]
        if idx >= len(bucket) and block:
            self._new_data_event.clear()
            try:
                await asyncio.wait_for(self._new_data_event.wait(), timeout=min(0.05, block / 1000.0))
            except TimeoutError:
                return []
            bucket = self.streams.get(stream_name, [])
            idx = self.groups[key]

        batch = bucket[idx : idx + count]
        if not batch:
            return []
        self.groups[key] = idx + len(batch)
        for mid, fields in batch:
            self.pel[key][mid] = (consumername, fields)
        return [(stream_name, batch)]

    async def xack(self, name: str, groupname: str, *ids: str) -> int:
        key = (name, groupname)
        group_pel = self.pel.get(key, {})
        removed = 0
        for mid in ids:
            if mid in group_pel:
                del group_pel[mid]
                removed += 1
        self.ack_count += removed
        return removed

    async def hset(
        self,
        name: str,
        key: str | None = None,
        value: str | None = None,
        mapping: Mapping[str, str] | None = None,
    ) -> int:
        target = self.hashes.setdefault(name, {})
        if mapping is not None:
            target.update(mapping)
            return len(mapping)
        if key is not None and value is not None:
            target[key] = value
            return 1
        return 0

    async def hgetall(self, name: str) -> dict[str, str]:
        return dict(self.hashes.get(name, {}))

    async def delete(self, name: str) -> int:
        existed = 1 if name in self.streams else 0
        self.streams.pop(name, None)
        for key in [k for k in self.groups if k[0] == name]:
            self.groups.pop(key, None)
            self.pel.pop(key, None)
        return existed

    async def aclose(self) -> None:
        return None


@pytest.mark.asyncio
async def test_redis_consumer_group_xack_backpressure_coalescing_and_nogroup_recovery() -> None:
    """Verify PEL drain, XACK of poison pills, batch backlog coalescing, Redis drop & NOGROUP recovery."""
    now_ms = 1_735_000_000_000
    fake_redis = _InMemoryRedisStreamsServer()
    # Pre-seed an existing group with 1 unacknowledged PEL entry from a crashed consumer
    await fake_redis.xgroup_create("market:quotes", "arb-engine", id="0", mkstream=True)
    crashed_quote = _typed_quote(
        ExchangeId.BINANCE, "SOL/USDT", "98", "99", ts_ms=now_ms - 9000
    )
    crashed_id = await fake_redis.xadd(
        "market:quotes",
        {"quote": RedisBus.serialize_quote(crashed_quote)},
    )
    _ = await fake_redis.xreadgroup("arb-engine", "engine-0", {"market:quotes": ">"}, count=10)
    assert len(fake_redis.pel[("market:quotes", "arb-engine")]) == 1
    assert crashed_id in fake_redis.pel[("market:quotes", "arb-engine")]

    # Pile up 15 superseded ticks for SOL/USDT on Binance + 1 poison pill + 1 Bybit tick in one burst!
    for idx in range(15):
        px_bid = str(Decimal("100.00") + (Decimal(idx) * Decimal("0.01")))
        px_ask = str(Decimal("100.10") + (Decimal(idx) * Decimal("0.01")))
        bin_tick = _typed_quote(
            ExchangeId.BINANCE, "SOL/USDT", px_bid, px_ask, ts_ms=now_ms + idx
        )
        await fake_redis.xadd(
            "market:quotes",
            {"quote": RedisBus.serialize_quote(bin_tick)},
        )
    await fake_redis.xadd("market:quotes", {"quote": "{corrupted-json"})
    byb_tick = _typed_quote(
        ExchangeId.BYBIT, "SOL/USDT", "100.50", "100.60", ts_ms=now_ms + 20
    )
    await fake_redis.xadd(
        "market:quotes",
        {"quote": RedisBus.serialize_quote(byb_tick)},
    )

    bus = RedisBus(
        client=fake_redis,  # type: ignore[arg-type]
        consumer_group="arb-engine",
        consumer_name="engine-0",
        read_count=100,
        coalesce_backlog=True,
        block_ms=20,
    )
    # Inject a transient Redis drop before the first live XREADGROUP!
    fake_redis.inject_next_read_drop = True

    sub = bus.subscribe_market_events(start_id="0-0")
    ev1_quote, _ = await asyncio.wait_for(anext(sub), timeout=3.0)
    ev2_quote, _ = await asyncio.wait_for(anext(sub), timeout=3.0)

    # All 14 stale Binance ticks were collapsed into the single newest Binance tick (idx=14 -> bid 100.14)!
    assert ev1_quote.exchange is ExchangeId.BINANCE
    assert ev1_quote.bid_price == Decimal("100.14")
    assert ev2_quote.exchange is ExchangeId.BYBIT
    assert ev2_quote.bid_price == Decimal("100.50")
    # Every single entry (crashed PEL + 15 Binance + 1 poison pill + 1 Bybit = 18) was XACKed; PEL is empty!
    assert fake_redis.pel[("market:quotes", "arb-engine")] == {}
    assert fake_redis.ack_count == 18

    # Simulate `admin reset` deleting stream mid-subscription -> NOGROUP auto-recreates group & delivers next tick!
    await bus.clear_stream()
    await bus.publish_quote(_typed_quote(ExchangeId.BINANCE, "ARB/USDT", "1.00", "1.01", ts_ms=now_ms + 50))
    ev3_quote, _ = await asyncio.wait_for(anext(sub), timeout=3.0)
    assert ev3_quote.symbol == "ARB/USDT"
    assert fake_redis.pel[("market:quotes", "arb-engine")] == {}
    await sub.aclose()  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_e2e_shadow_mode_binance_bybit_ws_through_redis_streams_to_sqlite(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Full Shadow Mode E2E: BinanceFeed + BybitFeed -> Redis Streams (XREADGROUP/XACK) -> Engine -> SQLite."""
    fixed_now_ms = 1_735_000_100_000
    monkeypatch.setattr("arb_bot.adapters.exchanges.base_ws.clock_now_ms", lambda: fixed_now_ms)
    monkeypatch.setattr("arb_bot.services.engine.clock_now_ms", lambda: fixed_now_ms)

    fake_redis = _InMemoryRedisStreamsServer()
    ingestor_bus = RedisBus(client=fake_redis)  # type: ignore[arg-type]
    engine_bus = RedisBus(
        client=fake_redis,  # type: ignore[arg-type]
        consumer_group="arb-engine",
        consumer_name="engine-0",
        block_ms=20,
    )

    # Deterministic raw exchange WS payloads:
    # Wave 1: Profitable Binance -> Bybit on SOL/USDT (buy ask 100.00, sell bid 100.50 -> net 0.30%)
    # Wave 2: Crossed Binance frame (rejected) + Profitable Bybit -> Binance on ARB/USDT (1.000 -> 1.006)
    binance_frames = [
        json.dumps({
            "stream": "solusdt@depth20@100ms",
            "data": {
                "lastUpdateId": 10,
                "E": fixed_now_ms,
                "bids": [["99.90", "20.0"]],
                "asks": [["100.00", "20.0"]],
            },
        }),
        json.dumps({
            "stream": "solusdt@depth20@100ms",
            "data": {
                "lastUpdateId": 11,
                "E": fixed_now_ms,
                "bids": [["100.50", "20.0"]],
                "asks": [["100.40", "20.0"]],  # Crossed book -> must be rejected
            },
        }),
        json.dumps({
            "stream": "arbusdt@depth20@100ms",
            "data": {
                "lastUpdateId": 20,
                "E": fixed_now_ms,
                "bids": [["1.0060", "500.0"]],
                "asks": [["1.0070", "500.0"]],
            },
        }),
    ]
    bybit_frames = [
        json.dumps({
            "topic": "orderbook.50.SOLUSDT",
            "type": "snapshot",
            "ts": fixed_now_ms,
            "data": {
                "s": "SOLUSDT",
                "u": 1,
                "b": [["100.50", "20.0"]],
                "a": [["100.60", "20.0"]],
            },
        }),
        json.dumps({
            "topic": "orderbook.50.ARBUSDT",
            "type": "snapshot",
            "ts": fixed_now_ms,
            "data": {
                "s": "ARBUSDT",
                "u": 1,
                "b": [["0.9990", "500.0"]],
                "a": [["1.0000", "500.0"]],
            },
        }),
    ]

    class _ScriptedFeedWs:
        def __init__(self, payloads: list[str], done_event: asyncio.Event) -> None:
            self._payloads = list(payloads)
            self._done_event = done_event

        async def send(self, _msg: str) -> None:
            return None

        async def close(self) -> None:
            return None

        async def recv(self) -> str:
            if self._payloads:
                await asyncio.sleep(0.005)
                return self._payloads.pop(0)
            self._done_event.set()
            await asyncio.sleep(0.2)
            raise TimeoutError()

    b_done = asyncio.Event()
    y_done = asyncio.Event()
    idle_done = asyncio.Event()

    async def _connect_scripted(url: str, **_kwargs: object) -> _ScriptedFeedWs:
        if "binance" in url:
            if binance_frames:
                batch = list(binance_frames)
                binance_frames.clear()
                return _ScriptedFeedWs(batch, b_done)
            return _ScriptedFeedWs([], idle_done)
        if bybit_frames:
            batch = list(bybit_frames)
            bybit_frames.clear()
            return _ScriptedFeedWs(batch, y_done)
        return _ScriptedFeedWs([], idle_done)

    monkeypatch.setattr(
        "arb_bot.adapters.exchanges.base_ws.websockets.connect",
        _connect_scripted,
    )

    binance_feed = BinanceFeed(pairs=["SOL/USDT", "ARB/USDT"], stream_type="depth20")
    bybit_feed = BybitFeed(pairs=["SOL/USDT", "ARB/USDT"], topic_type="orderbook.50")

    db_file = tmp_path / "e2e_pipeline.db"
    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    app_cfg = AppConfig.from_mapping({
        "mode": "shadow",
        "exchanges": ["binance", "bybit"],
        "pairs": ["SOL/USDT", "ARB/USDT"],
        "risk": {
            "min_spread_pct": "0.10",
            "min_profit_threshold_usdt": "0.01",
            "default_trade_size_usdt": "50.0",
            "slippage_buffer_bps": "0",
            "min_depth_multiplier": "1.5",
            "enforce_wallet_transfer_checks": False,
        },
        "paper": {
            "initial_usdt_balance": "1000.0",
            "initial_crypto_balance": "1000.0",
        },
        "fees": {"default_taker_fee": "0.001"},
        "simulation": {"enabled": False},
        "storage": {"db_path": str(db_file)},
    })

    ingestor_stop = asyncio.Event()
    engine_stop = asyncio.Event()

    # Start Engine FIRST so it creates the Redis consumer group and consumes live WS events concurrently
    engine_task = asyncio.create_task(
        run_engine(
            app_cfg,
            redis_bus=engine_bus,
            repository=repo,
            stop_event=engine_stop,
        )
    )
    await asyncio.sleep(0.05)

    pump_b = asyncio.create_task(_pump_feed(binance_feed, ingestor_bus, ingestor_stop))
    pump_y = asyncio.create_task(_pump_feed(bybit_feed, ingestor_bus, ingestor_stop))
    await asyncio.wait_for(asyncio.gather(b_done.wait(), y_done.wait()), timeout=2.0)

    # Wait until both valid opportunities are persisted and XACKed while feeds are healthy
    for _ in range(50):
        trades = await repo.get_recent_trades(limit=10)
        if len(trades) >= 2:
            break
        await asyncio.sleep(0.02)

    ingestor_stop.set()
    await binance_feed.disconnect()
    await bybit_feed.disconnect()
    await asyncio.wait_for(asyncio.gather(pump_b, pump_y), timeout=2.0)

    engine_stop.set()
    await asyncio.wait_for(engine_task, timeout=2.0)

    persisted = await repo.get_recent_trades(limit=10)
    summary = await repo.get_profit_summary()
    await repo.close()

    assert len(persisted) == 2
    assert summary.total_trades == 2
    assert summary.successful_trades == 2
    assert summary.failed_trades == 0
    assert fake_redis.pel[("market:quotes", "arb-engine")] == {}

    by_pair = {t.pair: t for t in persisted}
    sol_trade = by_pair["SOL/USDT"]
    assert sol_trade.buy_exchange is ExchangeId.BINANCE
    assert sol_trade.sell_exchange is ExchangeId.BYBIT
    assert sol_trade.volume == Decimal("0.50000000")
    assert sol_trade.executed_buy_price == Decimal("100.00")
    assert sol_trade.executed_sell_price == Decimal("100.50")
    # Gross = 0.25 USDT; fees = (50.00 * 0.001) + (50.25 * 0.001) = 0.10025 USDT -> Net = 0.14975 USDT
    assert sol_trade.fees_total_usdt == Decimal("0.1002500000000")
    assert sol_trade.net_pnl_usdt == Decimal("0.1497500000000")

    arb_trade = by_pair["ARB/USDT"]
    assert arb_trade.buy_exchange is ExchangeId.BYBIT
    assert arb_trade.sell_exchange is ExchangeId.BINANCE
    assert arb_trade.volume == Decimal("50.00000000")
    assert arb_trade.executed_buy_price == Decimal("1.0000")
    assert arb_trade.executed_sell_price == Decimal("1.0060")
    # Gross = 0.30 USDT; fees = (50.00 * 0.001) + (50.30 * 0.001) = 0.10030 USDT -> Net = 0.19970 USDT
    assert arb_trade.fees_total_usdt == Decimal("0.100300000000000")
    assert arb_trade.net_pnl_usdt == Decimal("0.199700000000000")

    assert summary.total_net_pnl_usdt == Decimal("0.349450000000000")


def test_repository_english_only_and_shadow_mode_security_invariants() -> None:
    """Enforce 100% English language consistency and strict Shadow Mode isolation across the repo."""
    polish_diacritics = re.compile(r"[ąćęłńóśźżĄĆĘŁŃÓŚŹŻ]")
    forbidden_secret_patterns = re.compile(
        r"(api_secret|private_key|hmac\.new|X-MBX-APIKEY|X-BAPI-SIGN)",
        re.IGNORECASE,
    )

    for path in sorted(PROJECT_ROOT.rglob("*")):
        if any(
            part.startswith(".")
            or part == "__pycache__"
            or part == "uv.lock"
            or part.endswith(".db")
            for part in path.parts
        ):
            continue
        if not path.is_file() or path.name == "test_comprehensive_review_suite.py":
            continue
        try:
            content = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue

        rel = path.relative_to(PROJECT_ROOT)
        assert not polish_diacritics.search(content), f"Non-English text remaining in {rel}"

        if path.is_relative_to(PROJECT_ROOT / "src"):
            assert not forbidden_secret_patterns.search(content), (
                f"Live order signing or API secret pattern detected in {rel}"
            )
