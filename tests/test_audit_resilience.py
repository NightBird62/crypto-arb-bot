"""Unit tests verifying static-audit resilience, memory bounds, and cross-platform fixes."""

import asyncio
from collections.abc import AsyncIterator
from decimal import Decimal
import json
import signal
from typing import Any
from unittest.mock import AsyncMock

import pytest

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed, MAX_L2_CACHE_LEVELS
from arb_bot.core.interfaces import ExchangeFeed
from arb_bot.core.market_state import MAX_L2_UPDATE_WINDOW_SAMPLES, MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote
from arb_bot.services.ingestor import _pump_feed, run_ingestor


def test_binance_parse_message_handles_malformed_and_non_finite_payloads() -> None:
    feed = BinanceFeed(pairs=["SOL/USDT"], stream_type="depth20")

    bad_messages: list[str | bytes] = [
        b"\xff\xfe",
        "not-json",
        "null",
        "[]",
        "123",
        json.dumps({"s": "SOLUSDT", "b": "100.0", "a": "101.0"}),  # missing B, A
        json.dumps({"s": "SOLUSDT", "b": "NaN", "B": "1", "a": "101", "A": "1"}),
        json.dumps({"s": "SOLUSDT", "b": "100", "B": "Infinity", "a": "101", "A": "1"}),
        json.dumps({"s": "SOLUSDT", "b": "bad", "B": "1", "a": "101", "A": "1"}),
        json.dumps({"s": "SOLUSDT", "bids": [["bad", "1"]], "asks": [["101", "NaN"]]}),
    ]
    for raw in bad_messages:
        assert feed.parse_message(raw) is None

    # Valid message with non-numeric server timestamp still parses with local timestamp
    ok_msg = json.dumps({
        "s": "SOLUSDT",
        "b": "100.0",
        "B": "5.0",
        "a": "100.5",
        "A": "6.0",
        "E": "not-an-int",
    })
    quote = feed.parse_message(ok_msg)
    assert quote is not None
    assert quote.bid_price == Decimal("100.0")
    assert quote.ask_price == Decimal("100.5")


def test_bybit_parse_message_handles_malformed_and_atomic_snapshot() -> None:
    feed = BybitFeed(pairs=["SOL/USDT"], topic_type="orderbook.50")

    bad_messages: list[str | bytes] = [
        b"\xff\xfe",
        "{broken",
        "null",
        "[]",
        json.dumps({
            "topic": "orderbook.50.SOLUSDT",
            "type": "snapshot",
            "ts": "bad-ts",
            "data": {"s": "SOLUSDT", "b": [["NaN", "1"]], "a": [["Infinity", "1"]], "u": 1},
        }),
    ]
    for raw in bad_messages:
        assert feed.parse_message(raw) is None

    # Malformed snapshot must NOT mark _has_snapshot as initialized
    assert "SOLUSDT" not in feed._has_snapshot


def test_bybit_l2_book_prunes_drifting_out_of_band_levels() -> None:
    feed = BybitFeed(pairs=["SOL/USDT"], topic_type="orderbook.50")
    init_snap = json.dumps({
        "topic": "orderbook.50.SOLUSDT",
        "type": "snapshot",
        "ts": 1_700_000_000_000,
        "data": {
            "s": "SOLUSDT",
            "b": [[f"{150 - i * 0.01:.2f}", "10.0"] for i in range(1, 51)],
            "a": [[f"{150 + i * 0.01:.2f}", "10.0"] for i in range(1, 51)],
            "u": 1,
        },
    })
    assert feed.parse_message(init_snap) is not None

    for i in range(1, 600):
        delta = json.dumps({
            "topic": "orderbook.50.SOLUSDT",
            "type": "delta",
            "ts": 1_700_000_000_000 + i,
            "data": {
                "s": "SOLUSDT",
                "b": [[f"{149.99 - i * 0.0001:.4f}", "1.0"]],
                "a": [[f"{150.01 + i * 0.0001:.4f}", "1.0"]],
                "u": i + 1,
            },
        })
        feed.parse_message(delta)

    assert len(feed._l2_books["SOLUSDT"]["bids"]) <= MAX_L2_CACHE_LEVELS
    assert len(feed._l2_books["SOLUSDT"]["asks"]) <= MAX_L2_CACHE_LEVELS


def test_redis_bus_rejects_non_finite_decimals() -> None:
    nan_quote_json = json.dumps({
        "exchange": "binance",
        "symbol": "SOL/USDT",
        "bid_price": "NaN",
        "bid_volume": "10",
        "ask_price": "101",
        "ask_volume": "10",
        "timestamp_ms": 1_700_000_000_000,
    })
    with pytest.raises(ValueError):
        RedisBus.deserialize_quote(nan_quote_json)

    inf_book_json = json.dumps({
        "exchange": "binance",
        "symbol": "SOL/USDT",
        "bids": [["Infinity", "1"]],
        "asks": [["101", "1"]],
        "timestamp_ms": 1_700_000_000_000,
    })
    with pytest.raises(ValueError):
        RedisBus.deserialize_orderbook(inf_book_json)


async def test_redis_bus_subscribe_skips_poison_pill_entry() -> None:
    valid_quote = Quote(
        exchange="binance",
        symbol="SOL/USDT",
        bid_price=Decimal("100.0"),
        bid_volume=Decimal("5.0"),
        ask_price=Decimal("100.5"),
        ask_volume=Decimal("5.0"),
        timestamp_ms=1_700_000_000_000,
    )
    fake_client = AsyncMock()
    fake_client.xread = AsyncMock(
        side_effect=[
            [
                (
                    "market:quotes",
                    [
                        ("1-0", {"quote": "{invalid-json"}),
                        ("2-0", {"quote": RedisBus.serialize_quote(valid_quote)}),
                    ],
                )
            ]
        ]
    )
    bus = RedisBus(client=fake_client)
    sub = bus.subscribe_market_events(start_id="0-0")
    quote, book = await anext(sub)
    await sub.aclose()

    assert quote == valid_quote
    assert book is None


async def test_ingestor_pump_survives_redis_error_and_applies_backpressure() -> None:
    quotes = [
        Quote(
            exchange="binance",
            symbol="SOL/USDT",
            bid_price=Decimal("100") + Decimal(i),
            bid_volume=Decimal("10"),
            ask_price=Decimal("101") + Decimal(i),
            ask_volume=Decimal("10"),
            timestamp_ms=1_700_000_000_000 + i,
        )
        for i in range(6)
    ]

    class _DummyFeed(ExchangeFeed):
        async def connect(self) -> None:
            return None

        async def disconnect(self) -> None:
            return None

        async def stream_quotes(self) -> AsyncIterator[Quote]:
            for q in quotes:
                yield q
                await asyncio.sleep(0)

    published: list[Quote] = []
    call_idx = 0

    class _FlakyBus:
        async def publish_quote(self, quote: Quote, *, orderbook: Any = None) -> None:
            nonlocal call_idx
            call_idx += 1
            if call_idx == 1:
                raise ConnectionError("transient redis drop")
            published.append(quote)

    stop_event = asyncio.Event()
    await _pump_feed(
        _DummyFeed(),
        _FlakyBus(),  # type: ignore[arg-type]
        stop_event,
        publish_queue_maxsize=2,
    )
    assert len(published) >= 1
    assert published[-1] == quotes[-1]


def test_market_state_l2_update_window_is_bounded_under_burst() -> None:
    state = MarketState(update_rate_window_ms=5_000)
    ob = OrderBookSnapshot(
        exchange="bybit",
        symbol="SOL/USDT",
        bids=[(Decimal("100"), Decimal("10"))],
        asks=[(Decimal("101"), Decimal("10"))],
        timestamp_ms=1_700_000_000_000,
    )
    for i in range(MAX_L2_UPDATE_WINDOW_SAMPLES + 5_000):
        state.update_orderbook(ob, received_at_ms=1_700_000_000_000 + (i % 4_999))

    assert len(state._l2_update_timestamps_ms["SOL/USDT"]) == MAX_L2_UPDATE_WINDOW_SAMPLES


async def test_ingestor_registers_windows_signal_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    registered: dict[signal.Signals, Any] = {}

    def _raise_not_implemented(*_args: Any, **_kwargs: Any) -> None:
        raise NotImplementedError

    def _fake_signal(sig: signal.Signals, handler: Any) -> Any:
        registered[sig] = handler
        return None

    class _InstantFeed(ExchangeFeed):
        async def connect(self) -> None:
            return None

        async def disconnect(self) -> None:
            return None

        async def stream_quotes(self) -> AsyncIterator[Quote]:
            await asyncio.sleep(0.01)
            # Trigger the registered Windows fallback handler to verify graceful shutdown
            registered[signal.SIGINT](signal.SIGINT, None)
            if False:
                yield  # pragma: no cover

    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "add_signal_handler", _raise_not_implemented)
    monkeypatch.setattr(signal, "signal", _fake_signal)
    monkeypatch.setattr(
        "arb_bot.services.ingestor.build_feeds",
        lambda _cfg: [_InstantFeed()],
    )

    class _NoopBus:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        async def close(self) -> None:
            return None

    monkeypatch.setattr("arb_bot.services.ingestor.RedisBus", _NoopBus)

    await run_ingestor(
        {"exchanges": ["binance"], "pairs": ["SOL/USDT"], "simulation": {"rest_metadata_sync": False}}
    )
    assert signal.SIGINT in registered
    assert signal.SIGTERM in registered
