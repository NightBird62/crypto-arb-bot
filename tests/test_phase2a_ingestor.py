"""Unit tests for Phase 2A: RedisBus, BinanceFeed, BybitFeed, and Ingestor."""

from decimal import Decimal
import json
import time
from unittest.mock import AsyncMock

import pytest

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.core.models import Quote
from arb_bot.services.ingestor import build_feeds, load_config


def _sample_quote() -> Quote:
    return Quote(
        exchange="binance",
        symbol="SOL/USDT",
        bid_price=Decimal("142.12345678"),
        bid_volume=Decimal("15.5000"),
        ask_price=Decimal("142.23456789"),
        ask_volume=Decimal("8.2500"),
        timestamp_ms=1730000000000,
    )


def test_redis_bus_serialization_roundtrip_preserves_decimal() -> None:
    quote = _sample_quote()
    serialized = RedisBus.serialize_quote(quote)
    raw = json.loads(serialized)

    assert isinstance(raw["bid_price"], str)
    assert isinstance(raw["bid_volume"], str)
    assert isinstance(raw["ask_price"], str)
    assert isinstance(raw["ask_volume"], str)
    assert raw["bid_price"] == "142.12345678"

    restored = RedisBus.deserialize_quote(serialized)
    assert restored == quote
    assert isinstance(restored.bid_price, Decimal)
    assert isinstance(restored.ask_volume, Decimal)


@pytest.mark.asyncio
async def test_redis_bus_publish_and_subscribe() -> None:
    quote = _sample_quote()
    mock_client = AsyncMock()
    mock_client.xread.side_effect = [
        [("market:quotes", [("1730000000000-0", {"quote": RedisBus.serialize_quote(quote)})])],
    ]

    bus = RedisBus(client=mock_client)
    await bus.publish_quote(quote)

    mock_client.xadd.assert_awaited_once_with(
        name="market:quotes",
        fields={"quote": RedisBus.serialize_quote(quote)},
        maxlen=10000,
        approximate=True,
    )

    stream = bus.subscribe_quotes()
    received = await anext(stream)
    assert received == quote
    await stream.aclose()


def test_binance_feed_url_and_parse_message() -> None:
    feed = BinanceFeed(pairs=["SOL/USDT", "LINK/USDT"])
    assert feed.build_ws_url() == "wss://stream.binance.com:9443/ws/solusdt@bookTicker"

    ack_msg = json.dumps({"result": None, "id": 1})
    assert feed.parse_message(ack_msg) is None

    ticker_msg = json.dumps(
        {
            "u": 400900217,
            "s": "SOLUSDT",
            "b": "145.1200",
            "B": "12.50",
            "a": "145.1800",
            "A": "9.75",
        }
    )
    quote = feed.parse_message(ticker_msg)
    assert quote is not None
    assert quote.exchange == "binance"
    assert quote.symbol == "SOL/USDT"
    assert quote.bid_price == Decimal("145.1200")
    assert quote.bid_volume == Decimal("12.50")
    assert quote.ask_price == Decimal("145.1800")
    assert quote.ask_volume == Decimal("9.75")


def test_bybit_feed_snapshot_and_delta_parsing() -> None:
    feed = BybitFeed(pairs=["SOL/USDT", "ARB/USDT"])

    assert feed.parse_message(json.dumps({"op": "pong", "ret_msg": "pong"})) is None

    snapshot_msg = json.dumps(
        {
            "topic": "orderbook.1.SOLUSDT",
            "type": "snapshot",
            "ts": 1730000000123,
            "data": {
                "s": "SOLUSDT",
                "b": [["145.10", "20.0"]],
                "a": [["145.20", "15.0"]],
            },
        }
    )
    quote1 = feed.parse_message(snapshot_msg)
    assert quote1 is not None
    assert quote1.exchange == "bybit"
    assert quote1.symbol == "SOL/USDT"
    assert quote1.bid_price == Decimal("145.10")
    assert quote1.ask_price == Decimal("145.20")
    assert quote1.timestamp_ms == 1730000000123

    # Delta updating only bid should retain previous ask
    delta_msg = json.dumps(
        {
            "topic": "orderbook.1.SOLUSDT",
            "type": "delta",
            "ts": 1730000000456,
            "data": {
                "s": "SOLUSDT",
                "b": [["145.15", "18.5"]],
                "a": [],
            },
        }
    )
    quote2 = feed.parse_message(delta_msg)
    assert quote2 is not None
    assert quote2.bid_price == Decimal("145.15")
    assert quote2.bid_volume == Decimal("18.5")
    assert quote2.ask_price == Decimal("145.20")
    assert quote2.ask_volume == Decimal("15.0")


def test_ingestor_config_and_feed_builder() -> None:
    config = load_config("config/config.yaml")
    feeds = build_feeds(config)
    assert len(feeds) == 2
    assert isinstance(feeds[0], BinanceFeed)
    assert isinstance(feeds[1], BybitFeed)


def test_bybit_feed_defaults_to_orderbook1_and_parses_tickers_snapshot() -> None:
    feed = BybitFeed(pairs=["SOL/USDT", "ARB/USDT"])
    assert feed._topics == ["orderbook.1.SOLUSDT", "orderbook.1.ARBUSDT"]

    assert feed.parse_message(json.dumps({"op": "subscribe", "success": True})) is None

    ticker_msg = json.dumps(
        {
            "topic": "tickers.ARBUSDT",
            "type": "snapshot",
            "ts": 1730000000789,
            "data": {
                "symbol": "ARBUSDT",
                "lastPrice": "0.8500",
                "bid1Price": "0.8495",
                "bid1Size": "1200.50",
                "ask1Price": "0.8505",
                "ask1Size": "950.25",
            },
        }
    )
    quote = feed.parse_message(ticker_msg)
    assert quote is not None
    assert quote.exchange == "bybit"
    assert quote.symbol == "ARB/USDT"
    assert quote.bid_price == Decimal("0.8495")
    assert quote.bid_volume == Decimal("1200.50")
    assert quote.ask_price == Decimal("0.8505")
    assert quote.ask_volume == Decimal("950.25")


def test_bybit_feed_orderbook_delta_zero_deletion_and_replacement() -> None:
    feed = BybitFeed(pairs=["LINK/USDT"], topic_type="orderbook.1")
    snap = json.dumps(
        {
            "topic": "orderbook.1.LINKUSDT",
            "type": "snapshot",
            "ts": 1730000000100,
            "data": {
                "s": "LINKUSDT",
                "b": [["18.10", "50.0"]],
                "a": [["18.12", "40.0"]],
            },
        }
    )
    assert feed.parse_message(snap) is not None

    delta = json.dumps(
        {
            "topic": "orderbook.1.LINKUSDT",
            "type": "delta",
            "ts": 1730000000200,
            "data": {
                "s": "LINKUSDT",
                "b": [["18.08", "60.0"], ["18.10", "0"]],
                "a": [],
            },
        }
    )
    quote = feed.parse_message(delta)
    assert quote is not None
    assert quote.bid_price == Decimal("18.08")
    assert quote.bid_volume == Decimal("60.0")
    assert quote.ask_price == Decimal("18.12")


@pytest.mark.asyncio
async def test_bybit_feed_stream_uses_local_timestamp_and_refreshes_quiet_bbo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stale_server_ts = 1_700_000_000_000
    ticker_payload = json.dumps(
        {
            "topic": "tickers.SOLUSDT",
            "type": "snapshot",
            "ts": stale_server_ts,
            "data": {
                "symbol": "SOLUSDT",
                "bid1Price": "145.10",
                "bid1Size": "20.0",
                "ask1Price": "145.20",
                "ask1Size": "15.0",
            },
        }
    )

    class FakeWebSocket:
        def __init__(self) -> None:
            self._calls = 0
            self.sent: list[str] = []

        async def send(self, msg: str) -> None:
            self.sent.append(msg)

        async def close(self) -> None:
            return None

        async def recv(self) -> str:
            self._calls += 1
            if self._calls == 1:
                return ticker_payload
            raise TimeoutError()

    fake_ws = FakeWebSocket()
    feed = BybitFeed(pairs=["SOL/USDT"], quote_refresh_interval_ms=10)
    monkeypatch.setattr(
        "arb_bot.adapters.exchanges.bybit.websockets.connect",
        AsyncMock(return_value=fake_ws),
    )

    before_ms = time.time_ns() // 1_000_000
    stream = feed.stream_quotes()
    first = await anext(stream)
    second = await anext(stream)
    await feed.disconnect()
    await stream.aclose()

    assert first.timestamp_ms >= before_ms
    assert first.timestamp_ms != stale_server_ts
    assert second.symbol == "SOL/USDT"
    assert second.bid_price == Decimal("145.10")
    assert second.timestamp_ms >= first.timestamp_ms


@pytest.mark.asyncio
async def test_redis_bus_fetch_latest_quotes() -> None:
    q_binance = _sample_quote()
    q_bybit = Quote(
        exchange="bybit",
        symbol="SOL/USDT",
        bid_price=Decimal("142.30"),
        bid_volume=Decimal("10.0"),
        ask_price=Decimal("142.40"),
        ask_volume=Decimal("10.0"),
        timestamp_ms=1730000000500,
    )
    mock_client = AsyncMock()
    mock_client.xrevrange.return_value = [
        ("1730000000500-0", {"quote": RedisBus.serialize_quote(q_bybit)}),
        ("1730000000000-0", {"quote": RedisBus.serialize_quote(q_binance)}),
    ]

    bus = RedisBus(client=mock_client)
    quotes, latest_id = await bus.fetch_latest_quotes(count=100)

    assert latest_id == "1730000000500-0"
    assert quotes == [q_binance, q_bybit]
