"""Unit tests for Phase 2A: RedisBus, BinanceFeed, BybitFeed, and Ingestor."""

from decimal import Decimal
import json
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
