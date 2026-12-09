"""Tests for expanded spot pair compatibility, subscription batching, and sub-cent Decimal precision."""

import json
import time
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    ExchangeRulesRegistry,
    SymbolTradingRules,
    canonicalize_network_name,
)
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.services.ingestor import build_feeds, load_config

EXPECTED_NEW_PAIRS = {
    "BNB/USDT",
    "TRX/USDT",
    "APT/USDT",
    "DOT/USDT",
    "ATOM/USDT",
    "SEI/USDT",
    "STX/USDT",
    "AAVE/USDT",
    "PENDLE/USDT",
    "RENDER/USDT",
    "GALA/USDT",
    "JASMY/USDT",
    "FLOKI/USDT",
    "BONK/USDT",
    "PEPE/USDT",
}


def test_config_pairs_spot_compatibility_and_no_duplicates() -> None:
    """Ensure config pairs contain no duplicates and map to identical Binance/Bybit spot symbols."""
    config = load_config("config/config.yaml")
    pairs: list[str] = list(config["pairs"])

    assert len(pairs) == len(set(pairs)), "Duplicate pairs detected in config/config.yaml"
    assert EXPECTED_NEW_PAIRS.issubset(set(pairs))
    assert "POPCAT/USDT" not in pairs

    feeds = build_feeds(config)
    binance_feed = next(f for f in feeds if isinstance(f, BinanceFeed))
    bybit_feed = next(f for f in feeds if isinstance(f, BybitFeed))

    expected_binance_streams = len(pairs) * 2 if binance_feed._enable_realtime_bbo else len(pairs)
    assert len(binance_feed._streams) == expected_binance_streams
    assert len(bybit_feed._topics) == len(pairs)
    assert "bonkusdt@depth20@100ms" in binance_feed._streams
    assert "flokiusdt@depth20@100ms" in binance_feed._streams
    assert "pepeusdt@depth20@100ms" in binance_feed._streams
    assert "orderbook.50.BONKUSDT" in bybit_feed._topics
    assert "orderbook.50.FLOKIUSDT" in bybit_feed._topics
    assert "orderbook.50.PEPEUSDT" in bybit_feed._topics


@pytest.mark.asyncio
async def test_bybit_subscription_batches_and_binance_bookticker_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Bybit batches topics by 10 and Binance subscribes all bookTicker streams cleanly."""
    config = load_config("config/config.yaml")
    pairs: list[str] = list(config["pairs"])

    sent_bybit: list[dict[str, object]] = []

    class FakeWs:
        def __init__(self, sink: list[dict[str, object]]) -> None:
            self._sink = sink

        async def send(self, msg: str) -> None:
            self._sink.append(json.loads(msg))

        async def close(self) -> None:
            return None

    fake_bybit_ws = FakeWs(sent_bybit)
    bybit_feed = BybitFeed(pairs=pairs, topic_type="orderbook.50")
    monkeypatch.setattr(
        "arb_bot.adapters.exchanges.base_ws.websockets.connect",
        AsyncMock(return_value=fake_bybit_ws),
    )
    await bybit_feed.connect()
    await bybit_feed.disconnect()

    sub_msgs = [m for m in sent_bybit if m.get("op") == "subscribe"]
    assert [len(m["args"]) for m in sub_msgs] == [10, 10, 1]  # type: ignore[arg-type]

    sent_binance: list[dict[str, object]] = []
    fake_binance_ws = FakeWs(sent_binance)
    binance_feed = BinanceFeed(pairs=pairs, stream_type="bookTicker")
    monkeypatch.setattr(
        "arb_bot.adapters.exchanges.base_ws.websockets.connect",
        AsyncMock(return_value=fake_binance_ws),
    )
    await binance_feed.connect()
    await binance_feed.disconnect()

    assert binance_feed.build_ws_url().endswith("/solusdt@bookTicker")
    assert len(sent_binance) == 1
    assert sent_binance[0]["method"] == "SUBSCRIBE"
    assert len(sent_binance[0]["params"]) == len(pairs) - 1  # type: ignore[arg-type]


def test_subcent_bonk_redis_roundtrip_and_decimal_precision() -> None:
    """Verify 9-decimal sub-cent prices survive RedisBus serialization identically."""
    quote = Quote(
        exchange="bybit",
        symbol="BONK/USDT",
        bid_price=Decimal("0.000002026"),
        bid_volume=Decimal("15000000"),
        ask_price=Decimal("0.000002029"),
        ask_volume=Decimal("18500000"),
        timestamp_ms=1_730_000_000_000,
    )
    serialized_q = RedisBus.serialize_quote(quote)
    raw_q = json.loads(serialized_q)
    assert raw_q["bid_price"] == "0.000002026"
    assert raw_q["ask_price"] == "0.000002029"

    restored_q = RedisBus.deserialize_quote(serialized_q)
    assert restored_q == quote
    assert isinstance(restored_q.bid_price, Decimal)
    assert not isinstance(restored_q.bid_price, float)

    book = OrderBookSnapshot(
        exchange="bybit",
        symbol="BONK/USDT",
        bids=[(Decimal("0.000002026"), Decimal("15000000"))],
        asks=[(Decimal("0.000002029"), Decimal("18500000"))],
        timestamp_ms=1_730_000_000_000,
    )
    serialized_b = RedisBus.serialize_orderbook(book)
    restored_b = RedisBus.deserialize_orderbook(serialized_b)
    assert restored_b == book
    assert restored_b.bids[0][0] == Decimal("0.000002026")


@pytest.mark.asyncio
async def test_subcent_bonk_strategy_fill_and_paper_executor_end_to_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensure ArbitrageStrategy, L2 fill model, and PaperExecutor handle 9-decimal BONK/USDT."""
    now_ms = 1_730_000_000_000
    monkeypatch.setattr(time, "time", lambda: now_ms / 1000)

    state = MarketState()
    binance_quote = Quote(
        exchange="binance",
        symbol="BONK/USDT",
        bid_price=Decimal("0.00000201"),
        bid_volume=Decimal("50000000"),
        ask_price=Decimal("0.00000202"),
        ask_volume=Decimal("50000000"),
        timestamp_ms=now_ms,
    )
    bybit_quote = Quote(
        exchange="bybit",
        symbol="BONK/USDT",
        bid_price=Decimal("0.000002029"),
        bid_volume=Decimal("50000000"),
        ask_price=Decimal("0.000002031"),
        ask_volume=Decimal("50000000"),
        timestamp_ms=now_ms,
    )
    binance_book = OrderBookSnapshot(
        exchange="binance",
        symbol="BONK/USDT",
        bids=[(Decimal("0.00000201"), Decimal("50000000"))],
        asks=[(Decimal("0.00000202"), Decimal("50000000"))],
        timestamp_ms=now_ms,
    )
    bybit_book = OrderBookSnapshot(
        exchange="bybit",
        symbol="BONK/USDT",
        bids=[(Decimal("0.000002029"), Decimal("50000000"))],
        asks=[(Decimal("0.000002031"), Decimal("50000000"))],
        timestamp_ms=now_ms,
    )
    state.update_quote(binance_quote)
    state.update_quote(bybit_quote)
    state.update_orderbook(binance_book)
    state.update_orderbook(bybit_book)

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("25.0"),
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
    )
    signal = strategy.evaluate(state, "BONK/USDT", now_ms=now_ms)
    assert signal is not None
    assert signal.buy_exchange == "binance"
    assert signal.sell_exchange == "bybit"
    assert signal.buy_price == Decimal("0.00000202")
    assert signal.sell_price == Decimal("0.000002029")
    assert isinstance(signal.spread_net_pct, Decimal)
    assert isinstance(signal.estimated_profit_usdt, Decimal)
    assert signal.spread_net_pct > Decimal("0.20")
    assert signal.estimated_profit_usdt > Decimal("0")

    fill_model = RealOrderBookFillModel()
    sell_fill = fill_model.simulate_fill_from_book("sell", bybit_book, Decimal("12376237"))
    assert sell_fill.avg_price == Decimal("0.000002029")
    assert sell_fill.slippage_bps == Decimal("0.00")

    registry = ExchangeRulesRegistry()
    registry.update_symbol_rules(
        SymbolTradingRules(
            exchange="binance",
            symbol="BONK/USDT",
            tick_size=Decimal("0.00000001"),
            step_size=Decimal("1"),
            min_qty=Decimal("1"),
            min_notional=Decimal("1"),
        )
    )
    registry.update_symbol_rules(
        SymbolTradingRules(
            exchange="bybit",
            symbol="BONK/USDT",
            tick_size=Decimal("0.000000001"),
            step_size=Decimal("1"),
            min_qty=Decimal("1"),
            min_notional=Decimal("5"),
        )
    )

    executor = PaperExecutor(
        trade_size_usdt=Decimal("25.0"),
        initial_usdt_balance=Decimal("1000.0"),
        initial_crypto_balance=Decimal("0"),
        initial_crypto_value_usdt=Decimal("250.0"),
        taker_fees={"binance": Decimal("0.001"), "bybit": Decimal("0.001")},
        pairs=["BONK/USDT"],
        fill_model=fill_model,
        rules_registry=registry,
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("5"),
        fee_currency_mode="base_on_buy",
    )
    result = await executor.execute_arbitrage(
        signal,
        buy_quote=binance_quote,
        sell_quote=bybit_quote,
        buy_book=binance_book,
        sell_book=bybit_book,
        now_ms=now_ms,
    )
    assert result.success is True
    assert result.volume == Decimal("12376237")
    assert result.executed_buy_price == Decimal("0.00000202")
    assert result.executed_sell_price == Decimal("0.000002029")
    assert result.net_pnl_usdt > Decimal("0")
    assert isinstance(result.net_pnl_usdt, Decimal)
    assert not isinstance(result.net_pnl_usdt, float)


def test_dot_statemint_dotah_canonical_network_alias() -> None:
    """Verify Binance STATEMINT and Bybit DOTAH map to the same canonical Asset Hub chain."""
    assert canonicalize_network_name("STATEMINT") == "DOTAH"
    assert canonicalize_network_name("DOTAH") == "DOTAH"

    registry = ExchangeRulesRegistry()
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="binance",
            asset="DOT",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(
                CoinNetworkInfo(network="DOT", deposit_enabled=False, withdraw_enabled=False),
                CoinNetworkInfo(network="STATEMINT", deposit_enabled=True, withdraw_enabled=True),
            ),
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="DOT",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(
                CoinNetworkInfo(network="DOT", deposit_enabled=False, withdraw_enabled=False),
                CoinNetworkInfo(network="DOTAH", deposit_enabled=True, withdraw_enabled=True),
            ),
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="binance",
            asset="USDT",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(CoinNetworkInfo(network="TRC20", deposit_enabled=True, withdraw_enabled=True),),
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="USDT",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(CoinNetworkInfo(network="TRX", deposit_enabled=True, withdraw_enabled=True),),
        )
    )

    transfer_check = registry.is_pair_transferable(
        pair="DOT/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        require_known_wallets=True,
    )
    assert transfer_check.allowed is True
    assert transfer_check.reason is None
