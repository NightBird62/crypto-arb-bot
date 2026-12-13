"""Tests for lazy paper crypto inventory seeding, rejection telemetry, and WS adapter edge cases."""

import asyncio
import json
from decimal import Decimal

import pytest

from arb_bot.adapters.config_loader import load_app_config
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    ExchangeRulesRegistry,
)
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import OrderBookSnapshot, Quote
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ExchangeId
from arb_bot.services.telemetry_sync import TelemetrySyncService


def test_lazy_crypto_seeding_from_quote_with_zero_initial_balance() -> None:
    executor = PaperExecutor(
        initial_usdt_balance=Decimal("1000"),
        initial_crypto_balance=Decimal("0"),
        initial_crypto_value_usdt=Decimal("500"),
        exchanges=(ExchangeId.BINANCE, ExchangeId.BYBIT),
        pairs=("SOL/USDT",),
    )
    snap_before = executor.get_balances_snapshot()
    assert snap_before.get_balance(ExchangeId.BINANCE, "SOL") == Decimal("0")
    assert snap_before.get_balance(ExchangeId.BYBIT, "SOL") == Decimal("0")

    q = Quote(
        exchange=ExchangeId.BINANCE,
        symbol="SOL/USDT",
        bid_price=Decimal("99.90"),
        bid_volume=Decimal("10"),
        ask_price=Decimal("100.10"),
        ask_volume=Decimal("10"),
        timestamp_ms=1_700_000_000_000,
    )
    seeded = executor.seed_pair_from_quote(q)
    assert seeded is True
    # Subsequent call is a no-op
    assert executor.seed_pair_from_quote(q) is False

    snap_after = executor.get_balances_snapshot()
    # 500 USDT total crypto budget / (1 pair * 2 exchanges) = 250 USDT per slot -> 2.5 SOL each
    assert snap_after.get_balance(ExchangeId.BINANCE, "SOL") == Decimal("2.50000000")
    assert snap_after.get_balance(ExchangeId.BYBIT, "SOL") == Decimal("2.50000000")

    ms = MarketState()
    ms.update_quote(q)
    val = executor.compute_portfolio_valuation(ms, now_ms=1_700_000_000_100)
    assert val.initial_equity_usdt == Decimal("2500.00000000")
    assert val.total_equity_usdt == Decimal("2500.00000000")


def test_config_total_crypto_budget_seeding_42_slots_equals_5500_usdt() -> None:
    cfg = load_app_config("config/config.yaml")
    assert len(cfg.pairs) == 21
    assert len(cfg.exchanges) == 2
    assert cfg.paper.initial_crypto_value_usdt == Decimal("3500.0")
    assert cfg.simulation.require_open_transfers is True

    executor = PaperExecutor.from_config(cfg)
    ms = MarketState()
    now_ms = 1_700_000_000_000
    for pair in cfg.pairs:
        q = Quote(
            exchange=ExchangeId.BINANCE,
            symbol=pair,
            bid_price=Decimal("9.99"),
            bid_volume=Decimal("100"),
            ask_price=Decimal("10.01"),
            ask_volume=Decimal("100"),
            timestamp_ms=now_ms,
        )
        ms.update_quote(q)
        executor.seed_pair_from_quote(q)

    # 3500 / 42 = 83.33333333... USDT per slot; at price 10.00 -> 8.33333333 units per slot
    assert executor.get_balance(ExchangeId.BINANCE, "SOL") == Decimal("8.33333333")
    assert executor.get_balance(ExchangeId.BYBIT, "SOL") == Decimal("8.33333333")

    val = executor.compute_portfolio_valuation(ms, now_ms=now_ms + 100)
    # 2000 USDT + 42 * 83.3333333 = 5499.99999860 (within 0.01 USDT of 5500 due to 8-dec truncation)
    assert Decimal("5499.99") <= val.initial_equity_usdt <= Decimal("5500.00")
    assert val.total_equity_usdt == val.initial_equity_usdt


def test_strategy_blocks_suspended_rune_and_allows_bybit_public_metadata_fallback() -> None:
    """Suspended RUNE is blocked with WALLET_SUSPENDED while Bybit public metadata fallback allows healthy pairs."""
    binance_payload = {
        "code": "000000",
        "data": [
            {
                "coin": "RUNE",
                "depositAllEnable": False,
                "withdrawAllEnable": False,
                "networkList": [
                    {
                        "network": "RUNE",
                        "depositEnable": False,
                        "withdrawEnable": False,
                        "withdrawFee": "0.1",
                        "withdrawMin": "0.2",
                        "minConfirm": 1,
                    }
                ],
            },
            {
                "coin": "SOL",
                "depositAllEnable": True,
                "withdrawAllEnable": True,
                "networkList": [
                    {
                        "network": "SOL",
                        "depositEnable": True,
                        "withdrawEnable": True,
                        "withdrawFee": "0.01",
                        "withdrawMin": "0.02",
                        "minConfirm": 1,
                    }
                ],
            },
            {
                "coin": "USDT",
                "depositAllEnable": True,
                "withdrawAllEnable": True,
                "networkList": [
                    {
                        "network": "SOL",
                        "depositEnable": True,
                        "withdrawEnable": True,
                        "withdrawFee": "1.0",
                        "withdrawMin": "2.0",
                        "minConfirm": 1,
                    }
                ],
            },
        ],
    }
    # Bybit public endpoint omits withdrawSwitch completely; RUNE depositSwitch is "0", SOL/USDT are "1"
    bybit_rune_payload = {
        "retCode": 0,
        "result": {
            "configList": [
                {"coin": "RUNE", "chain": "RUNE", "depositSwitch": "0", "blockConfirmNumber": 10}
            ]
        },
    }
    bybit_sol_payload = {
        "retCode": 0,
        "result": {
            "configList": [
                {"coin": "SOL", "chain": "SOL", "depositSwitch": "1", "blockConfirmNumber": 200}
            ]
        },
    }
    bybit_usdt_payload = {
        "retCode": 0,
        "result": {
            "configList": [
                {"coin": "USDT", "chain": "SOL", "depositSwitch": "1", "blockConfirmNumber": 200}
            ]
        },
    }

    now_ms = 1_700_000_000_000
    registry = ExchangeRulesRegistry(
        assume_withdraw_matches_deposit_when_unknown=True,
        block_on_suspended_transfers=True,
    )
    for rule in PublicExchangeRestClient.parse_binance_wallet_list(
        binance_payload, ("RUNE", "SOL", "USDT"), updated_at_ms=now_ms
    ):
        registry.update_wallet_rules(rule)
    for coin, payload in (
        ("RUNE", bybit_rune_payload),
        ("SOL", bybit_sol_payload),
        ("USDT", bybit_usdt_payload),
    ):
        parsed = PublicExchangeRestClient.parse_bybit_deposit_allowed(
            payload, coin, updated_at_ms=now_ms
        )
        assert parsed is not None
        assert parsed.withdraw_status_known is False
        registry.update_wallet_rules(parsed)

    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.02"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("25"),
        default_taker_fee=Decimal("0.001"),
        rules_registry=registry,
        require_open_transfers=True,
        require_known_wallets=True,
    )

    ms = MarketState()
    # RUNE/USDT with ~0.55% gross spread on binance -> bybit MUST be blocked with WALLET_SUSPENDED
    ms.update_quote(
        Quote(
            exchange=ExchangeId.BINANCE,
            symbol="RUNE/USDT",
            bid_price=Decimal("0.5700"),
            bid_volume=Decimal("500"),
            ask_price=Decimal("0.5710"),
            ask_volume=Decimal("500"),
            timestamp_ms=now_ms,
        )
    )
    ms.update_quote(
        Quote(
            exchange=ExchangeId.BYBIT,
            symbol="RUNE/USDT",
            bid_price=Decimal("0.5742"),
            bid_volume=Decimal("500"),
            ask_price=Decimal("0.5750"),
            ask_volume=Decimal("500"),
            timestamp_ms=now_ms,
        )
    )
    assert strategy.evaluate(ms, "RUNE/USDT", now_ms=now_ms) is None
    counts = strategy.get_rejection_counts(reset=True)
    assert counts.get("WALLET_SUSPENDED", 0) == 1
    assert counts.get("WALLET_NOT_SYNCED", 0) == 0

    # SOL/USDT healthy route on binance -> bybit MUST NOT be rejected as WALLET_NOT_SYNCED
    ms.update_quote(
        Quote(
            exchange=ExchangeId.BINANCE,
            symbol="SOL/USDT",
            bid_price=Decimal("99.90"),
            bid_volume=Decimal("20"),
            ask_price=Decimal("100.00"),
            ask_volume=Decimal("20"),
            timestamp_ms=now_ms,
        )
    )
    ms.update_quote(
        Quote(
            exchange=ExchangeId.BYBIT,
            symbol="SOL/USDT",
            bid_price=Decimal("100.50"),
            bid_volume=Decimal("20"),
            ask_price=Decimal("100.60"),
            ask_volume=Decimal("20"),
            timestamp_ms=now_ms,
        )
    )
    sol_signal = strategy.evaluate(ms, "SOL/USDT", now_ms=now_ms)
    assert sol_signal is not None
    assert sol_signal.pair == "SOL/USDT"
    assert sol_signal.buy_exchange is ExchangeId.BINANCE
    assert sol_signal.sell_exchange is ExchangeId.BYBIT


@pytest.mark.asyncio
async def test_telemetry_sync_logs_wallet_metadata_and_suspended_assets() -> None:
    from loguru import logger

    class _WalletBus(MessageBus):
        supports_live_wallet_metadata = True

        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$"):  # type: ignore[override]
            if False:
                yield  # pragma: no cover

        async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
            return [
                CoinTransferRules(
                    exchange=ExchangeId.BINANCE,
                    asset="RUNE",
                    deposit_enabled=False,
                    withdraw_enabled=False,
                    networks=(
                        CoinNetworkInfo(network="RUNE", deposit_enabled=False, withdraw_enabled=False),
                    ),
                ),
            ]

    messages: list[str] = []
    sink_id = logger.add(lambda msg: messages.append(str(msg)), level="INFO")
    try:
        registry = ExchangeRulesRegistry()
        sync = TelemetrySyncService(
            bus=_WalletBus(),
            market_state=MarketState(),
            latency_model=None,
            rules_registry=registry,
        )
        await sync.sync(now_ms=1_700_000_000_000, force=True)
    finally:
        logger.remove(sink_id)

    assert any("Synced exchange metadata from bus" in m and "RUNE" in m for m in messages)


def test_strategy_rejection_counters_track_reasons_and_reset() -> None:
    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.10"),
        max_quote_age_ms=2000,
        max_quote_skew_ms=200,
        trade_size_usdt=Decimal("25"),
        default_taker_fee=Decimal("0.001"),
    )
    ms = MarketState()
    now_ms = 1_700_000_000_000

    # 1. Missing pair quotes
    assert strategy.has_potential_spread(ms, "SOL/USDT", now_ms=now_ms) is False

    # 2. No positive spread
    ms.update_quote(
        Quote(
            exchange=ExchangeId.BINANCE,
            symbol="SOL/USDT",
            bid_price=Decimal("100.0"),
            bid_volume=Decimal("10"),
            ask_price=Decimal("100.1"),
            ask_volume=Decimal("10"),
            timestamp_ms=now_ms,
        )
    )
    ms.update_quote(
        Quote(
            exchange=ExchangeId.BYBIT,
            symbol="SOL/USDT",
            bid_price=Decimal("100.0"),
            bid_volume=Decimal("10"),
            ask_price=Decimal("100.2"),
            ask_volume=Decimal("10"),
            timestamp_ms=now_ms,
        )
    )
    assert strategy.has_potential_spread(ms, "SOL/USDT", now_ms=now_ms) is False

    # 3. Quote skew rejection
    ms.update_quote(
        Quote(
            exchange=ExchangeId.BYBIT,
            symbol="SOL/USDT",
            bid_price=Decimal("101.0"),
            bid_volume=Decimal("10"),
            ask_price=Decimal("101.1"),
            ask_volume=Decimal("10"),
            timestamp_ms=now_ms - 500,
        )
    )
    assert strategy.evaluate(ms, "SOL/USDT", now_ms=now_ms) is None

    # 4. Spread below hurdle
    ms.update_quote(
        Quote(
            exchange=ExchangeId.BYBIT,
            symbol="SOL/USDT",
            bid_price=Decimal("100.15"),
            bid_volume=Decimal("10"),
            ask_price=Decimal("100.20"),
            ask_volume=Decimal("10"),
            timestamp_ms=now_ms,
        )
    )
    assert strategy.evaluate(ms, "SOL/USDT", now_ms=now_ms) is None

    counts = strategy.get_rejection_counts(reset=True)
    assert counts["missing_pair_quotes"] == 1
    assert counts["no_positive_spread"] == 1
    assert counts["quote_skew"] == 1
    assert counts["spread_below_hurdle"] == 1
    assert strategy.get_rejection_counts() == {}


def test_binance_delayed_depth20_does_not_overwrite_newer_bbo() -> None:
    feed = BinanceFeed(pairs=["SOL/USDT"], stream_type="depth20", enable_realtime_bbo=True)
    # Newer @bookTicker frame arrives first (u=200)
    bbo_frame = json.dumps(
        {
            "stream": "solusdt@bookTicker",
            "data": {
                "u": 200,
                "s": "SOLUSDT",
                "b": "100.50",
                "B": "5.0",
                "a": "100.60",
                "A": "5.0",
                "E": 1_700_000_000_200,
            },
        }
    )
    parsed_bbo = feed._parse_frame(bbo_frame)
    assert parsed_bbo.quote is not None
    feed._last_quotes["SOL/USDT"] = parsed_bbo.quote

    # Delayed @depth20 frame arrives (lastUpdateId=150 < 200) with older/stale top of book
    depth_frame = json.dumps(
        {
            "stream": "solusdt@depth20@100ms",
            "data": {
                "lastUpdateId": 150,
                "E": 1_700_000_000_100,
                "bids": [["100.10", "10.0"], ["100.00", "20.0"]],
                "asks": [["100.20", "10.0"], ["100.80", "20.0"]],
            },
        }
    )
    parsed_depth = feed._parse_frame(depth_frame)
    assert parsed_depth.quote is not None
    # Must preserve the newer BBO prices, not revert to 100.10 / 100.20
    assert parsed_depth.quote.bid_price == Decimal("100.50")
    assert parsed_depth.quote.ask_price == Decimal("100.60")
    book: OrderBookSnapshot | None = feed._last_orderbooks.get("SOL/USDT")
    assert book is not None
    assert book.bids[0] == (Decimal("100.50"), Decimal("5.0"))
    assert book.asks[0] == (Decimal("100.60"), Decimal("5.0"))


@pytest.mark.asyncio
async def test_bybit_sequence_gap_triggers_per_symbol_resync_without_full_disconnect() -> None:
    feed = BybitFeed(pairs=["SOL/USDT"], topic_type="orderbook.50")

    class FakeWs:
        def __init__(self) -> None:
            self.sent: list[dict[str, object]] = []

        async def send(self, payload: str) -> None:
            self.sent.append(json.loads(payload))

    fake_ws = FakeWs()
    feed._ws = fake_ws  # type: ignore[assignment]
    feed._healthy = True

    # Initial snapshot u=10
    snap_msg = json.dumps(
        {
            "topic": "orderbook.50.SOLUSDT",
            "type": "snapshot",
            "ts": 1_700_000_000_000,
            "data": {"s": "SOLUSDT", "b": [["100.0", "5.0"]], "a": [["100.1", "5.0"]], "u": 10},
        }
    )
    parsed_snap = feed._parse_frame(snap_msg)
    assert parsed_snap.quote is not None

    # Gap delta u=15 (expected 11)
    gap_msg = json.dumps(
        {
            "topic": "orderbook.50.SOLUSDT",
            "type": "delta",
            "ts": 1_700_000_000_100,
            "data": {"s": "SOLUSDT", "b": [["100.0", "6.0"]], "a": [], "u": 15},
        }
    )
    parsed_gap = feed._parse_frame(gap_msg)
    assert parsed_gap.reconnect_reason is None
    assert feed._healthy is True

    await asyncio.sleep(0)
    assert len(fake_ws.sent) == 2
    assert fake_ws.sent[0] == {"op": "unsubscribe", "args": ["orderbook.50.SOLUSDT"]}
    assert fake_ws.sent[1] == {"op": "subscribe", "args": ["orderbook.50.SOLUSDT"]}
