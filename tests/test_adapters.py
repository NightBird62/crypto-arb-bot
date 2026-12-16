"""Adapter tests: Binance/Bybit WS feeds, REST metadata/prober, RedisBus, and SqliteRepository."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from arb_bot.adapters.bus.redis_bus import (
    RedisBus,
    deserialize_symbol_rules,
    deserialize_telemetry,
    deserialize_wallet_rules,
    serialize_symbol_rules,
    serialize_telemetry,
    serialize_wallet_rules,
)
from arb_bot.adapters.exchanges._http_common import (
    ExchangeHttpBackoffGate,
    ExchangeQuarantinedError,
    loads_decimal,
)
from arb_bot.adapters.exchanges.binance import BinanceFeed
from arb_bot.adapters.exchanges.bybit import BybitFeed
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.exchanges.rest_prober import BINANCE_TIME_URL, BYBIT_TIME_URL, RestLatencyProber
from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.errors import BusError
from arb_bot.core.exchange_rules import CoinNetworkInfo, CoinTransferRules, SymbolTradingRules
from arb_bot.core.models import ExchangeTelemetry, ExecutionResult, PortfolioSnapshot
from arb_bot.core.portfolio import SettledRebalanceFee
from arb_bot.core.types import ExchangeId, ExecutionStatus
from tests.conftest import (
    FakeHttpResponse,
    FakeHttpSession,
    InMemoryRedisStreamsClient,
    make_book,
    make_quote,
)


class TestBinanceAndBybitFeeds:
    def test_binance_url_bbo_overlay_monotonic_sequence_and_hygiene(self) -> None:
        feed = BinanceFeed(["SOL/USDT"], depth_update_ms=100, enable_realtime_bbo=True)
        url = feed.build_ws_url()
        assert "solusdt@depth20@100ms" in url
        assert "solusdt@bookTicker" in url

        # Depth20 snapshot establishes L2 book; older depth update is ignored; newer bookTicker overlays top-of-book.
        depth_200 = json.dumps(
            {
                "stream": "solusdt@depth20@100ms",
                "data": {
                    "lastUpdateId": 200,
                    "bids": [["99.90", "3.0"], ["99.80", "2.0"]],
                    "asks": [["100.50", "3.0"], ["100.60", "2.0"]],
                },
            }
        )
        q_depth = feed.parse_message(depth_200)
        assert q_depth is not None
        assert q_depth.bid_price == Decimal("99.90")

        older_depth = json.dumps(
            {
                "stream": "solusdt@depth20@100ms",
                "data": {
                    "lastUpdateId": 150,
                    "bids": [["99.00", "1.0"]],
                    "asks": [["101.00", "1.0"]],
                },
            }
        )
        assert feed.parse_message(older_depth) is None

        bbo_payload = json.dumps(
            {
                "stream": "solusdt@bookTicker",
                "data": {"u": 250, "s": "SOLUSDT", "b": "100.10", "B": "4.0", "a": "100.20", "A": "5.0"},
            }
        )
        q_bbo = feed.parse_message(bbo_payload)
        assert q_bbo is not None
        assert q_bbo.bid_price == Decimal("100.10")
        assert q_bbo.ask_price == Decimal("100.20")
        book = feed.get_latest_orderbook("SOL/USDT")
        assert book is not None and book.bids[0][0] == Decimal("100.10")

        # Crossed book is rejected.
        crossed = json.dumps(
            {
                "stream": "solusdt@depth20@100ms",
                "data": {"lastUpdateId": 250, "bids": [["101.0", "1"]], "asks": [["100.0", "1"]]},
            }
        )
        assert feed.parse_message(crossed) is None

    def test_bybit_snapshot_delta_deletions_crossed_book_and_resync(self) -> None:
        feed = BybitFeed(["SOL/USDT"], max_ws_rtt_ms=500)
        snap_msg = json.dumps(
            {
                "topic": "orderbook.50.SOLUSDT",
                "type": "snapshot",
                "ts": 1_000_000,
                "data": {
                    "s": "SOLUSDT",
                    "b": [["100.0", "2.0"], ["99.5", "5.0"]],
                    "a": [["100.2", "3.0"], ["100.5", "6.0"]],
                    "u": 10,
                },
            }
        )
        q1 = feed.parse_message(snap_msg)
        assert q1 is not None and q1.bid_price == Decimal("100.0")

        # Delta u=11 removes bid 100.0 and shrinks ask 100.2.
        delta_msg = json.dumps(
            {
                "topic": "orderbook.50.SOLUSDT",
                "type": "delta",
                "ts": 1_000_100,
                "data": {
                    "s": "SOLUSDT",
                    "b": [["100.0", "0"]],
                    "a": [["100.2", "1.5"]],
                    "u": 11,
                },
            }
        )
        q2 = feed.parse_message(delta_msg)
        assert q2 is not None and q2.bid_price == Decimal("99.5") and q2.ask_volume == Decimal("1.5")

        # Sequence gap u=15 triggers invalidation + resync; crossed book is dropped.
        gap_msg = json.dumps(
            {
                "topic": "orderbook.50.SOLUSDT",
                "type": "delta",
                "ts": 1_000_200,
                "data": {"s": "SOLUSDT", "b": [["99.6", "1.0"]], "a": [], "u": 15},
            }
        )
        assert feed.parse_message(gap_msg) is None
        assert feed.get_latest_orderbook("SOL/USDT") is None


class TestRestMetadataAndProber:
    def test_rest_parsers_backoff_gate_and_loads_decimal(self) -> None:
        parsed = loads_decimal('{"price": 1.23}')
        assert isinstance(parsed["price"], Decimal)

        binance_rules = PublicExchangeRestClient.parse_binance_exchange_info(
            {
                "serverTime": 5000,
                "symbols": [
                    {
                        "symbol": "SOLUSDT",
                        "status": "TRADING",
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.0100"},
                            {"filterType": "LOT_SIZE", "stepSize": "0.0100", "minQty": "0.01", "maxQty": "0"},
                            {"filterType": "NOTIONAL", "minNotional": "5.0", "maxNotional": "0"},
                        ],
                    }
                ],
            },
            ["SOL/USDT"],
            updated_at_ms=5000,
        )
        assert len(binance_rules) == 1
        assert binance_rules[0].max_qty is None and binance_rules[0].max_notional is None

        bybit_rules = PublicExchangeRestClient.parse_bybit_instruments_info(
            {
                "result": {
                    "list": [
                        {
                            "symbol": "SOLUSDT",
                            "status": "Trading",
                            "priceFilter": {"tickSize": "0.01"},
                            "lotSizeFilter": {
                                "basePrecision": "0.01",
                                "minOrderQty": "0.1",
                                "minOrderAmt": "5",
                            },
                        }
                    ]
                }
            },
            ["SOL/USDT"],
            updated_at_ms=5000,
        )
        assert len(bybit_rules) == 1 and bybit_rules[0].min_qty == Decimal("0.1")

        # HTTP 429 quarantine gate enforces exponential backoff and raises while active.
        clock = [10_000]
        gate = ExchangeHttpBackoffGate(base_429_ms=2000, now_ms_fn=lambda: clock[0], seed=1)
        gate.record_http_error(ExchangeId.BINANCE, 429, headers={"Retry-After": "3"})
        assert gate.remaining_quarantine_ms(ExchangeId.BINANCE) == 3000
        with pytest.raises(ExchangeQuarantinedError):
            gate.assert_not_quarantined(ExchangeId.BINANCE)
        clock[0] = 13_001
        gate.assert_not_quarantined(ExchangeId.BINANCE)

    async def test_rest_latency_prober_warmup_clock_offset_and_recovery(self) -> None:
        now_ms = [50_000]
        perf_ns = [0]

        def fake_handler(url: str, _params: object, **_kwargs: object) -> FakeHttpResponse:
            perf_ns[0] += 40_000_000  # +40ms RTT per call
            if url == BINANCE_TIME_URL:
                # serverTime ahead of midpoint (50000 + 20) by +120ms -> offset +120ms
                return FakeHttpResponse(status=200, body=json.dumps({"serverTime": now_ms[0] + 140}))
            if url == BYBIT_TIME_URL:
                return FakeHttpResponse(status=200, body=json.dumps({"time": now_ms[0] + 20}))
            raise AssertionError(f"Unexpected probe URL: {url}")

        session = FakeHttpSession(fake_handler)
        prober = RestLatencyProber(
            probe_interval_ms=2000,
            window_size=5,
            timeout_ms=1000,
            stale_threshold_ms=10_000,
            clock_offset_window_size=5,
            session=session,  # type: ignore[arg-type]
            perf_counter_ns_fn=lambda: perf_ns[0],
            now_ms_fn=lambda: now_ms[0],
        )
        warm = await prober.warmup()
        assert warm == {ExchangeId.BINANCE: True, ExchangeId.BYBIT: True}
        # Warmup establishes sockets without polluting empirical sample count.
        assert prober.get_stats(ExchangeId.BINANCE).sample_count == 0

        await prober.probe_once()
        bin_stats = prober.get_stats(ExchangeId.BINANCE, now_ms=50_000)
        byb_stats = prober.get_stats(ExchangeId.BYBIT, now_ms=50_000)
        assert bin_stats.median_rtt_ms == 40
        assert bin_stats.clock_offset_ms == 120
        assert byb_stats.clock_offset_ms == 0
        tel = prober.get_telemetry(ExchangeId.BINANCE, now_ms=50_000)
        assert tel is not None and tel.rest_rtt_ms == 40 and tel.clock_offset_ms == 120


class TestRedisBusAndSqliteRepo:
    async def test_redis_bus_serialization_xreadgroup_coalesce_and_age_filter(self) -> None:
        raw = make_quote(ExchangeId.BINANCE, "SOL/USDT", "100.0", "100.1", ts_ms=10_000)
        assert RedisBus.deserialize_quote(RedisBus.serialize_quote(raw)) == raw
        book = make_book(ExchangeId.BINANCE, "SOL/USDT", ts_ms=10_000)
        assert RedisBus.deserialize_orderbook(RedisBus.serialize_orderbook(book)) == book

        rule = SymbolTradingRules(exchange=ExchangeId.BINANCE, symbol="SOL/USDT", tick_size=Decimal("0.01"))
        assert deserialize_symbol_rules(serialize_symbol_rules(rule)) == rule
        wallet = CoinTransferRules(
            exchange=ExchangeId.BINANCE,
            asset="SOL",
            networks=(CoinNetworkInfo("SOL", withdraw_fee=Decimal("0.01")),),
        )
        assert deserialize_wallet_rules(serialize_wallet_rules(wallet)) == wallet
        tel = ExchangeTelemetry(
            exchange=ExchangeId.BINANCE,
            rest_rtt_ms=35,
            rest_rtt_samples=(35,),
            updated_at_ms=10_000,
        )
        assert deserialize_telemetry(serialize_telemetry(tel)) == tel

        with pytest.raises((BusError, ValidationError)):
            RedisBus.deserialize_quote('{"exchange":"binance","symbol":"SOL/USDT","bid_price":"NaN"}')

        redis_client = InMemoryRedisStreamsClient()
        clock = [10_500]
        pub_bus = RedisBus(client=redis_client)  # type: ignore[arg-type]
        await pub_bus.publish_quote(
            make_quote(ExchangeId.BINANCE, "SOL/USDT", "99", "99.1", ts_ms=10_000), orderbook=book
        )
        await pub_bus.publish_quote(
            make_quote(ExchangeId.BINANCE, "SOL/USDT", "100", "100.1", ts_ms=10_400), orderbook=book
        )
        # Poison entry mixed into stream must not crash consumer.
        await redis_client.xadd("market:quotes", {"quote": "{invalid-json"})

        sub_bus = RedisBus(
            client=redis_client,  # type: ignore[arg-type]
            consumer_group="arb-engine",
            consumer_name="engine-0",
            coalesce_backlog=True,
            max_event_age_ms=300,
            now_ms_fn=lambda: clock[0],
        )
        received: list[tuple[Decimal, str]] = []
        async for q, b in sub_bus.subscribe_market_events(start_id="0"):
            received.append((q.bid_price, q.symbol))
            assert b is not None
            break

        # Coalesced + age-filtered: only newest 10_400ms quote (bid=100) delivered.
        assert received == [(Decimal("100"), "SOL/USDT")]
        assert redis_client.groups[("market:quotes", "arb-engine")]["pending"] == []

    async def test_sqlite_repo_wal_precision_filters_snapshots_and_cross_conn_cache(
        self, tmp_path: Path
    ) -> None:
        db_file = tmp_path / "trades.db"
        repo = SqliteRepository(db_file)
        await repo.initialize()
        try:
            trade_ok = ExecutionResult(
                signal_id="sig-1",
                pair="PEPE/USDT",
                buy_exchange=ExchangeId.BINANCE,
                sell_exchange=ExchangeId.BYBIT,
                executed_buy_price=Decimal("0.00001001"),
                executed_sell_price=Decimal("0.00001010"),
                volume=Decimal("1000000"),
                net_pnl_usdt=Decimal("0.070"),
                fees_total_usdt=Decimal("0.020"),
                status=ExecutionStatus.FULL_ARBITRAGE,
                timestamp_ms=1_000,
            )
            trade_unwind = ExecutionResult(
                signal_id="sig-2",
                pair="SOL/USDT",
                buy_exchange=ExchangeId.BINANCE,
                sell_exchange=ExchangeId.BYBIT,
                executed_buy_price=Decimal("100"),
                executed_sell_price=Decimal("99.5"),
                volume=Decimal("0.25"),
                net_pnl_usdt=Decimal("-0.125"),
                fees_total_usdt=Decimal("0.050"),
                status=ExecutionStatus.ONE_LEG_UNWOUND,
                timestamp_ms=2_000,
            )
            await repo.save_trade(trade_ok)
            await repo.save_trade(trade_unwind)
            await repo.save_rebalance_fee(
                SettledRebalanceFee(
                    asset="SOL",
                    from_exchange=ExchangeId.BYBIT,
                    to_exchange=ExchangeId.BINANCE,
                    fee_amount=Decimal("0.01"),
                    fee_usdt=Decimal("1.0"),
                    timestamp_ms=2_500,
                )
            )
            await repo.save_portfolio_snapshot(
                PortfolioSnapshot(
                    timestamp_ms=3_000,
                    total_equity_usdt=Decimal("5498.945"),
                    initial_equity_usdt=Decimal("5500"),
                    realized_arb_pnl_usdt=Decimal("-0.055"),
                    rebalance_fees_usdt=Decimal("1.0"),
                    unrealized_inventory_pnl_usdt=Decimal("0"),
                )
            )

            unwound_only = await repo.get_recent_trades(10, status=ExecutionStatus.ONE_LEG_UNWOUND)
            assert len(unwound_only) == 1 and unwound_only[0].signal_id == "sig-2"

            summary = await repo.get_profit_summary()
            assert summary.full_arbitrage_trades == 1
            assert summary.one_leg_unwound_trades == 1
            assert summary.rebalance_fees_usdt == Decimal("1.0")
            assert summary.latest_snapshot is not None
            assert summary.latest_snapshot.total_equity_usdt == Decimal("5498.945")

            # Separate repository connection invalidates summary cache via PRAGMA data_version.
            writer2 = SqliteRepository(db_file)
            await writer2.initialize()
            try:
                assert await writer2.reset_trades() == 2
            finally:
                await writer2.close()

            cleared_summary = await repo.get_profit_summary()
            assert cleared_summary.total_trades == 0
        finally:
            await repo.close()
