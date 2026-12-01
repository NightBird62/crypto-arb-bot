"""Tests for real-market fidelity: exchange rounding, suspended wallets, and Shadow REST dispatch."""

from decimal import Decimal
import json
from unittest.mock import AsyncMock

import pytest

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    ExchangeRulesRegistry,
    SymbolTradingRules,
)
from arb_bot.core.latency import ExchangeLatencyProfile, HybridLatencyModel
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.models import OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.rest_simulator import (
    ExchangeRestLimitConfig,
    RestRateLimiter,
    SimulatedRestOrderClient,
)


def _rune_signal(buy: str = "0.577", sell: str = "0.582", ts_ms: int = 1_730_000_000_000) -> TradeSignal:
    return TradeSignal(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal(buy),
        sell_price=Decimal(sell),
        spread_gross_pct=Decimal("0.8665"),
        spread_net_pct=Decimal("0.6665"),
        estimated_profit_usdt=Decimal("0.3332"),
        timestamp_ms=ts_ms,
    )


def test_exchange_lot_tick_and_notional_rounding() -> None:
    registry = ExchangeRulesRegistry()
    registry.update_symbol_rules(
        SymbolTradingRules(
            exchange="binance",
            symbol="RUNE/USDT",
            status="TRADING",
            tick_size=Decimal("0.001"),
            step_size=Decimal("0.1"),
            min_qty=Decimal("0.1"),
            min_notional=Decimal("5"),
        )
    )
    registry.update_symbol_rules(
        SymbolTradingRules(
            exchange="bybit",
            symbol="RUNE/USDT",
            status="Trading",
            tick_size=Decimal("0.0001"),
            step_size=Decimal("0.01"),
            min_qty=Decimal("0.01"),
            min_notional=Decimal("5"),
        )
    )

    # 50 / 0.577 = 86.65511265 -> snapped to coarser step_size 0.1 = 86.6
    sizing = registry.round_arbitrage_sizing(
        buy_exchange="binance",
        sell_exchange="bybit",
        pair="RUNE/USDT",
        raw_qty=Decimal("86.65511265"),
        buy_price=Decimal("0.5774"),
        sell_price=Decimal("0.58214"),
    )
    assert sizing.error is None
    assert sizing.buy_qty == Decimal("86.6")
    assert sizing.sell_qty == Decimal("86.6")
    assert sizing.buy_limit_price == Decimal("0.577")
    assert sizing.sell_limit_price == Decimal("0.5821")

    # Reject below min_notional (4 USDT < 5 USDT)
    too_small = registry.round_arbitrage_sizing(
        buy_exchange="binance",
        sell_exchange="bybit",
        pair="RUNE/USDT",
        raw_qty=Decimal("6.0"),
        buy_price=Decimal("0.577"),
        sell_price=Decimal("0.582"),
    )
    assert too_small.error is not None
    assert "min_notional" in too_small.error


def test_suspended_wallet_and_cross_exchange_network_matching() -> None:
    registry = ExchangeRulesRegistry()
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="binance",
            asset="RUNE",
            deposit_enabled=False,
            withdraw_enabled=False,
            networks=(
                CoinNetworkInfo(
                    network="RUNE",
                    deposit_enabled=False,
                    withdraw_enabled=False,
                    withdraw_fee=Decimal("0.1"),
                    min_confirm=4,
                ),
            ),
            withdraw_status_known=True,
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="RUNE",
            deposit_enabled=False,
            withdraw_enabled=False,
            networks=(
                CoinNetworkInfo(
                    network="RUNE",
                    deposit_enabled=False,
                    withdraw_enabled=False,
                    min_confirm=10,
                ),
            ),
            withdraw_status_known=False,
        )
    )

    blocked = registry.check_transfer(
        asset="RUNE",
        from_exchange="binance",
        to_exchange="bybit",
        amount=Decimal("100"),
    )
    assert blocked.allowed is False
    assert "suspended" in (blocked.reason or "").lower()

    ok_pair, reason = registry.is_pair_transferable(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
    )
    assert ok_pair is False
    assert reason is not None

    # Active USDT transfer matches ARBITRUM <-> ARBI and uses real withdrawFee 0.3 USDT
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="USDT",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(
                CoinNetworkInfo(network="ETH", deposit_enabled=True, withdraw_enabled=True, withdraw_fee=Decimal("5.0"), min_confirm=6),
                CoinNetworkInfo(network="ARBI", deposit_enabled=True, withdraw_enabled=True, withdraw_fee=Decimal("0.3"), min_confirm=120),
            ),
            withdraw_status_known=False,
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="binance",
            asset="USDT",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(
                CoinNetworkInfo(network="ETH", deposit_enabled=True, withdraw_enabled=True, withdraw_fee=Decimal("0.6"), min_confirm=6),
                CoinNetworkInfo(network="ARBITRUM", deposit_enabled=True, withdraw_enabled=True, withdraw_fee=Decimal("0.3"), min_confirm=30),
            ),
            withdraw_status_known=True,
        )
    )

    usdt_check = registry.check_transfer(
        asset="USDT",
        from_exchange="bybit",
        to_exchange="binance",
        amount=Decimal("500"),
        fallback_delay_ms=10_000,
    )
    assert usdt_check.allowed is True
    assert usdt_check.network == "ARBITRUM"
    assert usdt_check.withdraw_fee_asset == Decimal("0.3")
    assert usdt_check.estimated_delay_ms >= 10_000


@pytest.mark.asyncio
async def test_paper_executor_blocks_rebalance_when_wallet_suspended_and_rounds_lots() -> None:
    registry = ExchangeRulesRegistry()
    registry.update_symbol_rules(
        SymbolTradingRules(
            exchange="binance",
            symbol="RUNE/USDT",
            tick_size=Decimal("0.001"),
            step_size=Decimal("0.1"),
            min_qty=Decimal("0.1"),
            min_notional=Decimal("5"),
        )
    )
    registry.update_symbol_rules(
        SymbolTradingRules(
            exchange="bybit",
            symbol="RUNE/USDT",
            tick_size=Decimal("0.0001"),
            step_size=Decimal("0.01"),
            min_qty=Decimal("0.01"),
            min_notional=Decimal("5"),
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(exchange="binance", asset="RUNE", deposit_enabled=False, withdraw_enabled=False)
    )
    registry.update_wallet_rules(
        CoinTransferRules(exchange="bybit", asset="RUNE", deposit_enabled=False, withdraw_enabled=False, withdraw_status_known=False)
    )

    rest_client = SimulatedRestOrderClient(rules_registry=registry, order_type="limit_ioc")
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("500"), "RUNE": Decimal("500")},
            "bybit": {"USDT": Decimal("500"), "RUNE": Decimal("86.6")},
        },
        auto_rebalance=True,
        rebalance_delay_ms=300_000,
        rules_registry=registry,
        rest_client=rest_client,
        order_type="limit_ioc",
        fee_currency_mode="base_on_buy",
        require_open_transfers=False,
    )

    t0 = 1_730_000_000_000
    # Trade 1 executes with rounded lot 86.6 and fee deducted in RUNE on buy leg
    res1 = await executor.execute_arbitrage(_rune_signal(), now_ms=t0)
    assert res1.success is True
    assert res1.volume == Decimal("86.6")
    assert executor.get_balance("bybit", "RUNE") == Decimal("0.0")
    assert executor.get_balance("binance", "RUNE") == Decimal("586.51340000")

    # Trade 2 needs RUNE on bybit -> rebalance MUST be blocked, zero pending transfers created
    res2 = await executor.execute_arbitrage(_rune_signal(), now_ms=t0 + 1000)
    assert res2.success is False
    assert "suspended" in (res2.error_message or "").lower()
    assert executor.pending_transfers_count == 0

    # With require_open_transfers=True, even initial inventory is not traded when wallet is frozen
    gated_executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("500"), "RUNE": Decimal("500")},
            "bybit": {"USDT": Decimal("500"), "RUNE": Decimal("500")},
        },
        rules_registry=registry,
        require_open_transfers=True,
    )
    res_gated = await gated_executor.execute_arbitrage(_rune_signal(), now_ms=t0)
    assert res_gated.success is False
    assert "suspended" in (res_gated.error_message or "").lower()


@pytest.mark.asyncio
async def test_limit_ioc_miss_triggers_unwind_and_rest_rate_limiter() -> None:
    limiter = RestRateLimiter(
        limits={"binance": ExchangeRestLimitConfig(max_orders=1, window_ms=10_000)},
    )
    rest_client = SimulatedRestOrderClient(rate_limiter=limiter, order_type="limit_ioc")

    ack1 = rest_client.dispatch_shadow_order(
        exchange="binance",
        pair="SOL/USDT",
        side="BUY",
        qty=Decimal("0.5"),
        price=Decimal("100.00"),
        now_ms=1_000,
    )
    assert ack1.accepted is True
    assert ack1.endpoint == "POST /api/v3/order"
    assert ack1.payload["timeInForce"] == "IOC"

    ack2 = rest_client.dispatch_shadow_order(
        exchange="binance",
        pair="SOL/USDT",
        side="BUY",
        qty=Decimal("0.5"),
        price=Decimal("100.00"),
        now_ms=2_000,
    )
    assert ack2.accepted is False
    assert ack2.http_status == 429

    # Test IOC limit price miss on sell leg causing realistic market-unwind on buy leg
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("500"), "RUNE": Decimal("0")},
            "bybit": {"USDT": Decimal("500"), "RUNE": Decimal("500")},
        },
        fill_model=RealOrderBookFillModel(),
        order_type="limit_ioc",
        ioc_slippage_bps=Decimal("0"),
        unwind_one_leg=True,
    )
    buy_book = OrderBookSnapshot(
        exchange="binance",
        symbol="RUNE/USDT",
        bids=[(Decimal("0.576"), Decimal("500"))],
        asks=[(Decimal("0.577"), Decimal("500"))],
        timestamp_ms=10_000,
    )
    # Bybit bid dropped from submitted 0.582 to 0.580 on arrival -> IOC limit 0.582 misses!
    sell_book = OrderBookSnapshot(
        exchange="bybit",
        symbol="RUNE/USDT",
        bids=[(Decimal("0.580"), Decimal("500"))],
        asks=[(Decimal("0.581"), Decimal("500"))],
        timestamp_ms=10_000,
    )
    buy_q = Quote(
        exchange="binance",
        symbol="RUNE/USDT",
        bid_price=Decimal("0.576"),
        bid_volume=Decimal("500"),
        ask_price=Decimal("0.577"),
        ask_volume=Decimal("500"),
        timestamp_ms=10_000,
    )
    sell_q = Quote(
        exchange="bybit",
        symbol="RUNE/USDT",
        bid_price=Decimal("0.580"),
        bid_volume=Decimal("500"),
        ask_price=Decimal("0.581"),
        ask_volume=Decimal("500"),
        timestamp_ms=10_000,
    )
    res = await executor.execute_arbitrage(
        _rune_signal(buy="0.577", sell="0.580"),
        buy_quote=buy_q,
        sell_quote=sell_q,
        buy_book=buy_book,
        sell_book=sell_book,
        submitted_buy_price=Decimal("0.577"),
        submitted_sell_price=Decimal("0.582"),
        now_ms=10_100,
    )
    assert res.success is True
    # Bought @ 0.577 and unwound @ 0.576 + fees -> loss!
    assert res.net_pnl_usdt < Decimal("0")


@pytest.mark.asyncio
async def test_public_rest_parsers_redis_roundtrip_and_rest_rtt_latency() -> None:
    now_ms = 1_730_000_000_000
    binance_info = {
        "symbols": [
            {
                "symbol": "RUNEUSDT",
                "status": "TRADING",
                "quoteAssetPrecision": 8,
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.00100000"},
                    {"filterType": "LOT_SIZE", "minQty": "0.10000000", "maxQty": "90000.00000000", "stepSize": "0.10000000"},
                    {"filterType": "NOTIONAL", "minNotional": "5.00000000"},
                ],
            }
        ]
    }
    bybit_info = {
        "result": {
            "list": [
                {
                    "symbol": "RUNEUSDT",
                    "status": "Trading",
                    "lotSizeFilter": {"basePrecision": "0.01", "quotePrecision": "0.000001", "minOrderQty": "0.01", "minOrderAmt": "5"},
                    "priceFilter": {"tickSize": "0.0001"},
                }
            ]
        }
    }
    binance_wallets = {
        "data": [
            {
                "coin": "RUNE",
                "depositAllEnable": False,
                "withdrawAllEnable": False,
                "networkList": [
                    {"network": "RUNE", "depositEnable": False, "withdrawEnable": False, "withdrawFee": "0.1", "withdrawMin": "0.2", "minConfirm": 4}
                ],
            }
        ]
    }
    bybit_deposit = {
        "result": {
            "configList": [
                {"coin": "RUNE", "chain": "RUNE", "blockConfirmNumber": 10, "depositSwitch": "0"}
            ]
        }
    }

    b_rules = PublicExchangeRestClient.parse_binance_exchange_info(binance_info, ["RUNE/USDT"], updated_at_ms=now_ms)
    y_rules = PublicExchangeRestClient.parse_bybit_instruments_info(bybit_info, ["RUNE/USDT"], updated_at_ms=now_ms)
    b_wal = PublicExchangeRestClient.parse_binance_wallet_list(binance_wallets, ["RUNE", "USDT"], updated_at_ms=now_ms)
    y_wal = PublicExchangeRestClient.parse_bybit_deposit_allowed(bybit_deposit, "RUNE", updated_at_ms=now_ms)

    assert b_rules[0].step_size == Decimal("0.1")
    assert y_rules[0].tick_size == Decimal("0.0001")
    assert b_wal[0].withdraw_enabled is False
    assert y_wal is not None and y_wal.deposit_enabled is False

    # Redis roundtrip
    rules_store: dict[str, str] = {}
    wallet_store: dict[str, str] = {}
    mock_redis = AsyncMock()

    async def _hset(name: str, key: str | None = None, value: str | None = None, mapping: dict[str, str] | None = None) -> int:
        target = rules_store if "rules" in name else wallet_store
        if mapping:
            target.update(mapping)
        elif key is not None and value is not None:
            target[key] = value
        return 1

    async def _hgetall(name: str) -> dict[str, str]:
        return dict(rules_store if "rules" in name else wallet_store)

    mock_redis.hset.side_effect = _hset
    mock_redis.hgetall.side_effect = _hgetall
    bus = RedisBus(client=mock_redis)

    await bus.publish_exchange_rules(b_rules + y_rules)
    await bus.publish_wallet_statuses([b_wal[0], y_wal])
    assert await bus.fetch_exchange_rules() == b_rules + y_rules
    assert await bus.fetch_wallet_statuses() == [b_wal[0], y_wal]

    # HybridLatencyModel prioritizes live measured rest_rtt_ms for order leg
    latency = HybridLatencyModel(
        profiles={"binance": ExchangeLatencyProfile(base_network_rtt_ms=80, order_processing_ms=20, fallback_jitter_ms=0)},
        seed=1,
    )
    latency.record_measurement("binance", network_rtt_ms=60, rest_rtt_ms=140, timestamp_ms=now_ms)
    snap = latency.get_snapshot("binance", now_ms=now_ms + 100)
    assert snap.has_measured_rest_rtt is True
    assert snap.rest_rtt_ms == 140
    assert latency.sample_leg_latency_ms("binance", leg="order", now_ms=now_ms + 100) == 90
