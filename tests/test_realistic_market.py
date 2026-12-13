"""Tests for real-market fidelity: exchange rounding, suspended wallets, and Shadow REST dispatch."""

import json
from dataclasses import replace
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from arb_bot.adapters.bus.redis_bus import RedisBus
from arb_bot.adapters.exchanges.rest_metadata import PublicExchangeRestClient
from arb_bot.adapters.execution.paper_executor import PaperExecutor
from arb_bot.adapters.execution.rest_simulator import (
    ExchangeRestLimitConfig,
    RestRateLimiter,
    SimulatedRestOrderClient,
)
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    ExchangeRulesRegistry,
    SymbolTradingRules,
)
from arb_bot.core.latency import ExchangeLatencyProfile, HybridLatencyModel
from arb_bot.core.market_impact import RealOrderBookFillModel
from arb_bot.core.models import OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.types import ExecutionStatus


def _rune_signal(buy: str = "0.577", sell: str = "0.582", ts_ms: int = 1_730_000_000_000) -> TradeSignal:
    return TradeSignal(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal(buy),
        sell_price=Decimal(sell),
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

    pair_check = registry.is_pair_transferable(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
    )
    assert pair_check.allowed is False
    assert pair_check.reason is not None

    # Active USDT transfer matches ARBITRUM <-> ARBI and uses real withdrawFee 0.3 USDT
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="USDT",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(
                CoinNetworkInfo(
                    network="ETH",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("5.0"),
                    min_confirm=6,
                ),
                CoinNetworkInfo(
                    network="ARBI",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("0.3"),
                    min_confirm=120,
                ),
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
                CoinNetworkInfo(
                    network="ETH",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("0.6"),
                    min_confirm=6,
                ),
                CoinNetworkInfo(
                    network="ARBITRUM",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("0.3"),
                    min_confirm=30,
                ),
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
        CoinTransferRules(
            exchange="bybit",
            asset="RUNE",
            deposit_enabled=False,
            withdraw_enabled=False,
            withdraw_status_known=False,
        )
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
    assert res.status is ExecutionStatus.ONE_LEG_UNWOUND
    assert res.success is False
    assert res.is_executed is True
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
                    {
                        "filterType": "LOT_SIZE",
                        "minQty": "0.10000000",
                        "maxQty": "90000.00000000",
                        "stepSize": "0.10000000",
                    },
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
                    "lotSizeFilter": {
                        "basePrecision": "0.01",
                        "quotePrecision": "0.000001",
                        "minOrderQty": "0.01",
                        "minOrderAmt": "5",
                    },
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
                    {
                        "network": "RUNE",
                        "depositEnable": False,
                        "withdrawEnable": False,
                        "withdrawFee": "0.1",
                        "withdrawMin": "0.2",
                        "minConfirm": 4,
                    }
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

    async def _hset(
        name: str,
        key: str | None = None,
        value: str | None = None,
        mapping: dict[str, str] | None = None,
    ) -> int:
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
        profiles={
            "binance": ExchangeLatencyProfile(
                base_network_rtt_ms=80,
                order_processing_ms=20,
                fallback_jitter_ms=0,
            )
        },
        seed=1,
    )
    latency.record_measurement("binance", network_rtt_ms=60, rest_rtt_ms=140, timestamp_ms=now_ms)
    snap = latency.get_snapshot("binance", now_ms=now_ms + 100)
    assert snap.has_measured_rest_rtt is True
    assert snap.rest_rtt_ms == 140
    assert latency.sample_leg_latency_ms("binance", leg="order", now_ms=now_ms + 100) == 90

    # Empty Bybit configList with retCode=0 must return suspended CoinTransferRules (not None)
    empty_bybit = PublicExchangeRestClient.parse_bybit_deposit_allowed(
        {"retCode": 0, "result": {"configList": []}},
        "RUNE",
        updated_at_ms=now_ms,
    )
    assert empty_bybit is not None
    assert empty_bybit.deposit_enabled is False
    assert empty_bybit.withdraw_enabled is False


def test_fail_closed_unknown_wallets_and_arb_min_withdraw_pair_check() -> None:
    registry = ExchangeRulesRegistry(block_on_suspended_transfers=True)

    # Cold-start fail-closed when require_known_wallets=True and metadata hasn't arrived yet
    cold_check = registry.is_pair_transferable(
        pair="RUNE/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        require_known_wallets=True,
    )
    assert cold_check.allowed is False
    assert "not yet synced" in (cold_check.reason or "")

    # ARB/USDT has min_withdraw=3.42 ARB (> default sample_base_amount=1): pair check must NOT false-block
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="binance",
            asset="ARB",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(
                CoinNetworkInfo(
                    network="ARBITRUM",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("1.71"),
                    min_withdraw=Decimal("3.42"),
                    min_confirm=30,
                ),
            ),
            withdraw_status_known=True,
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="ARB",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(
                CoinNetworkInfo(
                    network="ARBI",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    min_confirm=120,
                ),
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
                CoinNetworkInfo(
                    network="BSC",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=Decimal("0.01"),
                    min_withdraw=Decimal("3"),
                ),
            ),
            withdraw_status_known=True,
        )
    )
    registry.update_wallet_rules(
        CoinTransferRules(
            exchange="bybit",
            asset="USDT",
            deposit_enabled=True,
            withdraw_enabled=True,
            networks=(CoinNetworkInfo(network="BSC", deposit_enabled=True, withdraw_enabled=True),),
            withdraw_status_known=False,
        )
    )

    arb_check = registry.is_pair_transferable(
        pair="ARB/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        require_known_wallets=True,
    )
    assert arb_check.allowed is True
    assert arb_check.reason is None

    # Actual rebalance transfer below min_withdraw (2 ARB < 3.42 ARB) is still blocked with clear reason
    small_xfer = registry.check_transfer(
        asset="ARB",
        from_exchange="binance",
        to_exchange="bybit",
        amount=Decimal("2.0"),
        require_known_wallets=True,
    )
    assert small_xfer.allowed is False
    assert "min_withdraw" in (small_xfer.reason or "")


@pytest.mark.asyncio
async def test_rebalance_fee_guard_prevents_negative_balance_and_l2_strategy_vwap() -> None:
    from arb_bot.core.market_state import MarketState
    from arb_bot.core.strategy import ArbitrageStrategy

    # 1. Total ARB across wallets is 50.5 (>= 50 target), but 2% rebalance fee leaves 49.49 (< 50):
    #    must fail cleanly without mutating donor wallet or driving target wallet negative!
    executor = PaperExecutor(
        trade_size_usdt=Decimal("50.0"),
        initial_balances={
            "binance": {"USDT": Decimal("500"), "ARB": Decimal("50.5")},
            "bybit": {"USDT": Decimal("500"), "ARB": Decimal("0")},
        },
        auto_rebalance=True,
        rebalance_delay_ms=0,
        rebalance_fee_pct=Decimal("0.02"),
    )
    sig = TradeSignal(
        pair="ARB/USDT",
        buy_exchange="binance",
        sell_exchange="bybit",
        buy_price=Decimal("1.00"),
        sell_price=Decimal("1.01"),
        spread_net_pct=Decimal("0.80"),
        estimated_profit_usdt=Decimal("0.40"),
        timestamp_ms=1_730_000_000_000,
    )
    res = await executor.execute_arbitrage(sig, now_ms=1_730_000_000_000)
    assert res.success is False
    assert "after transfer fee" in (res.error_message or "")
    assert executor.get_balance("binance", "ARB") == Decimal("50.5")
    assert executor.get_balance("bybit", "ARB") == Decimal("0")

    # 2. ArbitrageStrategy L2 depth check: rejects thin top-of-book when level 2 is unprofitable,
    #    accepts and prices at worst_ask_px when level 2 remains profitable.
    now_ms = int(__import__("time").time() * 1000)
    state = MarketState()
    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=5000,
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
    )
    state.update_quote(
        Quote(
            exchange="binance",
            symbol="RUNE/USDT",
            bid_price=Decimal("0.570"),
            bid_volume=Decimal("100"),
            ask_price=Decimal("0.571"),
            ask_volume=Decimal("9.6"),
            timestamp_ms=now_ms,
        )
    )
    state.update_quote(
        Quote(
            exchange="bybit",
            symbol="RUNE/USDT",
            bid_price=Decimal("0.5764"),
            bid_volume=Decimal("100"),
            ask_price=Decimal("0.5770"),
            ask_volume=Decimal("100"),
            timestamp_ms=now_ms,
        )
    )
    # Unprofitable L2 second ask level (0.5800) -> rejected
    state.update_orderbook(
        OrderBookSnapshot(
            exchange="binance",
            symbol="RUNE/USDT",
            bids=[(Decimal("0.570"), Decimal("100"))],
            asks=[(Decimal("0.571"), Decimal("9.6")), (Decimal("0.580"), Decimal("100"))],
            timestamp_ms=now_ms,
        )
    )
    state.update_orderbook(
        OrderBookSnapshot(
            exchange="bybit",
            symbol="RUNE/USDT",
            bids=[(Decimal("0.5764"), Decimal("100"))],
            asks=[(Decimal("0.5770"), Decimal("100"))],
            timestamp_ms=now_ms,
        )
    )
    assert strategy.evaluate(state, "RUNE/USDT", now_ms=now_ms) is None

    # Profitable L2 second ask level (0.5720) -> accepted with worst_ask_px = 0.5720
    state.update_orderbook(
        OrderBookSnapshot(
            exchange="binance",
            symbol="RUNE/USDT",
            bids=[(Decimal("0.570"), Decimal("100"))],
            asks=[(Decimal("0.571"), Decimal("9.6")), (Decimal("0.572"), Decimal("100"))],
            timestamp_ms=now_ms,
        )
    )
    accepted = strategy.evaluate(state, "RUNE/USDT", now_ms=now_ms)
    assert accepted is not None
    assert accepted.buy_price == Decimal("0.572")
    assert accepted.sell_price == Decimal("0.5764")


@pytest.mark.asyncio
async def test_sighup_reloads_config_and_blocks_suspended_pairs_without_db_spam(
    tmp_path: __import__("pathlib").Path,
) -> None:
    import asyncio
    import os
    import signal as sig_mod
    import time

    import yaml

    from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
    from arb_bot.core.interfaces import MessageBus
    from arb_bot.services.engine import load_config, run_engine

    cfg = load_config("config/config.yaml")
    db_file = tmp_path / "sighup_reload.db"
    cfg_file = tmp_path / "config.yaml"
    cfg["storage"] = {"db_path": str(db_file)}
    # Start with checks DISABLED (reproducing the exact production scenario before edit)
    cfg["risk"]["enforce_wallet_transfer_checks"] = False
    cfg["risk"]["min_spread_pct"] = "0.20"
    cfg["simulation"]["latency_mode"] = "hybrid"
    cfg["simulation"]["exchanges"]["binance"]["base_network_rtt_ms"] = 10
    cfg["simulation"]["exchanges"]["binance"]["order_processing_ms"] = 5
    cfg["simulation"]["exchanges"]["binance"]["fallback_jitter_ms"] = 0
    cfg["simulation"]["exchanges"]["bybit"]["base_network_rtt_ms"] = 10
    cfg["simulation"]["exchanges"]["bybit"]["order_processing_ms"] = 5
    cfg["simulation"]["exchanges"]["bybit"]["fallback_jitter_ms"] = 0
    cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")

    now_ms = int(time.time() * 1000)
    def _wallet(ex: str, asset: str, dep: bool, wd: bool, known: bool) -> CoinTransferRules:
        return CoinTransferRules(
            exchange=ex,
            asset=asset,
            deposit_enabled=dep,
            withdraw_enabled=wd,
            withdraw_status_known=known,
            updated_at_ms=now_ms,
        )

    wallets = [
        _wallet("binance", "RUNE", False, False, True),
        _wallet("bybit", "RUNE", False, False, False),
        _wallet("binance", "SOL", True, True, True),
        _wallet("bybit", "SOL", True, True, False),
        _wallet("binance", "USDT", True, True, True),
        _wallet("bybit", "USDT", True, True, False),
    ]
    cfg["pairs"] = ["SOL/USDT", "RUNE/USDT"]
    cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")

    stop_ev = asyncio.Event()

    class ReloadBus(MessageBus):
        supports_live_wallet_metadata = True

        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def fetch_exchange_rules(self) -> list[SymbolTradingRules]:
            return [
                SymbolTradingRules(exchange="binance", symbol="RUNE/USDT"),
                SymbolTradingRules(exchange="bybit", symbol="RUNE/USDT"),
                SymbolTradingRules(exchange="binance", symbol="SOL/USDT"),
                SymbolTradingRules(exchange="bybit", symbol="SOL/USDT"),
            ]

        async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
            return wallets

        async def subscribe_quotes(self, start_id: str = "$"):  # type: ignore[override]
            # Enable strict transfer checks on disk and trigger SIGHUP before RUNE quotes arrive
            cfg["risk"]["enforce_wallet_transfer_checks"] = True
            cfg["simulation"]["require_open_transfers"] = True
            cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")
            os.kill(os.getpid(), sig_mod.SIGHUP)
            await asyncio.sleep(0.05)

            ts = int(time.time() * 1000)

            def _mk(ex: str, sym: str, bid: str, ask: str, vol: str) -> Quote:
                return Quote(
                    exchange=ex,
                    symbol=sym,
                    bid_price=Decimal(bid),
                    bid_volume=Decimal(vol),
                    ask_price=Decimal(ask),
                    ask_volume=Decimal(vol),
                    timestamp_ms=ts,
                )

            # Suspended RUNE/USDT with +0.85% spread MUST be blocked (0 trades, 0 failed DB rows)
            yield _mk("binance", "RUNE/USDT", "0.570", "0.571", "500")
            yield _mk("bybit", "RUNE/USDT", "0.576", "0.577", "500")
            # Open SOL/USDT with +0.40% spread MUST execute cleanly
            yield _mk("binance", "SOL/USDT", "99.90", "100.00", "50")
            yield _mk("bybit", "SOL/USDT", "100.40", "100.50", "50")
            await asyncio.sleep(0.08)
            stop_ev.set()

    # run_engine registers SIGHUP only when stop_event is None; stop via bus completion
    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()

    class SigTermReloadBus(ReloadBus):
        async def subscribe_quotes(self, start_id: str = "$"):  # type: ignore[override]
            cfg["risk"]["enforce_wallet_transfer_checks"] = True
            cfg["simulation"]["require_open_transfers"] = True
            cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")
            os.kill(os.getpid(), sig_mod.SIGHUP)
            await asyncio.sleep(0.05)

            ts = int(time.time() * 1000)

            def _mk(ex: str, sym: str, bid: str, ask: str, vol: str) -> Quote:
                return Quote(
                    exchange=ex,
                    symbol=sym,
                    bid_price=Decimal(bid),
                    bid_volume=Decimal(vol),
                    ask_price=Decimal(ask),
                    ask_volume=Decimal(vol),
                    timestamp_ms=ts,
                )

            yield _mk("binance", "RUNE/USDT", "0.570", "0.571", "500")
            yield _mk("bybit", "RUNE/USDT", "0.576", "0.577", "500")
            yield _mk("binance", "SOL/USDT", "99.90", "100.00", "50")
            yield _mk("bybit", "SOL/USDT", "100.40", "100.50", "50")
            await asyncio.sleep(0.08)

    await run_engine(
        cfg,
        config_path=cfg_file,
        redis_bus=SigTermReloadBus(),
        repository=repo,
        stop_event=None,
    )
    saved = await repo.get_recent_trades(limit=20)
    await repo.close()
    assert len(saved) == 1
    assert saved[0].signal_id.startswith("SOL/USDT:")
    assert saved[0].success is True


def test_feeds_disable_fake_refresh_by_default_and_validate_orderbook_integrity() -> None:
    import time

    from arb_bot.adapters.exchanges.binance import BinanceFeed
    from arb_bot.adapters.exchanges.bybit import BybitFeed
    from arb_bot.services.ingestor import build_feeds, load_config

    cfg = load_config("config/config.yaml")
    feeds = build_feeds(cfg)
    binance_feed = next(f for f in feeds if isinstance(f, BinanceFeed))
    bybit_feed = next(f for f in feeds if isinstance(f, BybitFeed))
    assert binance_feed._quote_refresh_interval_ms == 0
    assert bybit_feed._quote_refresh_interval_ms == 0

    # Crossed Binance depth20 & bookTicker rejected
    crossed_l2 = json.dumps(
        {
            "stream": "zenusdt@depth20@100ms",
            "data": {
                "bids": [["3.901", "10.0"]],
                "asks": [["3.880", "10.0"]],
            },
        }
    )
    assert binance_feed.parse_message(crossed_l2) is None
    assert binance_feed.get_latest_orderbook("ZEN/USDT") is None

    crossed_bbo = json.dumps(
        {"s": "ZENUSDT", "b": "3.900", "B": "5", "a": "3.890", "A": "5"}
    )
    assert binance_feed.parse_message(crossed_bbo) is None

    # Bybit L2: delta before snapshot ignored; non-monotonic u ignored; crossed book trips breaker
    bybit_l2 = BybitFeed(pairs=["ZEN/USDT"], topic_type="orderbook.50", max_ws_rtt_ms=1000)
    orphan_delta = json.dumps(
        {
            "topic": "orderbook.50.ZENUSDT",
            "type": "delta",
            "ts": 1_730_000_000_000,
            "data": {"s": "ZENUSDT", "u": 10, "b": [["3.88", "5"]], "a": [["3.89", "5"]]},
        }
    )
    assert bybit_l2.parse_message(orphan_delta) is None

    valid_snap = json.dumps(
        {
            "topic": "orderbook.50.ZENUSDT",
            "type": "snapshot",
            "ts": 1_730_000_000_100,
            "data": {"s": "ZENUSDT", "u": 10, "b": [["3.88", "5"]], "a": [["3.89", "5"]]},
        }
    )
    assert bybit_l2.parse_message(valid_snap) is not None

    stale_u_delta = json.dumps(
        {
            "topic": "orderbook.50.ZENUSDT",
            "type": "delta",
            "ts": 1_730_000_000_200,
            "data": {"s": "ZENUSDT", "u": 10, "b": [["3.885", "5"]], "a": []},
        }
    )
    assert bybit_l2.parse_message(stale_u_delta) is None

    crossed_delta = json.dumps(
        {
            "topic": "orderbook.50.ZENUSDT",
            "type": "delta",
            "ts": 1_730_000_000_300,
            "data": {"s": "ZENUSDT", "u": 11, "b": [["3.90", "5"]], "a": []},
        }
    )
    assert bybit_l2.parse_message(crossed_delta) is None
    assert bybit_l2.is_healthy is False
    assert bybit_l2.get_latest_orderbook("ZEN/USDT") is None

    # High pong RTT (> max_ws_rtt_ms) trips circuit breaker
    bybit_l2._healthy = True
    bybit_l2._last_ping_sent_mono_ms = (time.monotonic_ns() // 1_000_000) - 2500
    assert bybit_l2.parse_message(json.dumps({"op": "pong", "ret_msg": "pong"})) is None
    assert bybit_l2.is_healthy is False
    metrics = bybit_l2.get_latency_metrics()
    assert metrics is not None and metrics.healthy is False


@pytest.mark.asyncio
async def test_circuit_breaker_liquidity_consumption_and_standing_leg_cooldown() -> None:
    import time

    from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
    from arb_bot.core.market_state import MarketState
    from arb_bot.core.risk import RiskManager
    from arb_bot.core.strategy import ArbitrageStrategy
    from arb_bot.services.engine import TradeCooldownTracker, process_quote

    now_ms = int(time.time() * 1000)
    latency = HybridLatencyModel(
        profiles={"binance": ExchangeLatencyProfile(base_network_rtt_ms=280)},
        telemetry_ttl_ms=5000,
        seed=7,
    )

    # 1. Missing WS telemetry fails closed when require_live_telemetry=True,
    #    even if HTTP REST probe succeeded while WS is stalled!
    latency.record_measurement(
        "binance",
        rest_rtt_ms=260,
        timestamp_ms=0,
        rest_timestamp_ms=now_ms,
    )
    ws_ready = latency.is_exchange_ready(
        "binance",
        now_ms=now_ms,
        require_live_telemetry=True,
        max_rtt_ms=1500,
    )
    assert ws_ready.ready is False
    assert "missing or stale" in (ws_ready.reason or "")

    # 2. High WS RTT (> 1500ms) or explicit healthy=False blocks route
    latency.record_measurement(
        "binance",
        network_rtt_ms=5260,
        timestamp_ms=now_ms,
        healthy=True,
    )
    rtt_ready = latency.is_exchange_ready(
        "binance",
        now_ms=now_ms,
        require_live_telemetry=True,
        max_rtt_ms=1500,
    )
    assert rtt_ready.ready is False
    assert "exceeds limit" in (rtt_ready.reason or "")

    latency.record_measurement(
        "binance",
        network_rtt_ms=280,
        timestamp_ms=now_ms,
        healthy=False,
        unhealthy_reason="ws_ping_timeout",
    )
    unhealthy_ready = latency.is_exchange_ready(
        "binance",
        now_ms=now_ms,
        require_live_telemetry=True,
        max_rtt_ms=1500,
    )
    assert unhealthy_ready.ready is False

    # 3. EWMA hysteresis keeps route blocked right after 5260ms spike; after clean reset
    #    healthy telemetry allows first trade, depletes local L2 liquidity, and
    #    standing-leg cooldown blocks farming frozen sell_price when only buy_price ticks!
    latency.record_measurement("binance", network_rtt_ms=280, timestamp_ms=now_ms, healthy=True)
    hysteresis_ready = latency.is_exchange_ready(
        "binance",
        now_ms=now_ms,
        require_live_telemetry=True,
        max_rtt_ms=1500,
    )
    assert hysteresis_ready.ready is False  # EWMA still > 1500ms immediately after 5260ms spike

    latency.reset()
    latency.record_measurement("binance", network_rtt_ms=280, timestamp_ms=now_ms, healthy=True)
    latency.record_measurement("bybit", network_rtt_ms=260, timestamp_ms=now_ms, healthy=True)

    state = MarketState()
    strategy = ArbitrageStrategy(
        min_spread_pct=Decimal("0.05"),
        max_quote_age_ms=2000,
        trade_size_usdt=Decimal("25.0"),
        default_taker_fee=Decimal("0.001"),
    )
    risk = RiskManager(
        min_spread_pct=Decimal("0.05"),
        max_trades_per_min=10,
        trade_size_usdt=Decimal("25.0"),
    )
    cooldown = TradeCooldownTracker(pair_cooldown_ms=1000, same_quote_cooldown_ms=30_000)
    executor = PaperExecutor(
        trade_size_usdt=Decimal("25.0"),
        initial_usdt_balance=Decimal("1000"),
        initial_crypto_value_usdt=Decimal("250"),
        fill_model=RealOrderBookFillModel(),
    )

    bybit_book = OrderBookSnapshot(
        exchange="bybit",
        symbol="ZEN/USDT",
        bids=[(Decimal("3.870"), Decimal("20"))],
        asks=[(Decimal("3.876"), Decimal("20"))],
        timestamp_ms=now_ms,
    )
    binance_book = OrderBookSnapshot(
        exchange="binance",
        symbol="ZEN/USDT",
        bids=[(Decimal("3.901"), Decimal("6.50")), (Decimal("3.875"), Decimal("50"))],
        asks=[(Decimal("3.905"), Decimal("20"))],
        timestamp_ms=now_ms,
    )

    async with SqliteRepository(db_path=":memory:") as repo:
        await process_quote(
            Quote(
                exchange="bybit",
                symbol="ZEN/USDT",
                bid_price=Decimal("3.870"),
                bid_volume=Decimal("20"),
                ask_price=Decimal("3.876"),
                ask_volume=Decimal("20"),
                timestamp_ms=now_ms,
            ),
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=cooldown,
            orderbook=bybit_book,
            latency_model=latency,
            require_live_feed_health=True,
            max_ws_rtt_ms=1500,
            now_ms=now_ms,
        )
        res1 = await process_quote(
            Quote(
                exchange="binance",
                symbol="ZEN/USDT",
                bid_price=Decimal("3.901"),
                bid_volume=Decimal("6.50"),
                ask_price=Decimal("3.905"),
                ask_volume=Decimal("20"),
                timestamp_ms=now_ms,
            ),
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=cooldown,
            orderbook=binance_book,
            latency_model=latency,
            require_live_feed_health=True,
            max_ws_rtt_ms=1500,
            now_ms=now_ms,
        )
        assert res1 is not None and res1.success is True

        # Local Binance bid liquidity @ 3.901 was consumed from 6.50 down to ~0.05 ZEN!
        updated_bin_book = state.get_orderbook("ZEN/USDT", "binance")
        assert updated_bin_book is not None
        assert updated_bin_book.bids[0][1] < Decimal("0.10")

        # Even if Binance book were re-emitted unchanged at 3.901 while Bybit ticked to 3.873,
        # standing-leg cooldown blocks repeating the same 3.901 sell leg within 30s!
        state.update_orderbook(replace(binance_book, timestamp_ms=now_ms + 1500))
        state.update_quote(
            Quote(
                exchange="binance",
                symbol="ZEN/USDT",
                bid_price=Decimal("3.901"),
                bid_volume=Decimal("20"),
                ask_price=Decimal("3.905"),
                ask_volume=Decimal("20"),
                timestamp_ms=now_ms + 1500,
            )
        )
        bybit_ticked = Quote(
            exchange="bybit",
            symbol="ZEN/USDT",
            bid_price=Decimal("3.868"),
            bid_volume=Decimal("20"),
            ask_price=Decimal("3.873"),
            ask_volume=Decimal("20"),
            timestamp_ms=now_ms + 1500,
        )
        assert cooldown.is_in_cooldown(
            TradeSignal(
                pair="ZEN/USDT",
                buy_exchange="bybit",
                sell_exchange="binance",
                buy_price=Decimal("3.873"),
                sell_price=Decimal("3.901"),
                spread_net_pct=Decimal("0.52"),
                estimated_profit_usdt=Decimal("0.13"),
                timestamp_ms=now_ms + 1500,
            ),
            now_ms=now_ms + 1500,
        ) is True
        res2 = await process_quote(
            bybit_ticked,
            state,
            strategy,
            risk,
            executor,
            repo,
            cooldown_tracker=cooldown,
            orderbook=replace(
                bybit_book,
                asks=((Decimal("3.873"), Decimal("20")),),
                timestamp_ms=now_ms + 1500,
            ),
            latency_model=latency,
            require_live_feed_health=True,
            max_ws_rtt_ms=1500,
            now_ms=now_ms + 1500,
        )
        assert res2 is None
