"""Core domain tests: models, types, Pydantic config, market state, and exchange rules."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from arb_bot.core.config import AppConfig
from arb_bot.core.errors import ConfigValidationError, ModelValidationError, TransferBlockCode
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    ExchangeRulesRegistry,
    SymbolTradingRules,
    _decimal_step_lcm,
    canonicalize_network_name,
    parse_wallet_overrides_mapping,
)
from arb_bot.core.interfaces import (
    ExchangeFeed,
    ExecutionEngine,
    MessageBus,
    OrderBookFillModel,
    TradeRepository,
)
from arb_bot.core.market_state import MAX_L2_UPDATE_WINDOW_SAMPLES, MarketState
from arb_bot.core.models import ExecutionResult, OrderBookSnapshot, Quote
from arb_bot.core.types import ExchangeId, ExecutionStatus, LatencyMode, OrderType, Side, split_pair
from tests.conftest import load_prod_config, make_book, make_quote, make_signal


class TestModelsAndTypes:
    def test_quote_and_signal_reject_float_and_enforce_decimal_invariants(self) -> None:
        with pytest.raises((ModelValidationError, TypeError, ValueError)):
            Quote(
                exchange=ExchangeId.BINANCE,
                symbol="SOL/USDT",
                bid_price=100.0,  # type: ignore[arg-type]
                bid_volume=Decimal("1"),
                ask_price=Decimal("100.1"),
                ask_volume=Decimal("1"),
                timestamp_ms=1000,
            )

        with pytest.raises(ModelValidationError):
            make_quote(bid="101.0", ask="100.0")

        signal = make_signal()
        assert isinstance(signal.spread_net_pct, Decimal)
        assert isinstance(signal.estimated_profit_usdt, Decimal)

        book = make_book(
            bids=[("100.0", "5"), ("99.5", "10")],
            asks=[("100.2", "4"), ("100.5", "8")],
        )
        assert book.bids[0][0] > book.bids[1][0]
        assert book.asks[0][0] < book.asks[1][0]

        with pytest.raises(ModelValidationError):
            OrderBookSnapshot(
                exchange=ExchangeId.BINANCE,
                symbol="SOL/USDT",
                bids=((Decimal("100"), Decimal("1")),),
                asks=((Decimal("99"), Decimal("1")),),
                timestamp_ms=1000,
            )

    def test_execution_result_tracks_requested_status_and_decimals(self) -> None:
        result = ExecutionResult(
            signal_id="sig-1",
            pair="SOL/USDT",
            buy_exchange=ExchangeId.BINANCE,
            sell_exchange=ExchangeId.BYBIT,
            executed_buy_price=Decimal("100"),
            executed_sell_price=Decimal("100.5"),
            volume=Decimal("0.25"),
            net_pnl_usdt=Decimal("0.075"),
            fees_total_usdt=Decimal("0.05"),
            status=ExecutionStatus.FULL_ARBITRAGE,
            timestamp_ms=2000,
        )
        assert result.status is ExecutionStatus.FULL_ARBITRAGE
        assert result.success
        assert result.net_pnl_usdt == Decimal("0.075")

    def test_ports_are_abstract(self) -> None:
        for port in (ExchangeFeed, MessageBus, OrderBookFillModel, ExecutionEngine, TradeRepository):
            with pytest.raises(TypeError):
                port()  # type: ignore[abstract]


class TestAppConfig:
    def test_prod_config_schema_and_live_settings(self) -> None:
        cfg = load_prod_config()
        assert cfg.mode == "shadow"
        assert cfg.exchanges == (ExchangeId.BINANCE, ExchangeId.BYBIT)
        assert len(cfg.pairs) == 21
        assert len(set(cfg.pairs)) == 21
        assert cfg.simulation.latency_mode is LatencyMode.LIVE
        assert cfg.simulation.order_type is OrderType.LIMIT_IOC
        assert cfg.simulation.min_live_rtt_samples == 5
        assert cfg.simulation.rtt_window_size == 15
        assert cfg.simulation.rest_probe_interval_ms == 2000
        assert cfg.simulation.rest_probe_window_size == 15
        assert cfg.simulation.binance_realtime_bbo_overlay is True
        assert cfg.simulation.delayed_one_leg_unwind is True
        assert cfg.paper.initial_usdt_balance == Decimal("1000.0")
        assert cfg.paper.initial_crypto_value_usdt == Decimal("3500.0")

        # Every configured base asset must have a non-negative Bybit withdrawal fee override.
        bybit_assets = {
            asset
            for (ex, asset, _net), fee in cfg.simulation.withdrawal_fee_overrides.items()
            if ex is ExchangeId.BYBIT and fee >= Decimal("0")
        }
        for pair in cfg.pairs:
            base, _ = split_pair(pair)
            assert base in bybit_assets

    def test_validation_rejects_bad_types_negative_fees_and_invalid_live_windows(self) -> None:
        with pytest.raises(ConfigValidationError):
            AppConfig.from_mapping({"mode": "live"})

        with pytest.raises(ConfigValidationError):
            AppConfig.from_mapping({"fees": {"default_taker_fee": "-0.001"}})

        with pytest.raises(ConfigValidationError):
            AppConfig.from_mapping(
                {
                    "simulation": {
                        "min_top_of_book_liquidity_ratio": "0.9",
                        "top_of_book_liquidity_ratio": "0.5",
                    }
                }
            )

        with pytest.raises(ConfigValidationError):
            AppConfig.from_mapping(
                {
                    "simulation": {
                        "latency_mode": "live",
                        "min_live_rtt_samples": 10,
                        "rtt_window_size": 5,
                    }
                }
            )

        # Negative min_spread_pct stays valid for synthetic execution tests.
        neg_cfg = AppConfig.from_mapping({"risk": {"min_spread_pct": "-0.5"}})
        assert neg_cfg.risk.min_spread_pct == Decimal("-0.5")

    def test_transfer_flag_resolution_respects_risk_toggle(self) -> None:
        cfg_off = AppConfig.from_mapping(
            {
                "risk": {"enforce_wallet_transfer_checks": False},
                "simulation": {"require_open_transfers": True, "block_on_suspended_transfers": True},
            }
        )
        assert cfg_off.resolve_transfer_flags() == (False, False, False)

        cfg_linked = AppConfig.from_mapping({"simulation": {"require_open_transfers": False}})
        assert cfg_linked.resolve_transfer_flags() == (False, False, False)


class TestMarketState:
    def test_clock_normalization_skew_and_invalidation(self) -> None:
        state = MarketState(update_rate_window_ms=1000)
        state.set_clock_offset(ExchangeId.BINANCE, 250)
        state.set_clock_offset(ExchangeId.BYBIT, -150)

        q_bin = make_quote(ExchangeId.BINANCE, ts_ms=10_250)
        q_byb = make_quote(ExchangeId.BYBIT, ts_ms=9_850)
        state.update_quote(q_bin)
        state.update_quote(q_byb)

        assert state.normalize_quote_timestamp_ms(q_bin) == 10_000
        assert state.quote_skew_ms(q_bin, q_byb) == 0
        assert state.is_quote_fresh(q_bin, max_age_ms=500, now_ms=10_400)
        assert not state.is_quote_fresh(q_bin, max_age_ms=300, now_ms=10_400)

        snap = state.snapshot()
        state.invalidate_symbol_exchange("SOL/USDT", ExchangeId.BYBIT)
        assert state.get_quote("SOL/USDT", ExchangeId.BYBIT) is None
        assert snap.get_quote("SOL/USDT", ExchangeId.BYBIT) == q_byb

        state.invalidate_exchange(ExchangeId.BINANCE)
        assert state.get_quote("SOL/USDT", ExchangeId.BINANCE) is None

    def test_l2_update_rate_window_and_liquidity_consumption(self) -> None:
        state = MarketState(update_rate_window_ms=1000)
        state.set_clock_offset(ExchangeId.BINANCE, 5000)
        book = make_book(
            bids=[("100.0", "2.0"), ("99.5", "3.0")],
            asks=[("100.1", "1.5"), ("100.2", "3.5")],
            ts_ms=60_000,
        )
        state.update_quote(make_quote(bid="100.0", ask="100.1", bid_vol="2.0", ask_vol="1.5", ts_ms=60_000))
        state.update_orderbook(book)
        state.update_orderbook(replace(book, timestamp_ms=60_200))
        assert state.get_l2_update_rate("SOL/USDT", now_ms=55_200) == Decimal("2")
        assert state.get_l2_update_rate("SOL/USDT", now_ms=57_000) == Decimal("0")

        # Partial and multi-level ask liquidity consumption updates book and quote BBO.
        state.consume_liquidity(ExchangeId.BINANCE, "SOL/USDT", Side.BUY, Decimal("2.0"))
        updated_book = state.get_orderbook("SOL/USDT", ExchangeId.BINANCE)
        updated_quote = state.get_quote("SOL/USDT", ExchangeId.BINANCE)
        assert updated_book is not None and updated_book.asks == ((Decimal("100.2"), Decimal("3.0")),)
        assert updated_quote is not None and updated_quote.ask_price == Decimal("100.2")
        assert updated_quote.ask_volume == Decimal("3.0")
        assert MAX_L2_UPDATE_WINDOW_SAMPLES == 10_000


class TestExchangeRulesRegistry:
    def test_step_lcm_quantization_and_validation(self) -> None:
        assert _decimal_step_lcm(Decimal("0.01"), Decimal("0.05")) == Decimal("0.05")
        assert _decimal_step_lcm(Decimal("0.1"), Decimal("0.25")) == Decimal("0.5")

        registry = ExchangeRulesRegistry()
        registry.update_symbol_rules(
            SymbolTradingRules(
                exchange=ExchangeId.BINANCE,
                symbol="SOL/USDT",
                tick_size=Decimal("0.01"),
                step_size=Decimal("0.1"),
                min_qty=Decimal("0.1"),
                min_notional=Decimal("10"),
            )
        )
        registry.update_symbol_rules(
            SymbolTradingRules(
                exchange=ExchangeId.BYBIT,
                symbol="SOL/USDT",
                tick_size=Decimal("0.05"),
                step_size=Decimal("0.25"),
                min_qty=Decimal("0.25"),
                min_notional=Decimal("10"),
            )
        )
        sized = registry.round_arbitrage_sizing(
            buy_exchange=ExchangeId.BINANCE,
            sell_exchange=ExchangeId.BYBIT,
            pair="SOL/USDT",
            raw_qty=Decimal("0.73"),
            buy_price=Decimal("100.006"),
            sell_price=Decimal("100.54"),
        )
        assert sized.error is None
        assert sized.buy_qty == sized.sell_qty == Decimal("0.5")
        assert sized.buy_limit_price == Decimal("100.01")
        assert sized.sell_limit_price == Decimal("100.5")

        tiny = registry.round_arbitrage_sizing(
            buy_exchange=ExchangeId.BINANCE,
            sell_exchange=ExchangeId.BYBIT,
            pair="SOL/USDT",
            raw_qty=Decimal("0.05"),
            buy_price=Decimal("10"),
            sell_price=Decimal("11"),
        )
        assert tiny.error is not None

    def test_transfer_networks_aliases_overrides_and_blocks(self) -> None:
        assert canonicalize_network_name("STATEMINT") == "DOTAH"
        assert canonicalize_network_name("Arbitrum One") == "ARBITRUM"

        registry = ExchangeRulesRegistry(block_on_suspended_transfers=True)
        # Missing wallets fail closed when require_known_wallets=True.
        missing = registry.check_transfer(
            asset="DOT",
            from_exchange=ExchangeId.BINANCE,
            to_exchange=ExchangeId.BYBIT,
            amount=Decimal("5"),
            require_known_wallets=True,
        )
        assert not missing.allowed and missing.block_code is TransferBlockCode.WALLET_NOT_SYNCED

        registry.update_wallet_rules(
            CoinTransferRules(
                exchange=ExchangeId.BINANCE,
                asset="DOT",
                networks=(CoinNetworkInfo("STATEMINT", withdraw_fee=Decimal("0.1"), min_withdraw=Decimal("1")),),
            )
        )
        registry.update_wallet_rules(
            CoinTransferRules(
                exchange=ExchangeId.BYBIT,
                asset="DOT",
                networks=(CoinNetworkInfo("DOTAH"),),
                withdraw_status_known=False,
            )
        )
        ok = registry.check_transfer(
            asset="DOT",
            from_exchange=ExchangeId.BINANCE,
            to_exchange=ExchangeId.BYBIT,
            amount=Decimal("5"),
            enforce_min_withdraw=True,
        )
        assert ok.allowed and ok.network == "DOTAH" and ok.withdraw_fee_asset == Decimal("0.1")

        # Override fee on Bybit -> Binance (Bybit unknown withdraw falls back to deposit-enabled + override).
        registry.replace_withdrawal_fee_overrides({(ExchangeId.BYBIT, "DOT", "DOTAH"): Decimal("0.15")})
        byb_to_bin = registry.check_transfer(
            asset="DOT",
            from_exchange=ExchangeId.BYBIT,
            to_exchange=ExchangeId.BINANCE,
            amount=Decimal("5"),
        )
        assert byb_to_bin.allowed and byb_to_bin.withdraw_fee_asset == Decimal("0.15")

        # Wallet override can suspend deposits/withdrawals deterministically.
        registry.replace_wallet_overrides(
            parse_wallet_overrides_mapping({"bybit": {"DOT": {"deposit": False, "withdraw": False}}})
        )
        blocked = registry.is_pair_transferable(
            pair="DOT/USDT",
            buy_exchange=ExchangeId.BINANCE,
            sell_exchange=ExchangeId.BYBIT,
        )
        assert not blocked.allowed and blocked.block_code is TransferBlockCode.DEPOSIT_SUSPENDED
