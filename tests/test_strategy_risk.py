"""Tests for ArbitrageStrategy, RiskManager, and TradeCooldownTracker."""

from __future__ import annotations

from decimal import Decimal

import pytest

from arb_bot.core.cooldown import TradeCooldownTracker
from arb_bot.core.errors import RiskRejectionCode
from arb_bot.core.exchange_rules import CoinNetworkInfo, CoinTransferRules, ExchangeRulesRegistry, SymbolTradingRules
from arb_bot.core.market_state import MarketState
from arb_bot.core.risk import RiskManager
from arb_bot.core.strategy import ArbitrageStrategy
from arb_bot.core.types import ExchangeId
from tests.conftest import make_book, make_quote, make_signal


class TestArbitrageStrategy:
    def test_decimal_spread_and_pnl_math_including_subcent_pairs(self) -> None:
        gross = ArbitrageStrategy.calculate_gross_spread(Decimal("100"), Decimal("100.5"))
        net = ArbitrageStrategy.calculate_net_spread(
            Decimal("100"), Decimal("100.5"), Decimal("0.001"), Decimal("0.001")
        )
        assert gross == Decimal("0.005")
        assert net == Decimal("0.003")

        # Sub-cent PEPE/USDT precision check.
        gross_pnl, fees, net_pnl = ArbitrageStrategy.calculate_expected_net_pnl(
            buy_price=Decimal("0.00001000"),
            sell_price=Decimal("0.00001010"),
            volume=Decimal("2500000"),
            buy_fee_rate=Decimal("0.001"),
            sell_fee_rate=Decimal("0.001"),
            slippage_buffer_bps=Decimal("1"),
        )
        assert gross_pnl == Decimal("0.25000000")
        assert fees == Decimal("0.05025000")
        assert net_pnl == Decimal("0.19725000")

        strategy = ArbitrageStrategy(
            min_spread_pct="0.02",
            trade_size_usdt="25",
            min_profit_threshold_usdt="0.002",
            slippage_buffer_bps="1",
        )
        state = MarketState()
        state.update_quote(
            make_quote(ExchangeId.BINANCE, "PEPE/USDT", "0.00000999", "0.00001000", ask_vol="5000000", ts_ms=10_000)
        )
        state.update_quote(
            make_quote(ExchangeId.BYBIT, "PEPE/USDT", "0.00001005", "0.00001006", bid_vol="5000000", ts_ms=10_000)
        )
        signal = strategy.evaluate(state, "PEPE/USDT", now_ms=10_100)
        assert signal is not None
        assert signal.buy_exchange is ExchangeId.BINANCE
        assert signal.sell_exchange is ExchangeId.BYBIT
        assert signal.buy_price == Decimal("0.00001000")

    def test_bidirectional_route_l2_vwap_marginal_and_depth_cushion(self) -> None:
        strategy = ArbitrageStrategy(
            min_spread_pct="0.02",
            trade_size_usdt="100",
            min_depth_multiplier="1.2",
        )
        state = MarketState()
        # Better ask is on Bybit, better bid is on Binance.
        state.update_quote(
            make_quote(ExchangeId.BYBIT, "SOL/USDT", "99.9", "100.0", ask_vol="2", ts_ms=5000)
        )
        state.update_quote(
            make_quote(ExchangeId.BINANCE, "SOL/USDT", "100.8", "100.9", bid_vol="2", ts_ms=5000)
        )
        # Depth cushion requires 1.2 * 100 / 100 = 1.2 SOL;
        # L2 ask has 0.5 at 100.0 and 1.0 at 100.7 (marginal leg too expensive).
        state.update_orderbook(
            make_book(
                ExchangeId.BYBIT,
                "SOL/USDT",
                bids=[("99.9", "5")],
                asks=[("100.0", "0.5"), ("100.7", "2.0")],
                ts_ms=5000,
            )
        )
        state.update_orderbook(
            make_book(
                ExchangeId.BINANCE,
                "SOL/USDT",
                bids=[("100.8", "2.0")],
                asks=[("100.9", "5")],
                ts_ms=5000,
            )
        )
        # Marginal ask 100.7 vs 100.8 fails 0.20% round-trip fee hurdle.
        assert strategy.evaluate(state, "SOL/USDT", now_ms=5000) is None
        assert strategy.get_rejection_counts(reset=True).get("spread_below_hurdle", 0) >= 1

        # Deepen second level at 100.1 -> VWAP & marginal both clear hurdle.
        state.update_orderbook(
            make_book(
                ExchangeId.BYBIT,
                "SOL/USDT",
                bids=[("99.9", "5")],
                asks=[("100.0", "0.5"), ("100.1", "2.0")],
                ts_ms=5100,
            )
        )
        signal = strategy.evaluate(state, "SOL/USDT", now_ms=5100)
        assert signal is not None
        assert signal.buy_exchange is ExchangeId.BYBIT
        assert signal.sell_exchange is ExchangeId.BINANCE
        assert signal.buy_price == Decimal("100.1")

    def test_stale_skew_and_l2_staleness_rejections(self) -> None:
        strategy = ArbitrageStrategy(
            min_spread_pct="0.02",
            max_quote_age_ms=1000,
            max_quote_skew_ms=300,
            min_depth_multiplier="1.1",
        )
        state = MarketState()
        state.update_quote(make_quote(ExchangeId.BINANCE, bid="99.9", ask="100.0", ts_ms=10_000))
        state.update_quote(make_quote(ExchangeId.BYBIT, bid="101.0", ask="101.1", ts_ms=10_500))
        # Skew = 500 > 300ms
        assert strategy.evaluate(state, "SOL/USDT", now_ms=10_600) is None
        assert strategy.get_rejection_counts(reset=True).get("quote_skew", 0) >= 1

        # Fix skew, insert stale L2 book -> rejected (min_depth_multiplier=1.1 fails closed).
        state.update_quote(make_quote(ExchangeId.BINANCE, bid="99.9", ask="100.0", ts_ms=10_400))
        state.update_orderbook(make_book(ExchangeId.BINANCE, ts_ms=8_000))
        assert strategy.evaluate(state, "SOL/USDT", now_ms=10_600) is None
        assert sum(strategy.get_rejection_counts(reset=True).values()) >= 1

    def test_inventory_skew_and_wallet_transfer_gating(self) -> None:
        rules = ExchangeRulesRegistry()
        rules.update_symbol_rules(
            SymbolTradingRules(
                exchange=ExchangeId.BINANCE,
                symbol="RUNE/USDT",
                tick_size=Decimal("0.001"),
                step_size=Decimal("0.1"),
            )
        )
        rules.update_symbol_rules(
            SymbolTradingRules(
                exchange=ExchangeId.BYBIT,
                symbol="RUNE/USDT",
                tick_size=Decimal("0.001"),
                step_size=Decimal("0.1"),
            )
        )
        rules.update_wallet_rules(
            CoinTransferRules(
                exchange=ExchangeId.BINANCE,
                asset="RUNE",
                withdraw_enabled=False,
                networks=(CoinNetworkInfo("RUNE", withdraw_enabled=False),),
            )
        )
        rules.update_wallet_rules(
            CoinTransferRules(
                exchange=ExchangeId.BYBIT,
                asset="RUNE",
                networks=(CoinNetworkInfo("RUNE"),),
            )
        )

        strategy = ArbitrageStrategy(
            min_spread_pct="0.02",
            inventory_skew_max_bps="3",
            rules_registry=rules,
            require_open_transfers=True,
        )
        # Buying where we already have surplus raises hurdle; buying where scarce lowers toward 0% floor.
        balances = {
            ExchangeId.BINANCE: {"RUNE": Decimal("100")},
            ExchangeId.BYBIT: {"RUNE": Decimal("0")},
        }
        assert strategy.get_effective_min_spread_pct(
            "RUNE/USDT", ExchangeId.BINANCE, ExchangeId.BYBIT, balances
        ) == Decimal("0.05")
        assert strategy.get_effective_min_spread_pct(
            "RUNE/USDT", ExchangeId.BYBIT, ExchangeId.BINANCE, balances
        ) == Decimal("0.00")

        state = MarketState()
        state.update_quote(
            make_quote(ExchangeId.BINANCE, "RUNE/USDT", "0.999", "1.000", ask_vol="500", ts_ms=1000)
        )
        state.update_quote(make_quote(ExchangeId.BYBIT, "RUNE/USDT", "1.010", "1.011", bid_vol="500", ts_ms=1000))
        # Transferring RUNE from Binance (withdraw suspended) -> Bybit is blocked.
        assert strategy.evaluate(state, "RUNE/USDT", now_ms=1000) is None
        assert strategy.get_rejection_counts().get("WALLET_SUSPENDED", 0) >= 1


class TestRiskAndCooldown:
    def test_risk_manager_check_does_not_mutate_state_until_commit(self) -> None:
        risk = RiskManager(
            min_spread_pct="0.02",
            max_trades_per_min=2,
            trade_size_usdt="25",
            min_profit_threshold_usdt="0.002",
        )
        sig = make_signal(spread_net_pct="0.05", estimated_profit_usdt="0.01")

        # Repeated pure checks must never increment rate-limit usage.
        for _ in range(5):
            assert risk.check(sig, now_ms=10_000).allowed

        risk.commit(10_000)
        risk.commit(20_000)
        blocked = risk.check(sig, now_ms=30_000)
        assert not blocked.allowed and blocked.code is RiskRejectionCode.RATE_LIMIT_EXCEEDED

        # Window expiry frees slots after 60s.
        assert risk.check(sig, now_ms=70_001).allowed

        low_spread = make_signal(spread_net_pct="0.01", estimated_profit_usdt="0.01")
        res_spread = risk.check(low_spread, now_ms=80_000)
        assert res_spread.code is RiskRejectionCode.SPREAD_BELOW_THRESHOLD

        low_profit = make_signal(spread_net_pct="0.05", estimated_profit_usdt="0.002")
        res_profit = risk.check(low_profit, now_ms=80_000)
        assert res_profit.code is RiskRejectionCode.PROFIT_BELOW_THRESHOLD

        bad_size = risk.check(sig, now_ms=80_000, trade_size_usdt="50")
        assert bad_size.code is RiskRejectionCode.INVALID_TRADE_SIZE

    def test_cooldown_tracker_handles_pair_same_quote_and_route_failure(self) -> None:
        tracker = TradeCooldownTracker(
            pair_cooldown_ms=1000,
            same_quote_cooldown_ms=5000,
            failure_cooldown_ms=4000,
        )
        sig1 = make_signal(buy_price="100.0", sell_price="100.5", ts_ms=10_000)
        assert not tracker.is_in_cooldown(sig1, 10_000)

        tracker.record_success(sig1, 10_000)
        assert tracker.is_in_cooldown(sig1, 10_500)  # pair cooldown

        # Pair cooldown expires at +1000ms, but same buy_price keeps same-quote cooldown until +5000ms.
        same_buy = make_signal(buy_price="100.0", sell_price="100.7", ts_ms=11_500)
        assert tracker.is_in_cooldown(same_buy, 11_500)

        both_moved = make_signal(buy_price="100.1", sell_price="100.7", ts_ms=11_500)
        assert not tracker.is_in_cooldown(both_moved, 11_500)

        # Failure cooldown is scoped to the exact directional route.
        tracker.record_failure(both_moved, 12_000)
        assert tracker.is_in_cooldown(both_moved, 13_000)
        reverse = make_signal(
            buy_exchange=ExchangeId.BYBIT,
            sell_exchange=ExchangeId.BINANCE,
            buy_price="99.0",
            sell_price="99.5",
        )
        assert not tracker.is_in_cooldown(reverse, 13_000)
        with pytest.raises(ValueError):
            TradeCooldownTracker(pair_cooldown_ms=-1)
