"""Exchange trading filters (tick/lot/notional) and deposit/withdrawal transfer rules.

Pure domain module: strictly decimal.Decimal (zero float, zero blocking I/O).
"""

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal
from typing import Any

from arb_bot.core.errors import TransferBlockCode
from arb_bot.core.types import (
    ONE,
    PRICE_QUANTIZE,
    VOLUME_QUANTIZE,
    ZERO,
    ExchangeId,
    split_pair,
    to_strict_decimal,
)

DEFAULT_STEP_SIZE = VOLUME_QUANTIZE
DEFAULT_TICK_SIZE = PRICE_QUANTIZE

# Canonical chain mapping across exchanges (e.g. Binance <-> Bybit network names)
_NETWORK_ALIASES: dict[str, str] = {
    "ARBI": "ARBITRUM",
    "ARBITRUM": "ARBITRUM",
    "ARBITRUMONE": "ARBITRUM",
    "AVAXC": "AVAXC",
    "CAVAX": "AVAXC",
    "APT": "APTOS",
    "APTOS": "APTOS",
    "BSC": "BSC",
    "BEP20": "BSC",
    "ETH": "ETH",
    "ERC20": "ETH",
    "KAIA": "KAIA",
    "KLAY": "KAIA",
    "MATIC": "POLYGON",
    "POLYGON": "POLYGON",
    "OP": "OPTIMISM",
    "OPTIMISM": "OPTIMISM",
    "SOL": "SOL",
    "SOLANA": "SOL",
    "TRX": "TRC20",
    "TRC20": "TRC20",
    "TON": "TON",
    "RUNE": "RUNE",
    "THORCHAIN": "RUNE",
    "BASE": "BASE",
    "NEAR": "NEAR",
    "BNB": "BEP2",
    "BEP2": "BEP2",
    "STATEMINT": "DOTAH",
    "DOTAH": "DOTAH",
}

# Approximate block time in milliseconds per canonical network for realistic transfer delays
_NETWORK_BLOCK_MS: dict[str, int] = {
    "SOL": 500,
    "BSC": 3000,
    "ARBITRUM": 1000,
    "OPTIMISM": 2000,
    "BASE": 2000,
    "POLYGON": 2200,
    "TRC20": 3000,
    "TON": 5000,
    "AVAXC": 2000,
    "APTOS": 1000,
    "NEAR": 1200,
    "RUNE": 6000,
    "ETH": 12000,
    "DOTAH": 6000,
}


def canonicalize_network_name(raw_network: str) -> str:
    """Normalize exchange-specific chain identifiers to a shared canonical name."""
    cleaned = "".join(ch for ch in raw_network.upper() if ch.isalnum())
    return _NETWORK_ALIASES.get(cleaned, cleaned)


def _quantize_down_step(value: Decimal, step: Decimal) -> Decimal:
    """Floor `value` to an exact non-negative multiple of `step`."""
    if value <= ZERO:
        return ZERO
    if step <= ZERO:
        return value
    units = (value / step).to_integral_value(rounding=ROUND_DOWN)
    return (units * step).normalize() if units > ZERO else ZERO


def _quantize_nearest_step(value: Decimal, step: Decimal) -> Decimal:
    """Round `value` to the nearest multiple of `step`."""
    if value <= ZERO or step <= ZERO:
        return ZERO
    units = (value / step).to_integral_value(rounding=ROUND_HALF_UP)
    return (units * step).normalize() if units > ZERO else ZERO


def _decimal_step_lcm(step_a: Decimal, step_b: Decimal) -> Decimal:
    """Return the exact Decimal least common multiple of two positive step sizes."""
    if step_a <= ZERO:
        return step_b
    if step_b <= ZERO:
        return step_a
    norm_a = step_a.normalize()
    norm_b = step_b.normalize()
    exp_a = norm_a.as_tuple().exponent
    exp_b = norm_b.as_tuple().exponent
    if not isinstance(exp_a, int) or not isinstance(exp_b, int):
        return max(norm_a, norm_b)
    min_exp = min(exp_a, exp_b)
    scale = ONE.scaleb(-min_exp)
    int_a = int((norm_a * scale).to_integral_exact())
    int_b = int((norm_b * scale).to_integral_exact())
    return (Decimal(math.lcm(int_a, int_b)) / scale).normalize()


@dataclass(frozen=True, slots=True)
class SymbolTradingRules:
    """Per-exchange spot symbol filters (tickSize, stepSize, minQty, minNotional)."""

    exchange: ExchangeId
    symbol: str
    status: str = "TRADING"
    tick_size: Decimal = DEFAULT_TICK_SIZE
    step_size: Decimal = DEFAULT_STEP_SIZE
    quote_precision: Decimal = DEFAULT_STEP_SIZE
    min_qty: Decimal = ZERO
    max_qty: Decimal | None = None
    min_notional: Decimal = ZERO
    max_notional: Decimal | None = None
    updated_at_ms: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "exchange", ExchangeId.parse(self.exchange))
        object.__setattr__(self, "symbol", self.symbol.strip().upper())

    @property
    def is_trading(self) -> bool:
        """Return True when the exchange allows active order placement on this symbol."""
        return self.status.strip().upper() in {"TRADING", "ONLINE", "ACTIVE"}

    def round_qty(self, qty: Decimal) -> Decimal:
        """Floor `qty` to the exchange's `step_size` lot increment."""
        return _quantize_down_step(qty, self.step_size)

    def round_price(self, price: Decimal, *, round_down: bool = True) -> Decimal:
        """Quantize `price` to the exchange's `tick_size` price increment."""
        if round_down:
            return _quantize_down_step(price, self.tick_size)
        return _quantize_nearest_step(price, self.tick_size)

    def validate_order(self, qty: Decimal, price: Decimal) -> str | None:
        """Validate status, lot size, and notional constraints; return error or None."""
        if not self.is_trading:
            return f"Symbol {self.symbol} on {self.exchange} is not trading (status={self.status})."
        if qty <= ZERO:
            return f"Rounded quantity is zero on {self.exchange} (step_size={self.step_size})."
        if self.min_qty > ZERO and qty < self.min_qty:
            return (
                f"Order qty {qty} on {self.exchange} below min_qty {self.min_qty} "
                f"for {self.symbol}."
            )
        if self.max_qty is not None and qty > self.max_qty:
            return (
                f"Order qty {qty} on {self.exchange} exceeds max_qty {self.max_qty} "
                f"for {self.symbol}."
            )
        if price <= ZERO:
            return f"Order price must be positive on {self.exchange}."
        notional = qty * price
        if self.min_notional > ZERO and notional < self.min_notional:
            return (
                f"Order notional {notional} USDT on {self.exchange} below "
                f"min_notional {self.min_notional} for {self.symbol}."
            )
        if self.max_notional is not None and notional > self.max_notional:
            return (
                f"Order notional {notional} USDT on {self.exchange} exceeds "
                f"max_notional {self.max_notional} for {self.symbol}."
            )
        return None


@dataclass(frozen=True, slots=True)
class CoinNetworkInfo:
    """Deposit/withdrawal availability and fee parameters for one asset on one chain."""

    network: str
    deposit_enabled: bool = True
    withdraw_enabled: bool = True
    withdraw_fee: Decimal = ZERO
    min_withdraw: Decimal = ZERO
    min_confirm: int = 1

    @property
    def canonical_network(self) -> str:
        """Normalized chain identifier for cross-exchange matching."""
        return canonicalize_network_name(self.network)


@dataclass(frozen=True, slots=True)
class CoinTransferRules:
    """Deposit and withdrawal status for an asset on a specific exchange."""

    exchange: ExchangeId
    asset: str
    deposit_enabled: bool = True
    withdraw_enabled: bool = True
    networks: tuple[CoinNetworkInfo, ...] = ()
    withdraw_status_known: bool = True
    updated_at_ms: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "exchange", ExchangeId.parse(self.exchange))
        object.__setattr__(self, "asset", self.asset.strip().upper())


@dataclass(frozen=True, slots=True)
class TransferCheckResult:
    """Outcome of checking whether an inter-exchange rebalance transfer can proceed."""

    allowed: bool
    block_code: TransferBlockCode | None = None
    reason: str | None = None
    network: str | None = None
    withdraw_fee_asset: Decimal = ZERO
    estimated_delay_ms: int = 0


@dataclass(frozen=True, slots=True)
class MatchedOrderSizing:
    """Exchange-compliant rounded order quantities and prices for both arbitrage legs."""

    buy_qty: Decimal
    sell_qty: Decimal
    buy_limit_price: Decimal
    sell_limit_price: Decimal
    error: str | None = None


def parse_wallet_overrides_mapping(raw_overrides: Mapping[str, Any]) -> list[CoinTransferRules]:
    """Parse static wallet deposit/withdrawal overrides from configuration mapping."""
    parsed: list[CoinTransferRules] = []
    for ex_name, assets_map in raw_overrides.items():
        if not isinstance(assets_map, Mapping):
            continue
        ex_id = ExchangeId.parse(str(ex_name))
        for asset_name, flags in assets_map.items():
            if not isinstance(flags, Mapping):
                continue
            parsed.append(
                CoinTransferRules(
                    exchange=ex_id,
                    asset=str(asset_name).upper(),
                    deposit_enabled=bool(flags.get("deposit", True)),
                    withdraw_enabled=bool(flags.get("withdraw", True)),
                    withdraw_status_known=True,
                )
            )
    return parsed


class ExchangeRulesRegistry:
    """In-memory registry of symbol trading filters and wallet deposit/withdraw statuses."""

    def __init__(
        self,
        *,
        assume_withdraw_matches_deposit_when_unknown: bool = True,
        default_exchange_withdraw_processing_ms: int = 90_000,
        block_on_suspended_transfers: bool = True,
    ) -> None:
        self._symbol_rules: dict[tuple[ExchangeId, str], SymbolTradingRules] = {}
        self._wallet_rules: dict[tuple[ExchangeId, str], CoinTransferRules] = {}
        self._wallet_overrides: dict[tuple[ExchangeId, str], CoinTransferRules] = {}
        self._withdrawal_fee_overrides: dict[tuple[ExchangeId, str, str], Decimal] = {}
        self._assume_withdraw_matches_deposit_when_unknown = bool(
            assume_withdraw_matches_deposit_when_unknown
        )
        self._default_withdraw_processing_ms = max(0, default_exchange_withdraw_processing_ms)
        self._block_on_suspended_transfers = bool(block_on_suspended_transfers)

    @property
    def block_on_suspended_transfers(self) -> bool:
        """Whether suspended deposits/withdrawals block transfers and pair eligibility."""
        return self._block_on_suspended_transfers

    def set_block_on_suspended_transfers(self, enabled: bool) -> None:
        """Dynamically update whether suspended wallet transfers block execution."""
        self._block_on_suspended_transfers = bool(enabled)

    def replace_wallet_overrides(self, overrides: Sequence[CoinTransferRules]) -> None:
        """Atomically replace static config wallet overrides."""
        self._wallet_overrides = {
            (rule.exchange, rule.asset): rule
            for rule in overrides
        }

    def replace_withdrawal_fee_overrides(
        self,
        overrides: (
            Mapping[tuple[ExchangeId, str, str], Decimal]
            | Mapping[tuple[str, str, str], Decimal]
        ),
    ) -> None:
        """Atomically replace flat withdrawal fee overrides keyed by (exchange, asset, network)."""
        updated: dict[tuple[ExchangeId, str, str], Decimal] = {}
        for (ex, asset, net), fee in overrides.items():
            parsed_fee = to_strict_decimal(fee, f"withdrawal_fee_overrides[{ex}][{asset}][{net}]")
            if parsed_fee < ZERO:
                raise ValueError("Withdrawal fee override must be non-negative.")
            key = (ExchangeId.parse(ex), asset.upper(), canonicalize_network_name(net))
            updated[key] = parsed_fee
        self._withdrawal_fee_overrides = updated

    def get_withdrawal_fee_override(
        self,
        exchange: ExchangeId | str,
        asset: str,
        network: str | None = None,
    ) -> Decimal | None:
        """Return configured flat withdrawal fee override for `(exchange, asset, network?)`."""
        ex_key = ExchangeId.parse(exchange)
        asset_key = asset.upper()
        if network is not None:
            return self._withdrawal_fee_overrides.get(
                (ex_key, asset_key, canonicalize_network_name(network))
            )
        matching = [
            fee
            for (ex, ast, _net), fee in self._withdrawal_fee_overrides.items()
            if ex == ex_key and ast == asset_key
        ]
        return min(matching) if matching else None

    def update_symbol_rules(self, rules: SymbolTradingRules) -> None:
        """Store or refresh symbol trading rules for `(exchange, symbol)`."""
        self._symbol_rules[(rules.exchange, rules.symbol)] = rules

    def update_wallet_rules(self, rules: CoinTransferRules) -> None:
        """Store or refresh live wallet deposit/withdrawal rules for `(exchange, asset)`."""
        self._wallet_rules[(rules.exchange, rules.asset)] = rules

    def set_wallet_override(self, rules: CoinTransferRules) -> None:
        """Set a static config/manual override for `(exchange, asset)` transfer status."""
        self._wallet_overrides[(rules.exchange, rules.asset)] = rules

    def clear_live_rules(self) -> None:
        """Clear dynamically fetched rules while keeping static config overrides."""
        self._symbol_rules.clear()
        self._wallet_rules.clear()

    def get_symbol_rules(
        self,
        exchange: ExchangeId | str,
        symbol: str,
    ) -> SymbolTradingRules | None:
        """Return trading rules for `(exchange, symbol)`, if available."""
        return self._symbol_rules.get((ExchangeId.parse(exchange), symbol.upper()))

    def get_wallet_rules(
        self,
        exchange: ExchangeId | str,
        asset: str,
    ) -> CoinTransferRules | None:
        """Return effective wallet status (override takes precedence over live)."""
        key = (ExchangeId.parse(exchange), asset.upper())
        return self._wallet_overrides.get(key) or self._wallet_rules.get(key)

    def list_symbol_rules(self) -> list[SymbolTradingRules]:
        """Return all stored symbol rules."""
        return list(self._symbol_rules.values())

    def list_wallet_rules(self) -> list[CoinTransferRules]:
        """Return all effective wallet rules (overrides merged over live)."""
        merged = dict(self._wallet_rules)
        merged.update(self._wallet_overrides)
        return list(merged.values())

    def round_arbitrage_sizing(
        self,
        *,
        buy_exchange: ExchangeId | str,
        sell_exchange: ExchangeId | str,
        pair: str,
        raw_qty: Decimal,
        buy_price: Decimal,
        sell_price: Decimal,
    ) -> MatchedOrderSizing:
        """Quantize arbitrage quantities & limit prices to both exchanges' filters."""
        buy_ex = ExchangeId.parse(buy_exchange)
        sell_ex = ExchangeId.parse(sell_exchange)
        buy_rules = self.get_symbol_rules(buy_ex, pair)
        sell_rules = self.get_symbol_rules(sell_ex, pair)

        step_buy = buy_rules.step_size if buy_rules is not None else DEFAULT_STEP_SIZE
        step_sell = sell_rules.step_size if sell_rules is not None else DEFAULT_STEP_SIZE
        common_step = _decimal_step_lcm(step_buy, step_sell)

        qty = _quantize_down_step(raw_qty, common_step)
        if buy_rules is not None:
            qty = buy_rules.round_qty(qty)
        if sell_rules is not None:
            qty = sell_rules.round_qty(qty)

        buy_limit_price = (
            buy_rules.round_price(buy_price, round_down=False)
            if buy_rules is not None
            else buy_price
        )
        sell_limit_price = (
            sell_rules.round_price(sell_price, round_down=False)
            if sell_rules is not None
            else sell_price
        )

        if buy_rules is not None:
            err = buy_rules.validate_order(qty, buy_limit_price)
            if err is not None:
                return MatchedOrderSizing(qty, qty, buy_limit_price, sell_limit_price, error=err)
        if sell_rules is not None:
            err = sell_rules.validate_order(qty, sell_limit_price)
            if err is not None:
                return MatchedOrderSizing(qty, qty, buy_limit_price, sell_limit_price, error=err)

        if qty <= ZERO:
            return MatchedOrderSizing(
                ZERO,
                ZERO,
                buy_limit_price,
                sell_limit_price,
                error=f"Rounded quantity is zero for {pair}.",
            )

        return MatchedOrderSizing(
            buy_qty=qty,
            sell_qty=qty,
            buy_limit_price=buy_limit_price,
            sell_limit_price=sell_limit_price,
            error=None,
        )

    def _effective_withdraw_enabled(self, rules: CoinTransferRules) -> bool:
        if rules.withdraw_status_known:
            return rules.withdraw_enabled
        if self._assume_withdraw_matches_deposit_when_unknown:
            return rules.deposit_enabled
        return True

    def _check_exchange_level_blocks(
        self,
        *,
        asset_key: str,
        from_key: ExchangeId,
        to_key: ExchangeId,
        from_rules: CoinTransferRules | None,
        to_rules: CoinTransferRules | None,
        require_known_wallets: bool,
    ) -> TransferCheckResult | None:
        if not self._block_on_suspended_transfers:
            return None
        if require_known_wallets and from_rules is None:
            return TransferCheckResult(
                allowed=False,
                block_code=TransferBlockCode.WALLET_NOT_SYNCED,
                reason=(
                    f"Rebalance blocked: {asset_key} wallet status not yet synced on {from_key}"
                ),
            )
        if require_known_wallets and to_rules is None:
            return TransferCheckResult(
                allowed=False,
                block_code=TransferBlockCode.WALLET_NOT_SYNCED,
                reason=(
                    f"Rebalance blocked: {asset_key} wallet status not yet synced on {to_key}"
                ),
            )
        if from_rules is not None and not self._effective_withdraw_enabled(from_rules):
            return TransferCheckResult(
                allowed=False,
                block_code=TransferBlockCode.WITHDRAW_SUSPENDED,
                reason=(
                    f"Rebalance blocked: {asset_key} withdrawals suspended on {from_key}"
                ),
            )
        if to_rules is not None and not to_rules.deposit_enabled:
            return TransferCheckResult(
                allowed=False,
                block_code=TransferBlockCode.DEPOSIT_SUSPENDED,
                reason=(
                    f"Rebalance blocked: {asset_key} deposits suspended on {to_key}"
                ),
            )
        return None

    def _is_source_network_withdrawable(
        self,
        from_rules: CoinTransferRules,
        src_net: CoinNetworkInfo,
    ) -> bool:
        if from_rules.withdraw_status_known:
            return src_net.withdraw_enabled
        if self._assume_withdraw_matches_deposit_when_unknown:
            return src_net.deposit_enabled
        return True

    def _find_matching_network_candidates(
        self,
        *,
        from_rules: CoinTransferRules,
        to_rules: CoinTransferRules,
        amount: Decimal,
        enforce_min_withdraw: bool,
    ) -> tuple[list[tuple[CoinNetworkInfo, CoinNetworkInfo]], Decimal | None]:
        to_by_chain: dict[str, list[CoinNetworkInfo]] = {}
        for net in to_rules.networks:
            to_by_chain.setdefault(net.canonical_network, []).append(net)

        candidates: list[tuple[CoinNetworkInfo, CoinNetworkInfo]] = []
        min_withdraw_floor: Decimal | None = None
        for src_net in from_rules.networks:
            if self._block_on_suspended_transfers and not self._is_source_network_withdrawable(
                from_rules, src_net
            ):
                continue
            active_dst_nets = [
                dst_net
                for dst_net in to_by_chain.get(src_net.canonical_network, [])
                if not self._block_on_suspended_transfers or dst_net.deposit_enabled
            ]
            if not active_dst_nets:
                continue
            if enforce_min_withdraw and src_net.min_withdraw > ZERO and amount < src_net.min_withdraw:
                if min_withdraw_floor is None or src_net.min_withdraw < min_withdraw_floor:
                    min_withdraw_floor = src_net.min_withdraw
                continue
            for dst_net in active_dst_nets:
                candidates.append((src_net, dst_net))
        return candidates, min_withdraw_floor

    def _select_best_network_route(
        self,
        *,
        asset_key: str,
        from_key: ExchangeId,
        amount: Decimal,
        fallback_delay_ms: int,
        fallback_fee_pct: Decimal,
        candidates: Sequence[tuple[CoinNetworkInfo, CoinNetworkInfo]],
    ) -> TransferCheckResult:
        def _effective_candidate_fee(src_net: CoinNetworkInfo) -> Decimal:
            if src_net.withdraw_fee > ZERO:
                return src_net.withdraw_fee
            override_fee = self.get_withdrawal_fee_override(
                from_key,
                asset_key,
                src_net.network,
            )
            if override_fee is not None:
                return override_fee
            return amount * fallback_fee_pct

        best_src, best_dst = min(
            candidates,
            key=lambda pair_nets: (
                _effective_candidate_fee(pair_nets[0]),
                pair_nets[1].min_confirm,
            ),
        )
        canon = best_src.canonical_network
        block_ms = _NETWORK_BLOCK_MS.get(canon, 5_000)
        confirms = max(best_dst.min_confirm, 1)
        chain_delay_ms = self._default_withdraw_processing_ms + (confirms * block_ms)
        effective_delay_ms = (
            max(fallback_delay_ms, chain_delay_ms) if fallback_delay_ms > 0 else chain_delay_ms
        )
        return TransferCheckResult(
            allowed=True,
            block_code=None,
            reason=None,
            network=canon,
            withdraw_fee_asset=_effective_candidate_fee(best_src),
            estimated_delay_ms=effective_delay_ms,
        )

    def check_transfer(
        self,
        *,
        asset: str,
        from_exchange: ExchangeId | str,
        to_exchange: ExchangeId | str,
        amount: Decimal,
        fallback_delay_ms: int = 300_000,
        fallback_fee_pct: Decimal = ZERO,
        require_known_wallets: bool = False,
        enforce_min_withdraw: bool = True,
    ) -> TransferCheckResult:
        """Verify whether `asset` can be withdrawn from `from_exchange` and deposited to `to_exchange`."""
        asset_key = asset.upper()
        from_key = ExchangeId.parse(from_exchange)
        to_key = ExchangeId.parse(to_exchange)

        from_rules = self.get_wallet_rules(from_key, asset_key)
        to_rules = self.get_wallet_rules(to_key, asset_key)

        blocked = self._check_exchange_level_blocks(
            asset_key=asset_key,
            from_key=from_key,
            to_key=to_key,
            from_rules=from_rules,
            to_rules=to_rules,
            require_known_wallets=require_known_wallets,
        )
        if blocked is not None:
            return blocked

        if from_rules is not None and to_rules is not None and from_rules.networks and to_rules.networks:
            candidates, min_withdraw_floor = self._find_matching_network_candidates(
                from_rules=from_rules,
                to_rules=to_rules,
                amount=amount,
                enforce_min_withdraw=enforce_min_withdraw,
            )
            if candidates:
                return self._select_best_network_route(
                    asset_key=asset_key,
                    from_key=from_key,
                    amount=amount,
                    fallback_delay_ms=fallback_delay_ms,
                    fallback_fee_pct=fallback_fee_pct,
                    candidates=candidates,
                )
            if self._block_on_suspended_transfers:
                if min_withdraw_floor is not None:
                    return TransferCheckResult(
                        allowed=False,
                        block_code=TransferBlockCode.BELOW_MIN_WITHDRAW,
                        reason=(
                            f"Rebalance blocked: amount {amount} {asset_key} below "
                            f"min_withdraw {min_withdraw_floor} on {from_key}"
                        ),
                    )
                return TransferCheckResult(
                    allowed=False,
                    block_code=TransferBlockCode.NO_COMMON_NETWORK,
                    reason=(
                        f"Rebalance blocked: no common active transfer network for {asset_key} "
                        f"({from_key} -> {to_key})"
                    ),
                )

        override_fallback = self.get_withdrawal_fee_override(from_key, asset_key, None)
        fallback_fee = (
            override_fallback if override_fallback is not None else (amount * fallback_fee_pct)
        )
        return TransferCheckResult(
            allowed=True,
            block_code=None,
            reason=None,
            network=None,
            withdraw_fee_asset=fallback_fee,
            estimated_delay_ms=fallback_delay_ms,
        )

    def is_pair_transferable(
        self,
        *,
        pair: str,
        buy_exchange: ExchangeId | str,
        sell_exchange: ExchangeId | str,
        sample_base_amount: Decimal = ONE,
        sample_quote_amount: Decimal = Decimal("50"),
        require_known_wallets: bool = False,
        enforce_min_withdraw: bool = False,
    ) -> TransferCheckResult:
        """Check whether both base (buy->sell) and quote (sell->buy) assets can be rebalanced."""
        try:
            base_asset, quote_asset = split_pair(pair)
        except ValueError as exc:
            return TransferCheckResult(
                allowed=False,
                block_code=TransferBlockCode.INVALID_PAIR,
                reason=str(exc),
            )

        base_check = self.check_transfer(
            asset=base_asset,
            from_exchange=buy_exchange,
            to_exchange=sell_exchange,
            amount=sample_base_amount,
            require_known_wallets=require_known_wallets,
            enforce_min_withdraw=enforce_min_withdraw,
        )
        if not base_check.allowed:
            return base_check

        quote_check = self.check_transfer(
            asset=quote_asset,
            from_exchange=sell_exchange,
            to_exchange=buy_exchange,
            amount=sample_quote_amount,
            require_known_wallets=require_known_wallets,
            enforce_min_withdraw=enforce_min_withdraw,
        )
        if not quote_check.allowed:
            return quote_check

        return TransferCheckResult(allowed=True)
