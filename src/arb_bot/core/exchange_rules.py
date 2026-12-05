"""Exchange trading filters (tick/lot/notional) and deposit/withdrawal transfer rules.

Pure domain module: strictly decimal.Decimal (zero float, zero blocking I/O).
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP

ZERO = Decimal("0")
ONE = Decimal("1")
DEFAULT_STEP_SIZE = Decimal("0.00000001")
DEFAULT_TICK_SIZE = Decimal("0.000000000001")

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


@dataclass(frozen=True)
class SymbolTradingRules:
    """Per-exchange spot symbol filters (tickSize, stepSize, minQty, minNotional)."""

    exchange: str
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


@dataclass(frozen=True)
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


@dataclass(frozen=True)
class CoinTransferRules:
    """Deposit and withdrawal status for an asset on a specific exchange."""

    exchange: str
    asset: str
    deposit_enabled: bool = True
    withdraw_enabled: bool = True
    networks: tuple[CoinNetworkInfo, ...] = ()
    withdraw_status_known: bool = True
    updated_at_ms: int = 0


@dataclass(frozen=True)
class TransferCheckResult:
    """Outcome of checking whether an inter-exchange rebalance transfer can proceed."""

    allowed: bool
    reason: str | None = None
    network: str | None = None
    withdraw_fee_asset: Decimal = ZERO
    estimated_delay_ms: int = 0


@dataclass(frozen=True)
class MatchedOrderSizing:
    """Exchange-compliant rounded order quantities and prices for both arbitrage legs."""

    buy_qty: Decimal
    sell_qty: Decimal
    buy_limit_price: Decimal
    sell_limit_price: Decimal
    error: str | None = None


class ExchangeRulesRegistry:
    """In-memory registry of symbol trading filters and wallet deposit/withdraw statuses."""

    def __init__(
        self,
        *,
        assume_withdraw_matches_deposit_when_unknown: bool = True,
        default_exchange_withdraw_processing_ms: int = 90_000,
        block_on_suspended_transfers: bool = True,
    ) -> None:
        self._symbol_rules: dict[tuple[str, str], SymbolTradingRules] = {}
        self._wallet_rules: dict[tuple[str, str], CoinTransferRules] = {}
        self._wallet_overrides: dict[tuple[str, str], CoinTransferRules] = {}
        self._withdrawal_fee_overrides: dict[tuple[str, str, str], Decimal] = {}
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
            (rule.exchange.lower(), rule.asset.upper()): rule
            for rule in overrides
        }

    def replace_withdrawal_fee_overrides(
        self,
        overrides: Mapping[tuple[str, str, str], Decimal],
    ) -> None:
        """Atomically replace flat withdrawal fee overrides keyed by (exchange, asset, network)."""
        updated: dict[tuple[str, str, str], Decimal] = {}
        for (ex, asset, net), fee in overrides.items():
            if isinstance(fee, (float, bool)) or not isinstance(fee, Decimal):
                raise ValueError("Withdrawal fee override must be a Decimal.")
            if fee < ZERO:
                raise ValueError("Withdrawal fee override must be non-negative.")
            key = (ex.lower(), asset.upper(), canonicalize_network_name(net))
            updated[key] = fee
        self._withdrawal_fee_overrides = updated

    def get_withdrawal_fee_override(
        self,
        exchange: str,
        asset: str,
        network: str | None = None,
    ) -> Decimal | None:
        """Return configured flat withdrawal fee override for `(exchange, asset, network?)`."""
        ex_key = exchange.lower()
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
        key = (rules.exchange.lower(), rules.symbol.upper())
        self._symbol_rules[key] = rules

    def update_wallet_rules(self, rules: CoinTransferRules) -> None:
        """Store or refresh live wallet deposit/withdrawal rules for `(exchange, asset)`."""
        key = (rules.exchange.lower(), rules.asset.upper())
        self._wallet_rules[key] = rules

    def set_wallet_override(self, rules: CoinTransferRules) -> None:
        """Set a static config/manual override for `(exchange, asset)` transfer status."""
        key = (rules.exchange.lower(), rules.asset.upper())
        self._wallet_overrides[key] = rules

    def clear_live_rules(self) -> None:
        """Clear dynamically fetched rules while keeping static config overrides."""
        self._symbol_rules.clear()
        self._wallet_rules.clear()

    def get_symbol_rules(self, exchange: str, symbol: str) -> SymbolTradingRules | None:
        """Return trading rules for `(exchange, symbol)`, if available."""
        return self._symbol_rules.get((exchange.lower(), symbol.upper()))

    def get_wallet_rules(self, exchange: str, asset: str) -> CoinTransferRules | None:
        """Return effective wallet status (override takes precedence over live)."""
        key = (exchange.lower(), asset.upper())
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
        buy_exchange: str,
        sell_exchange: str,
        pair: str,
        raw_qty: Decimal,
        buy_price: Decimal,
        sell_price: Decimal,
    ) -> MatchedOrderSizing:
        """Quantize arbitrage quantities & limit prices to both exchanges' filters."""
        buy_rules = self.get_symbol_rules(buy_exchange, pair)
        sell_rules = self.get_symbol_rules(sell_exchange, pair)

        step_buy = buy_rules.step_size if buy_rules is not None else DEFAULT_STEP_SIZE
        step_sell = sell_rules.step_size if sell_rules is not None else DEFAULT_STEP_SIZE
        common_step = max(step_buy, step_sell)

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

    def check_transfer(
        self,
        *,
        asset: str,
        from_exchange: str,
        to_exchange: str,
        amount: Decimal,
        fallback_delay_ms: int = 300_000,
        fallback_fee_pct: Decimal = ZERO,
        require_known_wallets: bool = False,
        enforce_min_withdraw: bool = True,
    ) -> TransferCheckResult:
        """Verify whether `asset` can be withdrawn from `from_exchange` and deposited to `to_exchange`."""
        asset_key = asset.upper()
        from_key = from_exchange.lower()
        to_key = to_exchange.lower()

        from_rules = self.get_wallet_rules(from_key, asset_key)
        to_rules = self.get_wallet_rules(to_key, asset_key)

        if self._block_on_suspended_transfers:
            if require_known_wallets and from_rules is None:
                return TransferCheckResult(
                    allowed=False,
                    reason=(
                        f"Rebalance blocked: {asset_key} wallet status not yet synced on {from_key}"
                    ),
                )
            if require_known_wallets and to_rules is None:
                return TransferCheckResult(
                    allowed=False,
                    reason=(
                        f"Rebalance blocked: {asset_key} wallet status not yet synced on {to_key}"
                    ),
                )
            if from_rules is not None and not self._effective_withdraw_enabled(from_rules):
                return TransferCheckResult(
                    allowed=False,
                    reason=(
                        f"Rebalance blocked: {asset_key} withdrawals suspended on {from_key}"
                    ),
                )
            if to_rules is not None and not to_rules.deposit_enabled:
                return TransferCheckResult(
                    allowed=False,
                    reason=(
                        f"Rebalance blocked: {asset_key} deposits suspended on {to_key}"
                    ),
                )

        # Match common active blockchain network when network lists are available
        if from_rules is not None and to_rules is not None and from_rules.networks and to_rules.networks:
            to_by_chain: dict[str, list[CoinNetworkInfo]] = {}
            for net in to_rules.networks:
                to_by_chain.setdefault(net.canonical_network, []).append(net)

            candidates: list[tuple[CoinNetworkInfo, CoinNetworkInfo]] = []
            min_withdraw_floor: Decimal | None = None
            for src_net in from_rules.networks:
                src_wd_ok = (
                    src_net.withdraw_enabled
                    if from_rules.withdraw_status_known
                    else (
                        src_net.deposit_enabled
                        if self._assume_withdraw_matches_deposit_when_unknown
                        else True
                    )
                )
                if self._block_on_suspended_transfers and not src_wd_ok:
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

            if not candidates and self._block_on_suspended_transfers:
                if min_withdraw_floor is not None:
                    return TransferCheckResult(
                        allowed=False,
                        reason=(
                            f"Rebalance blocked: amount {amount} {asset_key} below "
                            f"min_withdraw {min_withdraw_floor} on {from_key}"
                        ),
                    )
                return TransferCheckResult(
                    allowed=False,
                    reason=(
                        f"Rebalance blocked: no common active transfer network for {asset_key} "
                        f"({from_key} -> {to_key})"
                    ),
                )

            if candidates:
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

                # Pick cheapest active network (by effective fee, tie-break by fastest confirm)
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
                effective_delay_ms = max(fallback_delay_ms, chain_delay_ms) if fallback_delay_ms > 0 else chain_delay_ms
                effective_fee = _effective_candidate_fee(best_src)
                return TransferCheckResult(
                    allowed=True,
                    reason=None,
                    network=canon,
                    withdraw_fee_asset=effective_fee,
                    estimated_delay_ms=effective_delay_ms,
                )

        # Fallback when network lists are absent: check flat override before percentage fallback
        override_fallback = self.get_withdrawal_fee_override(from_key, asset_key, None)
        fallback_fee = (
            override_fallback if override_fallback is not None else (amount * fallback_fee_pct)
        )
        return TransferCheckResult(
            allowed=True,
            reason=None,
            network=None,
            withdraw_fee_asset=fallback_fee,
            estimated_delay_ms=fallback_delay_ms,
        )

    def is_pair_transferable(
        self,
        *,
        pair: str,
        buy_exchange: str,
        sell_exchange: str,
        sample_base_amount: Decimal = ONE,
        sample_quote_amount: Decimal = Decimal("50"),
        require_known_wallets: bool = False,
        enforce_min_withdraw: bool = False,
    ) -> tuple[bool, str | None]:
        """Check whether both base (buy->sell) and quote (sell->buy) assets can be rebalanced."""
        parts = pair.split("/")
        if len(parts) != 2:
            return False, f"Invalid pair '{pair}'"
        base_asset, quote_asset = parts[0].strip().upper(), parts[1].strip().upper()

        base_check = self.check_transfer(
            asset=base_asset,
            from_exchange=buy_exchange,
            to_exchange=sell_exchange,
            amount=sample_base_amount,
            require_known_wallets=require_known_wallets,
            enforce_min_withdraw=enforce_min_withdraw,
        )
        if not base_check.allowed:
            return False, base_check.reason

        quote_check = self.check_transfer(
            asset=quote_asset,
            from_exchange=sell_exchange,
            to_exchange=buy_exchange,
            amount=sample_quote_amount,
            require_known_wallets=require_known_wallets,
            enforce_min_withdraw=enforce_min_withdraw,
        )
        if not quote_check.allowed:
            return False, quote_check.reason

        return True, None


def serialize_symbol_rules(rules: SymbolTradingRules) -> dict[str, object]:
    """Convert `SymbolTradingRules` into a JSON-safe dict preserving Decimal strings."""
    return {
        "exchange": rules.exchange,
        "symbol": rules.symbol,
        "status": rules.status,
        "tick_size": str(rules.tick_size),
        "step_size": str(rules.step_size),
        "quote_precision": str(rules.quote_precision),
        "min_qty": str(rules.min_qty),
        "max_qty": str(rules.max_qty) if rules.max_qty is not None else None,
        "min_notional": str(rules.min_notional),
        "max_notional": str(rules.max_notional) if rules.max_notional is not None else None,
        "updated_at_ms": rules.updated_at_ms,
    }


def deserialize_symbol_rules(payload: Mapping[str, object]) -> SymbolTradingRules:
    """Reconstruct `SymbolTradingRules` from JSON-deserialized mapping."""
    max_qty_raw = payload.get("max_qty")
    max_notional_raw = payload.get("max_notional")
    return SymbolTradingRules(
        exchange=str(payload["exchange"]).lower(),
        symbol=str(payload["symbol"]).upper(),
        status=str(payload.get("status", "TRADING")),
        tick_size=Decimal(str(payload.get("tick_size", DEFAULT_TICK_SIZE))),
        step_size=Decimal(str(payload.get("step_size", DEFAULT_STEP_SIZE))),
        quote_precision=Decimal(str(payload.get("quote_precision", DEFAULT_STEP_SIZE))),
        min_qty=Decimal(str(payload.get("min_qty", "0"))),
        max_qty=Decimal(str(max_qty_raw)) if max_qty_raw is not None else None,
        min_notional=Decimal(str(payload.get("min_notional", "0"))),
        max_notional=Decimal(str(max_notional_raw)) if max_notional_raw is not None else None,
        updated_at_ms=int(str(payload.get("updated_at_ms", 0))),
    )


def serialize_wallet_rules(rules: CoinTransferRules) -> dict[str, object]:
    """Convert `CoinTransferRules` into a JSON-safe dict preserving Decimal strings."""
    return {
        "exchange": rules.exchange,
        "asset": rules.asset,
        "deposit_enabled": rules.deposit_enabled,
        "withdraw_enabled": rules.withdraw_enabled,
        "withdraw_status_known": rules.withdraw_status_known,
        "updated_at_ms": rules.updated_at_ms,
        "networks": [
            {
                "network": net.network,
                "deposit_enabled": net.deposit_enabled,
                "withdraw_enabled": net.withdraw_enabled,
                "withdraw_fee": str(net.withdraw_fee),
                "min_withdraw": str(net.min_withdraw),
                "min_confirm": net.min_confirm,
            }
            for net in rules.networks
        ],
    }


def deserialize_wallet_rules(payload: Mapping[str, object]) -> CoinTransferRules:
    """Reconstruct `CoinTransferRules` from JSON-deserialized mapping."""
    raw_nets = payload.get("networks")
    networks: list[CoinNetworkInfo] = []
    if isinstance(raw_nets, Sequence) and not isinstance(raw_nets, (str, bytes)):
        for item in raw_nets:
            if not isinstance(item, Mapping):
                continue
            networks.append(
                CoinNetworkInfo(
                    network=str(item.get("network", "")),
                    deposit_enabled=bool(item.get("deposit_enabled", True)),
                    withdraw_enabled=bool(item.get("withdraw_enabled", True)),
                    withdraw_fee=Decimal(str(item.get("withdraw_fee", "0"))),
                    min_withdraw=Decimal(str(item.get("min_withdraw", "0"))),
                    min_confirm=int(str(item.get("min_confirm", 1))),
                )
            )
    return CoinTransferRules(
        exchange=str(payload["exchange"]).lower(),
        asset=str(payload["asset"]).upper(),
        deposit_enabled=bool(payload.get("deposit_enabled", True)),
        withdraw_enabled=bool(payload.get("withdraw_enabled", True)),
        withdraw_status_known=bool(payload.get("withdraw_status_known", True)),
        updated_at_ms=int(str(payload.get("updated_at_ms", 0))),
        networks=tuple(networks),
    )
