"""Shadow Mode (Paper Trading) execution simulator.

SECURITY INVARIANT (v0.1): Strictly in-memory accounting. Zero network I/O,
zero REST order endpoints, zero API keys or cryptographic signing.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
import inspect
import time
from typing import Any
import uuid

from loguru import logger

from arb_bot.core.exchange_rules import ExchangeRulesRegistry
from arb_bot.core.interfaces import ExecutionEngine
from arb_bot.core.market_impact import (
    FillSimulation,
    InstantTopOfBookFillModel,
    OrderBookFillModel,
)
from arb_bot.core.market_state import MarketState
from arb_bot.core.models import ExecutionResult, OrderBookSnapshot, Quote, TradeSignal
from arb_bot.core.rest_simulator import SimulatedRestOrderClient

VOLUME_QUANTIZE = Decimal("0.00000001")
ZERO = Decimal("0")
ONE = Decimal("1")
TEN_THOUSAND = Decimal("10000")


@dataclass(frozen=True)
class PendingTransfer:
    """Simulated in-transit inter-exchange rebalance transfer (no sleep)."""

    asset: str
    from_exchange: str
    to_exchange: str
    send_amount: Decimal
    receive_amount: Decimal
    fee_amount: Decimal
    reference_price_usdt: Decimal
    initiated_at_ms: int
    arrival_ms: int


@dataclass(frozen=True)
class SettledRebalanceFee:
    """Realized rebalance transfer fee converted to USDT for profit accounting."""

    asset: str
    from_exchange: str
    to_exchange: str
    fee_amount: Decimal
    fee_usdt: Decimal
    timestamp_ms: int


@dataclass(frozen=True)
class PortfolioValuation:
    """Exact Decimal Mark-to-Market valuation across all exchange wallets."""

    timestamp_ms: int
    total_equity_usdt: Decimal
    initial_equity_usdt: Decimal
    unpriced_assets: tuple[str, ...]
    asset_values_usdt: dict[str, Decimal]


@dataclass(frozen=True)
class DeferredUnwindContext:
    """State of an executed asymmetric primary fill awaiting a delayed one-leg market unwind."""

    signal_id: str
    signal: TradeSignal
    base_asset: str
    quote_asset: str
    unwind_exchange: str
    unwind_side: str
    unwind_target_vol: Decimal
    buy_vol: Decimal
    sell_vol: Decimal
    executed_buy_price: Decimal
    executed_sell_price: Decimal
    buy_notional: Decimal
    sell_notional: Decimal
    primary_fees_usdt: Decimal
    primary_settled_at_ms: int


def _to_strict_decimal(value: Any, field_name: str) -> Decimal:
    """Convert str/int/Decimal to Decimal while strictly rejecting float and bool."""
    if isinstance(value, (float, bool)):
        msg = f"{field_name} must not be float or bool; use decimal.Decimal or str."
        raise ValueError(msg)
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (str, int)):
        return Decimal(value)
    msg = f"Unsupported type {type(value).__name__} for {field_name}."
    raise TypeError(msg)


def _split_pair(pair: str) -> tuple[str, str]:
    """Split a normalized `BASE/QUOTE` symbol into uppercase `(base, quote)` assets."""
    parts = pair.split("/")
    if len(parts) != 2 or not parts[0].strip() or not parts[1].strip():
        raise ValueError(f"Invalid trading pair format '{pair}'; expected BASE/QUOTE.")
    return parts[0].strip().upper(), parts[1].strip().upper()


class PaperExecutor(ExecutionEngine):
    """Simulates cross-exchange arbitrage execution against virtual balances in memory."""

    def __init__(
        self,
        trade_size_usdt: Decimal | str = Decimal("50.0"),
        initial_usdt_balance: Decimal | str = Decimal("1000"),
        initial_crypto_balance: Decimal | str = Decimal("1000"),
        default_taker_fee: Decimal | str = Decimal("0.001"),
        taker_fees: Mapping[str, Decimal | str] | None = None,
        exchanges: Sequence[str] = ("binance", "bybit"),
        pairs: Sequence[str] = ("SOL/USDT", "LINK/USDT", "ARB/USDT"),
        initial_balances: Mapping[str, Mapping[str, Decimal | str]] | None = None,
        auto_rebalance: bool = False,
        fill_model: OrderBookFillModel | None = None,
        rebalance_delay_ms: int = 0,
        rebalance_fee_pct: Decimal | str = Decimal("0"),
        initial_crypto_value_usdt: Decimal | str | None = None,
        unwind_one_leg: bool = False,
        rules_registry: ExchangeRulesRegistry | None = None,
        rest_client: SimulatedRestOrderClient | None = None,
        order_type: str = "market",
        ioc_slippage_bps: Decimal | str = Decimal("0"),
        fee_currency_mode: str = "quote_always",
        require_open_transfers: bool = False,
        require_known_wallets: bool = False,
    ) -> None:
        if rebalance_delay_ms < 0:
            raise ValueError("rebalance_delay_ms must be non-negative.")
        normalized_order_type = order_type.strip().lower()
        if normalized_order_type not in {"market", "limit_ioc"}:
            raise ValueError(
                f"Unsupported order_type '{order_type}'; expected 'market' or 'limit_ioc'."
            )
        normalized_fee_mode = fee_currency_mode.strip().lower()
        if normalized_fee_mode not in {"quote_always", "base_on_buy"}:
            raise ValueError(
                f"Unsupported fee_currency_mode '{fee_currency_mode}'; "
                "expected 'quote_always' or 'base_on_buy'."
            )
        self._trade_size_usdt = _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
        self._auto_rebalance = bool(auto_rebalance)
        self._unwind_one_leg = bool(unwind_one_leg)
        self._fill_model: OrderBookFillModel = fill_model or InstantTopOfBookFillModel()
        self._rules_registry = rules_registry
        self._rest_client = rest_client
        self._order_type = normalized_order_type
        self._ioc_slippage_bps = _to_strict_decimal(ioc_slippage_bps, "ioc_slippage_bps")
        if self._ioc_slippage_bps < ZERO:
            raise ValueError("ioc_slippage_bps must be non-negative.")
        self._fee_currency_mode = normalized_fee_mode
        self._require_open_transfers = bool(require_open_transfers)
        self._require_known_wallets = bool(require_known_wallets)
        self._rebalance_delay_ms = rebalance_delay_ms
        self._rebalance_fee_pct = _to_strict_decimal(rebalance_fee_pct, "rebalance_fee_pct")
        if self._rebalance_fee_pct < ZERO or self._rebalance_fee_pct >= ONE:
            raise ValueError("rebalance_fee_pct must be in [0, 1).")
        self._initial_crypto_value_usdt = (
            _to_strict_decimal(initial_crypto_value_usdt, "initial_crypto_value_usdt")
            if initial_crypto_value_usdt is not None
            else None
        )
        if self._initial_crypto_value_usdt is not None and self._initial_crypto_value_usdt < ZERO:
            raise ValueError("initial_crypto_value_usdt must be non-negative.")
        self._pending_transfers: list[PendingTransfer] = []
        self._settled_rebalance_fees: list[SettledRebalanceFee] = []
        self._asset_reference_prices: dict[str, Decimal] = {"USDT": ONE}
        self._initial_usdt_balance = _to_strict_decimal(
            initial_usdt_balance,
            "initial_usdt_balance",
        )
        self._initial_crypto_balance = _to_strict_decimal(
            initial_crypto_balance,
            "initial_crypto_balance",
        )
        self._default_taker_fee = _to_strict_decimal(default_taker_fee, "default_taker_fee")

        if self._trade_size_usdt <= ZERO:
            raise ValueError("trade_size_usdt must be strictly positive.")
        if self._initial_usdt_balance < ZERO or self._initial_crypto_balance < ZERO:
            raise ValueError("Initial virtual balances must be non-negative.")
        if self._default_taker_fee < ZERO:
            raise ValueError("default_taker_fee must be non-negative.")

        self._taker_fees: dict[str, Decimal] = {}
        if taker_fees is not None:
            for ex, fee in taker_fees.items():
                parsed_fee = _to_strict_decimal(fee, f"taker_fees[{ex}]")
                if parsed_fee < ZERO:
                    raise ValueError(f"Taker fee for {ex} must be non-negative.")
                self._taker_fees[ex.lower()] = parsed_fee

        self._balances: dict[str, dict[str, Decimal]] = {}
        for ex in exchanges:
            ex_key = ex.lower()
            wallet = self._balances.setdefault(ex_key, {})
            wallet["USDT"] = self._initial_usdt_balance
            for pair in pairs:
                base_asset, quote_asset = _split_pair(pair)
                wallet.setdefault(quote_asset, self._initial_usdt_balance)
                if self._initial_crypto_value_usdt is None:
                    wallet.setdefault(base_asset, self._initial_crypto_balance)

        if initial_balances is not None:
            for ex, assets in initial_balances.items():
                ex_wallet = self._balances.setdefault(ex.lower(), {})
                for asset, amount in assets.items():
                    parsed_amount = _to_strict_decimal(
                        amount,
                        f"initial_balances[{ex}][{asset}]",
                    )
                    if parsed_amount < ZERO:
                        raise ValueError(
                            f"Initial balance for {ex}:{asset} must be non-negative."
                        )
                    ex_wallet[asset.upper()] = parsed_amount

        self._initial_balances_snapshot: dict[str, dict[str, Decimal]] = {
            ex: dict(wallet)
            for ex, wallet in self._balances.items()
        }
        self._initial_asset_entry_prices: dict[str, Decimal] = {"USDT": ONE}
        self._initial_asset_quantities: dict[str, Decimal] = {}
        self._rebuild_initial_asset_quantities()

    def _rebuild_initial_asset_quantities(self) -> None:
        totals: dict[str, Decimal] = {}
        for wallet in self._initial_balances_snapshot.values():
            for asset, amt in wallet.items():
                totals[asset] = totals.get(asset, ZERO) + amt
        self._initial_asset_quantities = totals

    def reset_balances(self) -> None:
        """Restore virtual exchange wallets to their initial configured balances."""
        self._balances = {
            ex: dict(wallet)
            for ex, wallet in self._initial_balances_snapshot.items()
        }
        self._pending_transfers.clear()
        self._settled_rebalance_fees.clear()
        self._asset_reference_prices = {"USDT": ONE}
        self._initial_asset_entry_prices = {"USDT": ONE}
        self._rebuild_initial_asset_quantities()

    def update_parameters(
        self,
        *,
        trade_size_usdt: Decimal | str | None = None,
        default_taker_fee: Decimal | str | None = None,
        taker_fees: Mapping[str, Decimal | str] | None = None,
        auto_rebalance: bool | None = None,
        rebalance_delay_ms: int | None = None,
        rebalance_fee_pct: Decimal | str | None = None,
        unwind_one_leg: bool | None = None,
        order_type: str | None = None,
        ioc_slippage_bps: Decimal | str | None = None,
        fee_currency_mode: str | None = None,
        require_open_transfers: bool | None = None,
        require_known_wallets: bool | None = None,
    ) -> None:
        """Dynamically update execution parameters during live configuration reload."""
        if trade_size_usdt is not None:
            parsed_size = _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
            if parsed_size <= ZERO:
                raise ValueError("trade_size_usdt must be strictly positive.")
            self._trade_size_usdt = parsed_size
        if default_taker_fee is not None:
            parsed_default_fee = _to_strict_decimal(default_taker_fee, "default_taker_fee")
            if parsed_default_fee < ZERO:
                raise ValueError("default_taker_fee must be non-negative.")
            self._default_taker_fee = parsed_default_fee
        if taker_fees is not None:
            updated_fees: dict[str, Decimal] = {}
            for ex, fee in taker_fees.items():
                parsed_fee = _to_strict_decimal(fee, f"taker_fees[{ex}]")
                if parsed_fee < ZERO:
                    raise ValueError(f"Taker fee for {ex} must be non-negative.")
                updated_fees[ex.lower()] = parsed_fee
            self._taker_fees = updated_fees
        if auto_rebalance is not None:
            self._auto_rebalance = bool(auto_rebalance)
        if rebalance_delay_ms is not None:
            if rebalance_delay_ms < 0:
                raise ValueError("rebalance_delay_ms must be non-negative.")
            self._rebalance_delay_ms = rebalance_delay_ms
        if rebalance_fee_pct is not None:
            parsed_reb_fee = _to_strict_decimal(rebalance_fee_pct, "rebalance_fee_pct")
            if parsed_reb_fee < ZERO or parsed_reb_fee >= ONE:
                raise ValueError("rebalance_fee_pct must be in [0, 1).")
            self._rebalance_fee_pct = parsed_reb_fee
        if unwind_one_leg is not None:
            self._unwind_one_leg = bool(unwind_one_leg)
        if order_type is not None:
            norm_type = order_type.strip().lower()
            if norm_type not in {"market", "limit_ioc"}:
                raise ValueError(
                    f"Unsupported order_type '{order_type}'; expected 'market' or 'limit_ioc'."
                )
            self._order_type = norm_type
        if ioc_slippage_bps is not None:
            parsed_slip = _to_strict_decimal(ioc_slippage_bps, "ioc_slippage_bps")
            if parsed_slip < ZERO:
                raise ValueError("ioc_slippage_bps must be non-negative.")
            self._ioc_slippage_bps = parsed_slip
        if fee_currency_mode is not None:
            norm_fee_mode = fee_currency_mode.strip().lower()
            if norm_fee_mode not in {"quote_always", "base_on_buy"}:
                raise ValueError(
                    f"Unsupported fee_currency_mode '{fee_currency_mode}'; "
                    "expected 'quote_always' or 'base_on_buy'."
                )
            self._fee_currency_mode = norm_fee_mode
        if require_open_transfers is not None:
            self._require_open_transfers = bool(require_open_transfers)
        if require_known_wallets is not None:
            self._require_known_wallets = bool(require_known_wallets)

    @property
    def pending_transfers_count(self) -> int:
        """Number of simulated inter-exchange transfers currently in transit."""
        return len(self._pending_transfers)

    def pop_settled_rebalance_fees(self) -> list[SettledRebalanceFee]:
        """Drain and return newly settled rebalance fees in USDT for accounting."""
        if not self._settled_rebalance_fees:
            return []
        drained = list(self._settled_rebalance_fees)
        self._settled_rebalance_fees.clear()
        return drained

    def _record_rebalance_fee(
        self,
        *,
        asset: str,
        from_exchange: str,
        to_exchange: str,
        fee_amount: Decimal,
        reference_price_usdt: Decimal,
        timestamp_ms: int,
    ) -> None:
        if fee_amount <= ZERO:
            return
        fee_usdt = (
            fee_amount
            if asset == "USDT"
            else (fee_amount * reference_price_usdt).quantize(
                VOLUME_QUANTIZE,
                rounding=ROUND_DOWN,
            )
        )
        self._settled_rebalance_fees.append(
            SettledRebalanceFee(
                asset=asset,
                from_exchange=from_exchange,
                to_exchange=to_exchange,
                fee_amount=fee_amount,
                fee_usdt=fee_usdt,
                timestamp_ms=timestamp_ms,
            )
        )

    def process_pending_transfers(self, now_ms: int | None = None) -> int:
        """Credit any simulated inter-exchange transfers whose arrival time has elapsed."""
        if not self._pending_transfers:
            return 0
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        completed = 0
        still_in_transit: list[PendingTransfer] = []
        for xfer in self._pending_transfers:
            if ts_ms >= xfer.arrival_ms:
                wallet = self._balances.setdefault(xfer.to_exchange, {})
                wallet[xfer.asset] = wallet.get(xfer.asset, ZERO) + xfer.receive_amount
                self._record_rebalance_fee(
                    asset=xfer.asset,
                    from_exchange=xfer.from_exchange,
                    to_exchange=xfer.to_exchange,
                    fee_amount=xfer.fee_amount,
                    reference_price_usdt=xfer.reference_price_usdt,
                    timestamp_ms=ts_ms,
                )
                completed += 1
                logger.info(
                    "Paper transfer settled | asset={} | from={} | to={} | received={} | fee={}",
                    xfer.asset,
                    xfer.from_exchange,
                    xfer.to_exchange,
                    xfer.receive_amount,
                    xfer.fee_amount,
                )
            else:
                still_in_transit.append(xfer)
        self._pending_transfers = still_in_transit
        return completed

    def get_taker_fee(self, exchange: str) -> Decimal:
        """Return configured taker fee fraction for `exchange`."""
        return self._taker_fees.get(exchange.lower(), self._default_taker_fee)

    def get_balance(self, exchange: str, asset: str) -> Decimal:
        """Return current virtual balance for `(exchange, asset)`."""
        return self._balances.get(exchange.lower(), {}).get(asset.upper(), ZERO)

    def get_balances(self) -> dict[str, dict[str, Decimal]]:
        """Return a deep copy of all virtual exchange wallets."""
        return {
            ex: dict(wallet)
            for ex, wallet in self._balances.items()
        }

    def _total_asset_balance(self, asset: str) -> Decimal:
        """Return aggregate virtual balance of `asset` across all exchange wallets."""
        asset_key = asset.upper()
        return sum((wallet.get(asset_key, ZERO) for wallet in self._balances.values()), ZERO)

    def _has_in_transit_transfer(self, target_exchange: str, asset: str) -> bool:
        target_key = target_exchange.lower()
        asset_key = asset.upper()
        return any(
            xfer.to_exchange == target_key and xfer.asset == asset_key
            for xfer in self._pending_transfers
        )

    def _schedule_or_execute_rebalance(
        self,
        target_exchange: str,
        asset: str,
        required_amount: Decimal,
        now_ms: int,
    ) -> str | None:
        """Rebalance `asset` into `target_exchange` immediately or via delayed transit.

        Returns None if `target_exchange` now holds >= `required_amount`, or an
        informational error string if funds are currently in transit.
        """
        target_key = target_exchange.lower()
        asset_key = asset.upper()
        target_wallet = self._balances[target_key]
        current = target_wallet.get(asset_key, ZERO)
        deficit = required_amount - current
        if deficit <= ZERO:
            return None

        if self._rebalance_delay_ms > 0 and self._has_in_transit_transfer(target_key, asset_key):
            return (
                f"Rebalance transfer for {asset_key} to {target_key} already in transit "
                f"(have {current}, need {required_amount})"
            )

        num_exchanges = max(len(self._balances), 1)
        total_all = self._total_asset_balance(asset_key)
        target_level = (total_all / Decimal(num_exchanges)).quantize(
            VOLUME_QUANTIZE,
            rounding=ROUND_DOWN,
        )
        # Compensate for transfer fee so received amount satisfies at least deficit
        net_factor = ONE - self._rebalance_fee_pct
        min_send = (
            (deficit / net_factor).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN) + VOLUME_QUANTIZE
            if self._rebalance_fee_pct > ZERO
            else deficit
        )
        desired_total = max(min_send, target_level - current)
        remaining_desired = desired_total

        donors = sorted(
            (ex for ex in self._balances if ex != target_key),
            key=lambda ex: self._balances[ex].get(asset_key, ZERO),
            reverse=True,
        )

        # Check live deposit/withdrawal status before locking funds in transit
        effective_delay_ms = self._rebalance_delay_ms
        network_flat_fee: Decimal | None = None
        selected_network: str | None = None
        if self._rules_registry is not None:
            allowed_donors: list[str] = []
            last_block_reason: str | None = None
            for donor in donors:
                donor_bal = self._balances[donor].get(asset_key, ZERO)
                if donor_bal <= ZERO:
                    continue
                check = self._rules_registry.check_transfer(
                    asset=asset_key,
                    from_exchange=donor,
                    to_exchange=target_key,
                    amount=min(donor_bal, max(deficit, target_level - current)),
                    fallback_delay_ms=self._rebalance_delay_ms,
                    fallback_fee_pct=self._rebalance_fee_pct,
                    require_known_wallets=self._require_known_wallets,
                )
                if check.allowed:
                    allowed_donors.append(donor)
                    if selected_network is None and check.network is not None:
                        selected_network = check.network
                        network_flat_fee = check.withdraw_fee_asset
                        effective_delay_ms = check.estimated_delay_ms
                elif last_block_reason is None:
                    last_block_reason = check.reason
            if not allowed_donors:
                return last_block_reason or (
                    f"Rebalance blocked: transfers unavailable for {asset_key} to {target_key}"
                )
            donors = allowed_donors

        if network_flat_fee is not None and network_flat_fee > ZERO:
            min_send = deficit + network_flat_fee
            desired_total = max(min_send, target_level - current)
            remaining_desired = desired_total

        moved_parts: list[tuple[str, Decimal]] = []
        donor_virtual: dict[str, Decimal] = {
            donor: self._balances[donor].get(asset_key, ZERO)
            for donor in donors
        }

        # Pass 1: move excess above target_level to equalize wallets cleanly.
        for donor in donors:
            if remaining_desired <= ZERO:
                break
            donor_bal = donor_virtual[donor]
            surplus = donor_bal - target_level
            if surplus <= ZERO:
                continue
            transfer = min(surplus, remaining_desired)
            donor_virtual[donor] = donor_bal - transfer
            moved_parts.append((donor, transfer))
            remaining_desired -= transfer

        # Pass 2: if still short of min_send, draw remaining deficit from donors.
        moved_so_far = sum((amt for _, amt in moved_parts), ZERO)
        still_needed = min_send - moved_so_far
        if still_needed > ZERO:
            for donor in donors:
                if still_needed <= ZERO:
                    break
                donor_bal = donor_virtual[donor]
                if donor_bal <= ZERO:
                    continue
                transfer = min(donor_bal, still_needed)
                donor_virtual[donor] = donor_bal - transfer
                moved_parts.append((donor, transfer))
                still_needed -= transfer

        planned_transfers: list[tuple[str, Decimal, Decimal, Decimal]] = []
        total_receive = ZERO
        for idx, (donor, send_amount) in enumerate(moved_parts):
            if (
                effective_delay_ms == 0
                and self._rebalance_fee_pct == ZERO
                and (network_flat_fee is None or network_flat_fee == ZERO)
            ):
                fee_amount = ZERO
            elif network_flat_fee is not None and network_flat_fee > ZERO and idx == 0:
                fee_amount = min(
                    send_amount,
                    network_flat_fee.quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN),
                )
            else:
                fee_amount = (send_amount * self._rebalance_fee_pct).quantize(
                    VOLUME_QUANTIZE,
                    rounding=ROUND_DOWN,
                )
            receive_amount = send_amount - fee_amount
            planned_transfers.append((donor, send_amount, receive_amount, fee_amount))
            total_receive += receive_amount

        if current + total_receive < required_amount:
            return (
                f"Insufficient {asset_key} balance across exchanges after transfer fee: "
                f"can reach {current + total_receive}, need {required_amount}"
            )

        for donor, new_bal in donor_virtual.items():
            self._balances[donor][asset_key] = new_bal

        if effective_delay_ms == 0 and self._rebalance_fee_pct == ZERO and (
            network_flat_fee is None or network_flat_fee == ZERO
        ):
            for donor, send_amount, _, _ in planned_transfers:
                target_wallet[asset_key] = target_wallet.get(asset_key, ZERO) + send_amount
                logger.info(
                    "Paper wallet rebalanced | asset={} | from={} | to={} | amount={}",
                    asset_key,
                    donor,
                    target_key,
                    send_amount,
                )
            return None

        arrival_ms = now_ms + effective_delay_ms
        ref_price_usdt = self._asset_reference_prices.get(asset_key, ZERO)
        for donor, send_amount, receive_amount, fee_amount in planned_transfers:
            if effective_delay_ms == 0:
                target_wallet[asset_key] = target_wallet.get(asset_key, ZERO) + receive_amount
                self._record_rebalance_fee(
                    asset=asset_key,
                    from_exchange=donor,
                    to_exchange=target_key,
                    fee_amount=fee_amount,
                    reference_price_usdt=ref_price_usdt,
                    timestamp_ms=now_ms,
                )
                logger.info(
                    "Paper wallet rebalanced | asset={} | from={} | to={} | network={} | received={} | fee={}",
                    asset_key,
                    donor,
                    target_key,
                    selected_network or "default",
                    receive_amount,
                    fee_amount,
                )
            else:
                self._pending_transfers.append(
                    PendingTransfer(
                        asset=asset_key,
                        from_exchange=donor,
                        to_exchange=target_key,
                        send_amount=send_amount,
                        receive_amount=receive_amount,
                        fee_amount=fee_amount,
                        reference_price_usdt=ref_price_usdt,
                        initiated_at_ms=now_ms,
                        arrival_ms=arrival_ms,
                    )
                )
                logger.info(
                    "Paper transfer initiated | asset={} | from={} | to={} | network={} | send={} | receive={} | delay_ms={}",
                    asset_key,
                    donor,
                    target_key,
                    selected_network or "default",
                    send_amount,
                    receive_amount,
                    effective_delay_ms,
                )

        if effective_delay_ms > 0:
            return (
                f"Rebalance transfer initiated for {asset_key} to {target_key} "
                f"(arrives in {effective_delay_ms}ms)"
            )
        return None

    def _ensure_wallet_assets(
        self,
        exchange: str,
        base_asset: str,
        quote_asset: str,
        *,
        reference_price: Decimal | None = None,
    ) -> dict[str, Decimal]:
        """Ensure wallet and previously unseen assets are initialized with defaults."""
        default_base = self._initial_crypto_balance
        if (
            self._initial_crypto_value_usdt is not None
            and reference_price is not None
            and reference_price > ZERO
        ):
            default_base = (self._initial_crypto_value_usdt / reference_price).quantize(
                VOLUME_QUANTIZE,
                rounding=ROUND_DOWN,
            )
            for ex_wallet in self._balances.values():
                if quote_asset not in ex_wallet:
                    ex_wallet[quote_asset] = self._initial_usdt_balance
                    self._initial_asset_quantities[quote_asset] = (
                        self._initial_asset_quantities.get(quote_asset, ZERO)
                        + self._initial_usdt_balance
                    )
                if base_asset not in ex_wallet:
                    ex_wallet[base_asset] = default_base
                    self._initial_asset_quantities[base_asset] = (
                        self._initial_asset_quantities.get(base_asset, ZERO) + default_base
                    )
            self._initial_asset_entry_prices.setdefault(base_asset, reference_price)

        wallet = self._balances.setdefault(exchange.lower(), {})
        if quote_asset not in wallet:
            wallet[quote_asset] = self._initial_usdt_balance
            self._initial_asset_quantities[quote_asset] = (
                self._initial_asset_quantities.get(quote_asset, ZERO)
                + self._initial_usdt_balance
            )
        if base_asset not in wallet:
            wallet[base_asset] = default_base
            self._initial_asset_quantities[base_asset] = (
                self._initial_asset_quantities.get(base_asset, ZERO) + default_base
            )
            if reference_price is not None and reference_price > ZERO:
                self._initial_asset_entry_prices.setdefault(base_asset, reference_price)
        return wallet

    def compute_portfolio_valuation(
        self,
        market_state: MarketState,
        *,
        max_quote_age_ms: int | None = None,
        now_ms: int | None = None,
    ) -> PortfolioValuation:
        """Compute exact Decimal Mark-to-Market equity across all exchanges using live mid-prices."""
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        two = Decimal("2")

        current_totals: dict[str, Decimal] = {}
        for wallet in self._balances.values():
            for asset, amt in wallet.items():
                current_totals[asset] = current_totals.get(asset, ZERO) + amt
        for xfer in self._pending_transfers:
            current_totals[xfer.asset] = current_totals.get(xfer.asset, ZERO) + xfer.receive_amount

        all_assets = sorted(set(current_totals.keys()) | set(self._initial_asset_quantities.keys()))
        total_equity_usdt = ZERO
        initial_equity_usdt = ZERO
        unpriced_assets: list[str] = []
        asset_values_usdt: dict[str, Decimal] = {}

        for asset in all_assets:
            cur_qty = current_totals.get(asset, ZERO)
            init_qty = self._initial_asset_quantities.get(asset, ZERO)
            if cur_qty == ZERO and init_qty == ZERO:
                continue

            if asset == "USDT":
                mid_price: Decimal | None = ONE
            else:
                pair_quotes = market_state.get_pair_quotes(f"{asset}/USDT")
                mids: list[Decimal] = []
                for q in pair_quotes.values():
                    if q.bid_price <= ZERO or q.ask_price <= ZERO:
                        continue
                    if max_quote_age_ms is not None and not market_state.is_quote_fresh(
                        q, max_quote_age_ms, now_ms=ts_ms
                    ):
                        continue
                    mids.append((q.bid_price + q.ask_price) / two)
                mid_price = (sum(mids, ZERO) / Decimal(len(mids))) if mids else None

            if mid_price is None:
                unpriced_assets.append(asset)
                continue

            self._initial_asset_entry_prices.setdefault(asset, mid_price)
            entry_price = self._initial_asset_entry_prices[asset]
            val_usdt = (cur_qty * mid_price).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
            init_val_usdt = (init_qty * entry_price).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)

            asset_values_usdt[asset] = val_usdt
            total_equity_usdt += val_usdt
            initial_equity_usdt += init_val_usdt

        return PortfolioValuation(
            timestamp_ms=ts_ms,
            total_equity_usdt=total_equity_usdt,
            initial_equity_usdt=initial_equity_usdt,
            unpriced_assets=tuple(unpriced_assets),
            asset_values_usdt=asset_values_usdt,
        )

    def _simulate_leg(
        self,
        side: str,
        quote: Quote | None,
        book: OrderBookSnapshot | None,
        target_volume: Decimal,
        fallback_price: Decimal,
        *,
        limit_price: Decimal | None = None,
        update_rate: Decimal | None = None,
    ) -> FillSimulation:
        """Simulate a single leg fill using L2 orderbook when available, else Quote/signal."""
        if book is not None:
            book_fn = getattr(self._fill_model, "simulate_fill_from_book", None)
            if callable(book_fn):
                params = inspect.signature(book_fn).parameters
                kwargs: dict[str, Any] = {}
                if limit_price is not None and "limit_price" in params:
                    kwargs["limit_price"] = limit_price
                if update_rate is not None and "update_rate" in params:
                    kwargs["update_rate"] = update_rate
                return book_fn(side, book, target_volume, **kwargs)
        if quote is not None:
            sim_fn = self._fill_model.simulate_fill
            params = inspect.signature(sim_fn).parameters
            kwargs = {}
            if limit_price is not None and "limit_price" in params:
                kwargs["limit_price"] = limit_price
            if update_rate is not None and "update_rate" in params:
                kwargs["update_rate"] = update_rate
            return sim_fn(side, quote, target_volume, **kwargs)
        return FillSimulation(
            filled_volume=target_volume,
            avg_price=fallback_price,
            top_of_book_ratio=ONE,
            slippage_bps=ZERO,
            fully_filled=True,
        )

    def _round_exchange_qty(self, exchange: str, pair: str, qty: Decimal) -> Decimal:
        """Floor `qty` to the exchange's configured lot `step_size`, or VOLUME_QUANTIZE."""
        if self._rules_registry is not None:
            rules = self._rules_registry.get_symbol_rules(exchange, pair)
            if rules is not None:
                return rules.round_qty(qty)
        return qty.quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)

    def _round_exchange_price(
        self,
        exchange: str,
        pair: str,
        price: Decimal,
        *,
        round_down: bool,
    ) -> Decimal:
        """Snap `price` to the exchange's `tick_size` if available."""
        if self._rules_registry is not None:
            rules = self._rules_registry.get_symbol_rules(exchange, pair)
            if rules is not None:
                return rules.round_price(price, round_down=round_down)
        return price

    @staticmethod
    def _failed_result(
        *,
        signal_id: str,
        signal: TradeSignal,
        buy_price: Decimal,
        sell_price: Decimal,
        error_message: str,
        now_ms: int,
    ) -> ExecutionResult:
        return ExecutionResult(
            signal_id=signal_id,
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            executed_buy_price=buy_price,
            executed_sell_price=sell_price,
            volume=ZERO,
            net_pnl_usdt=ZERO,
            fees_total_usdt=ZERO,
            success=False,
            error_message=error_message,
            timestamp_ms=now_ms,
        )

    def complete_deferred_unwind(
        self,
        ctx: DeferredUnwindContext,
        *,
        unwind_quote: Quote | None = None,
        unwind_book: OrderBookSnapshot | None = None,
        now_ms: int | None = None,
        update_rate: Decimal | None = None,
    ) -> tuple[ExecutionResult, Decimal]:
        """Execute market unwind against arrival book/quote and return `(ExecutionResult, unwind_vol)`."""
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        signal = ctx.signal
        fees_total_usdt = ctx.primary_fees_usdt

        if ctx.unwind_side == "sell":
            buy_wallet = self._ensure_wallet_assets(
                signal.buy_exchange,
                ctx.base_asset,
                ctx.quote_asset,
                reference_price=ctx.executed_buy_price,
            )
            buy_fee_rate = self.get_taker_fee(signal.buy_exchange)
            unwind_target = (
                self._round_exchange_qty(
                    signal.buy_exchange,
                    signal.pair,
                    min(ctx.unwind_target_vol, buy_wallet[ctx.base_asset]),
                )
                if self._rules_registry is not None
                else min(ctx.unwind_target_vol, buy_wallet[ctx.base_asset])
            )
            unwind_sim = self._simulate_leg(
                "sell",
                unwind_quote,
                unwind_book,
                unwind_target,
                ctx.executed_buy_price,
                update_rate=update_rate,
            )
            unwind_vol = min(unwind_target, unwind_sim.filled_volume, buy_wallet[ctx.base_asset])
            if self._rules_registry is not None:
                unwind_vol = self._round_exchange_qty(signal.buy_exchange, signal.pair, unwind_vol)
            unwind_notional = unwind_vol * unwind_sim.avg_price
            unwind_fee = unwind_notional * buy_fee_rate
            if unwind_vol > ZERO:
                buy_wallet[ctx.base_asset] -= unwind_vol
                buy_wallet[ctx.quote_asset] += unwind_notional - unwind_fee
            fees_total_usdt += unwind_fee
            closed_buy_vol = ctx.sell_vol + unwind_vol
            closed_buy_cost = closed_buy_vol * ctx.executed_buy_price
            net_pnl_usdt = (ctx.sell_notional + unwind_notional - closed_buy_cost) - fees_total_usdt
            volume = closed_buy_vol if closed_buy_vol > ZERO else ctx.buy_vol
            logger.warning(
                "One-leg fill market-unwound | pair={} | bought={} | sold={} | unwound_sell={}@{} | net_pnl_usdt={}",
                signal.pair,
                ctx.buy_vol,
                ctx.sell_vol,
                unwind_vol,
                unwind_sim.avg_price,
                net_pnl_usdt,
            )
        else:
            sell_wallet = self._ensure_wallet_assets(
                signal.sell_exchange,
                ctx.base_asset,
                ctx.quote_asset,
                reference_price=ctx.executed_sell_price,
            )
            sell_fee_rate = self.get_taker_fee(signal.sell_exchange)
            unwind_target = (
                self._round_exchange_qty(signal.sell_exchange, signal.pair, ctx.unwind_target_vol)
                if self._rules_registry is not None
                else ctx.unwind_target_vol
            )
            unwind_sim = self._simulate_leg(
                "buy",
                unwind_quote,
                unwind_book,
                unwind_target,
                ctx.executed_sell_price,
                update_rate=update_rate,
            )
            unwind_vol = min(unwind_target, unwind_sim.filled_volume)
            if unwind_vol > ZERO and unwind_sim.avg_price > ZERO:
                max_affordable = (
                    sell_wallet[ctx.quote_asset] / (unwind_sim.avg_price * (ONE + sell_fee_rate))
                ).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
                unwind_vol = min(unwind_vol, max_affordable)
                if self._rules_registry is not None:
                    unwind_vol = self._round_exchange_qty(
                        signal.sell_exchange,
                        signal.pair,
                        unwind_vol,
                    )
            unwind_notional = unwind_vol * unwind_sim.avg_price
            unwind_fee = unwind_notional * sell_fee_rate
            if unwind_vol > ZERO:
                if self._fee_currency_mode == "base_on_buy":
                    unwind_fee_base = (unwind_vol * sell_fee_rate).quantize(
                        VOLUME_QUANTIZE,
                        rounding=ROUND_DOWN,
                    )
                    sell_wallet[ctx.quote_asset] -= unwind_notional
                    sell_wallet[ctx.base_asset] += unwind_vol - unwind_fee_base
                    unwind_fee = unwind_fee_base * unwind_sim.avg_price
                else:
                    sell_wallet[ctx.quote_asset] -= unwind_notional + unwind_fee
                    sell_wallet[ctx.base_asset] += unwind_vol
            fees_total_usdt += unwind_fee
            closed_sell_vol = ctx.buy_vol + unwind_vol
            closed_sell_rev = closed_sell_vol * ctx.executed_sell_price
            net_pnl_usdt = (closed_sell_rev - ctx.buy_notional - unwind_notional) - fees_total_usdt
            volume = closed_sell_vol if closed_sell_vol > ZERO else ctx.sell_vol
            logger.warning(
                "One-leg fill market-unwound | pair={} | bought={} | sold={} | unwound_buy={}@{} | net_pnl_usdt={}",
                signal.pair,
                ctx.buy_vol,
                ctx.sell_vol,
                unwind_vol,
                unwind_sim.avg_price,
                net_pnl_usdt,
            )

        return (
            ExecutionResult(
                signal_id=ctx.signal_id,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=ctx.executed_buy_price,
                executed_sell_price=ctx.executed_sell_price,
                volume=volume,
                net_pnl_usdt=net_pnl_usdt,
                fees_total_usdt=fees_total_usdt,
                success=True,
                error_message=None,
                timestamp_ms=ts_ms,
            ),
            unwind_vol,
        )

    async def execute_arbitrage(
        self,
        signal: TradeSignal,
        *,
        buy_quote: Quote | None = None,
        sell_quote: Quote | None = None,
        buy_book: OrderBookSnapshot | None = None,
        sell_book: OrderBookSnapshot | None = None,
        submitted_buy_price: Decimal | None = None,
        submitted_sell_price: Decimal | None = None,
        now_ms: int | None = None,
        update_rate: Decimal | None = None,
    ) -> ExecutionResult:
        """Simulate market-order buy on `buy_exchange` and sell on `sell_exchange`."""
        result, _ = await self.execute_primary_legs(
            signal,
            buy_quote=buy_quote,
            sell_quote=sell_quote,
            buy_book=buy_book,
            sell_book=sell_book,
            submitted_buy_price=submitted_buy_price,
            submitted_sell_price=submitted_sell_price,
            now_ms=now_ms,
            defer_one_leg_unwind=False,
            update_rate=update_rate,
        )
        assert result is not None
        return result

    async def execute_primary_legs(
        self,
        signal: TradeSignal,
        *,
        buy_quote: Quote | None = None,
        sell_quote: Quote | None = None,
        buy_book: OrderBookSnapshot | None = None,
        sell_book: OrderBookSnapshot | None = None,
        submitted_buy_price: Decimal | None = None,
        submitted_sell_price: Decimal | None = None,
        now_ms: int | None = None,
        defer_one_leg_unwind: bool = False,
        update_rate: Decimal | None = None,
    ) -> tuple[ExecutionResult | None, DeferredUnwindContext | None]:
        """Execute primary legs and either finalize immediately or return a DeferredUnwindContext."""
        signal_id = f"{signal.pair}:{uuid.uuid4().hex}"
        ts_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        self.process_pending_transfers(ts_ms)

        try:
            base_asset, quote_asset = _split_pair(signal.pair)
        except ValueError as exc:
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_message=str(exc),
                    now_ms=ts_ms,
                ),
                None,
            )

        if signal.buy_price <= ZERO or signal.sell_price <= ZERO:
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_message="Buy and sell prices must be strictly positive.",
                    now_ms=ts_ms,
                ),
                None,
            )

        self._asset_reference_prices[base_asset] = signal.buy_price
        raw_target_volume = self._trade_size_usdt / signal.buy_price

        buy_limit_price: Decimal | None = None
        sell_limit_price: Decimal | None = None
        if self._order_type == "limit_ioc":
            slip_frac = self._ioc_slippage_bps / TEN_THOUSAND
            ref_buy_px = submitted_buy_price if submitted_buy_price is not None and submitted_buy_price > ZERO else signal.buy_price
            ref_sell_px = submitted_sell_price if submitted_sell_price is not None and submitted_sell_price > ZERO else signal.sell_price
            buy_limit_price = self._round_exchange_price(
                signal.buy_exchange,
                signal.pair,
                ref_buy_px * (ONE + slip_frac),
                round_down=False,
            )
            sell_limit_price = self._round_exchange_price(
                signal.sell_exchange,
                signal.pair,
                ref_sell_px * (ONE - slip_frac),
                round_down=True,
            )

        if self._rules_registry is not None:
            sizing = self._rules_registry.round_arbitrage_sizing(
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                pair=signal.pair,
                raw_qty=raw_target_volume,
                buy_price=buy_limit_price or signal.buy_price,
                sell_price=sell_limit_price or signal.sell_price,
            )
            if sizing.error is not None:
                return (
                    self._failed_result(
                        signal_id=signal_id,
                        signal=signal,
                        buy_price=signal.buy_price,
                        sell_price=signal.sell_price,
                        error_message=sizing.error,
                        now_ms=ts_ms,
                    ),
                    None,
                )
            target_volume = sizing.buy_qty
        else:
            target_volume = raw_target_volume.quantize(
                VOLUME_QUANTIZE,
                rounding=ROUND_DOWN,
            )

        if target_volume <= ZERO:
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_message="Calculated trade volume rounded down to zero.",
                    now_ms=ts_ms,
                ),
                None,
            )

        if self._require_open_transfers and self._rules_registry is not None:
            transferable, block_reason = self._rules_registry.is_pair_transferable(
                pair=signal.pair,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                sample_base_amount=target_volume,
                sample_quote_amount=self._trade_size_usdt,
                require_known_wallets=self._require_known_wallets,
            )
            if not transferable:
                return (
                    self._failed_result(
                        signal_id=signal_id,
                        signal=signal,
                        buy_price=signal.buy_price,
                        sell_price=signal.sell_price,
                        error_message=block_reason or "Transfers suspended for pair.",
                        now_ms=ts_ms,
                    ),
                    None,
                )

        buy_wallet = self._ensure_wallet_assets(
            signal.buy_exchange,
            base_asset,
            quote_asset,
            reference_price=signal.buy_price,
        )
        sell_wallet = self._ensure_wallet_assets(
            signal.sell_exchange,
            base_asset,
            quote_asset,
            reference_price=signal.buy_price,
        )

        buy_fee_rate = self.get_taker_fee(signal.buy_exchange)
        sell_fee_rate = self.get_taker_fee(signal.sell_exchange)

        # Pre-flight wallet sufficiency & rebalance check before dispatching REST orders
        est_buy_notional = target_volume * (buy_limit_price or signal.buy_price)
        est_buy_debit = (
            est_buy_notional
            if self._fee_currency_mode == "base_on_buy"
            else est_buy_notional * (ONE + buy_fee_rate)
        )
        can_cover_quote_pre = buy_wallet[quote_asset] >= est_buy_debit or (
            self._auto_rebalance
            and self._total_asset_balance(quote_asset) >= est_buy_debit
        )
        if not can_cover_quote_pre:
            err = (
                f"Insufficient {quote_asset} balance on {signal.buy_exchange}: "
                f"have {buy_wallet[quote_asset]}, need {est_buy_debit}"
            )
            logger.warning("Paper execution failed | {}", err)
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_message=err,
                    now_ms=ts_ms,
                ),
                None,
            )

        can_cover_base_pre = sell_wallet[base_asset] >= target_volume or (
            self._auto_rebalance and self._total_asset_balance(base_asset) >= target_volume
        )
        if not can_cover_base_pre:
            err = (
                f"Insufficient {base_asset} reserve on {signal.sell_exchange}: "
                f"have {sell_wallet[base_asset]}, need {target_volume}"
            )
            logger.warning("Paper execution failed | {}", err)
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_message=err,
                    now_ms=ts_ms,
                ),
                None,
            )

        if self._auto_rebalance:
            transit_msgs_pre: list[str] = []
            if buy_wallet[quote_asset] < est_buy_debit:
                msg = self._schedule_or_execute_rebalance(
                    signal.buy_exchange,
                    quote_asset,
                    est_buy_debit,
                    ts_ms,
                )
                if msg is not None:
                    transit_msgs_pre.append(msg)
            if sell_wallet[base_asset] < target_volume:
                msg = self._schedule_or_execute_rebalance(
                    signal.sell_exchange,
                    base_asset,
                    target_volume,
                    ts_ms,
                )
                if msg is not None:
                    transit_msgs_pre.append(msg)
            if transit_msgs_pre:
                err = "; ".join(transit_msgs_pre)
                logger.info("Paper execution deferred by rebalance transit | {}", err)
                return (
                    self._failed_result(
                        signal_id=signal_id,
                        signal=signal,
                        buy_price=signal.buy_price,
                        sell_price=signal.sell_price,
                        error_message=err,
                        now_ms=ts_ms,
                    ),
                    None,
                )

        # Simulate Shadow Mode REST order dispatch (payload validation & HTTP 429 rate limits)
        buy_rest_ok = True
        sell_rest_ok = True
        buy_rest_err: str | None = None
        sell_rest_err: str | None = None
        if self._rest_client is not None:
            buy_ack = self._rest_client.dispatch_shadow_order(
                exchange=signal.buy_exchange,
                pair=signal.pair,
                side="BUY",
                qty=target_volume,
                price=buy_limit_price or signal.buy_price,
                now_ms=ts_ms,
                order_type=self._order_type,
            )
            sell_ack = self._rest_client.dispatch_shadow_order(
                exchange=signal.sell_exchange,
                pair=signal.pair,
                side="SELL",
                qty=target_volume,
                price=sell_limit_price or signal.sell_price,
                now_ms=ts_ms,
                order_type=self._order_type,
            )
            buy_rest_ok = buy_ack.accepted
            sell_rest_ok = sell_ack.accepted
            buy_rest_err = buy_ack.error_message
            sell_rest_err = sell_ack.error_message
            if buy_ack.ambiguous_fill:
                buy_rest_ok = self._rest_client.reconcile_ambiguous_order(buy_ack)
                logger.warning(
                    "Reconciled ambiguous buy REST timeout | exchange={} | cid={} | confirmed_filled={}",
                    signal.buy_exchange,
                    buy_ack.client_order_id,
                    buy_rest_ok,
                )
            if sell_ack.ambiguous_fill:
                sell_rest_ok = self._rest_client.reconcile_ambiguous_order(sell_ack)
                logger.warning(
                    "Reconciled ambiguous sell REST timeout | exchange={} | cid={} | confirmed_filled={}",
                    signal.sell_exchange,
                    sell_ack.client_order_id,
                    sell_rest_ok,
                )
            if not buy_rest_ok and not sell_rest_ok:
                err_msg = "; ".join(e for e in (buy_rest_err, sell_rest_err) if e) or "REST orders rejected."
                return (
                    self._failed_result(
                        signal_id=signal_id,
                        signal=signal,
                        buy_price=signal.buy_price,
                        sell_price=signal.sell_price,
                        error_message=err_msg,
                        now_ms=ts_ms,
                    ),
                    None,
                )

        buy_sim = (
            self._simulate_leg(
                "buy",
                buy_quote,
                buy_book,
                target_volume,
                signal.buy_price,
                limit_price=buy_limit_price,
                update_rate=update_rate,
            )
            if buy_rest_ok
            else FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=buy_rest_err or "Buy REST order rejected.",
            )
        )
        sell_sim = (
            self._simulate_leg(
                "sell",
                sell_quote,
                sell_book,
                target_volume,
                signal.sell_price,
                limit_price=sell_limit_price,
                update_rate=update_rate,
            )
            if sell_rest_ok
            else FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=sell_rest_err or "Sell REST order rejected.",
            )
        )

        # Snap actual simulated leg fills to exchange lot step_size
        if self._rules_registry is not None:
            rounded_buy_vol = self._round_exchange_qty(signal.buy_exchange, signal.pair, buy_sim.filled_volume)
            if rounded_buy_vol != buy_sim.filled_volume:
                buy_sim = FillSimulation(
                    filled_volume=rounded_buy_vol,
                    avg_price=buy_sim.avg_price,
                    top_of_book_ratio=buy_sim.top_of_book_ratio,
                    slippage_bps=buy_sim.slippage_bps,
                    fully_filled=rounded_buy_vol >= target_volume,
                    reason=buy_sim.reason,
                )
            rounded_sell_vol = self._round_exchange_qty(signal.sell_exchange, signal.pair, sell_sim.filled_volume)
            if rounded_sell_vol != sell_sim.filled_volume:
                sell_sim = FillSimulation(
                    filled_volume=rounded_sell_vol,
                    avg_price=sell_sim.avg_price,
                    top_of_book_ratio=sell_sim.top_of_book_ratio,
                    slippage_bps=sell_sim.slippage_bps,
                    fully_filled=rounded_sell_vol >= target_volume,
                    reason=sell_sim.reason,
                )

        if buy_sim.filled_volume <= ZERO and sell_sim.filled_volume <= ZERO:
            err = buy_sim.reason or sell_sim.reason or "Zero fillable book liquidity."
            logger.warning("Paper execution rejected by book depth | pair={} | {}", signal.pair, err)
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_message=err,
                    now_ms=ts_ms,
                ),
                None,
            )

        if not self._unwind_one_leg:
            matched_volume = min(buy_sim.filled_volume, sell_sim.filled_volume)
            if self._rules_registry is not None:
                matched_volume = min(
                    self._round_exchange_qty(signal.buy_exchange, signal.pair, matched_volume),
                    self._round_exchange_qty(signal.sell_exchange, signal.pair, matched_volume),
                )
            if matched_volume <= ZERO:
                err = buy_sim.reason or sell_sim.reason or "Zero fillable book liquidity."
                logger.warning("Paper execution rejected by book depth | pair={} | {}", signal.pair, err)
                return (
                    self._failed_result(
                        signal_id=signal_id,
                        signal=signal,
                        buy_price=signal.buy_price,
                        sell_price=signal.sell_price,
                        error_message=err,
                        now_ms=ts_ms,
                    ),
                    None,
                )
            if matched_volume != buy_sim.filled_volume:
                buy_sim = self._simulate_leg(
                    "buy",
                    buy_quote,
                    buy_book,
                    matched_volume,
                    signal.buy_price,
                    limit_price=buy_limit_price,
                )
            if matched_volume != sell_sim.filled_volume:
                sell_sim = self._simulate_leg(
                    "sell",
                    sell_quote,
                    sell_book,
                    matched_volume,
                    signal.sell_price,
                    limit_price=sell_limit_price,
                )

        buy_vol = buy_sim.filled_volume
        sell_vol = sell_sim.filled_volume
        executed_buy_price = buy_sim.avg_price if buy_vol > ZERO else signal.buy_price
        executed_sell_price = sell_sim.avg_price if sell_vol > ZERO else signal.sell_price

        buy_notional = buy_vol * executed_buy_price
        sell_notional = sell_vol * executed_sell_price
        if self._fee_currency_mode == "base_on_buy":
            buy_fee_base = (buy_vol * buy_fee_rate).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
            buy_received_base = buy_vol - buy_fee_base
            buy_fee = buy_fee_base * executed_buy_price
            total_buy_debit = buy_notional
        else:
            buy_fee_base = ZERO
            buy_received_base = buy_vol
            buy_fee = buy_notional * buy_fee_rate
            total_buy_debit = buy_notional + buy_fee
        sell_fee = sell_notional * sell_fee_rate

        # Pre-flight wallet sufficiency & rebalance check before sending either market order
        can_cover_quote = buy_wallet[quote_asset] >= total_buy_debit or (
            self._auto_rebalance
            and self._total_asset_balance(quote_asset) >= total_buy_debit
        )
        if not can_cover_quote:
            err = (
                f"Insufficient {quote_asset} balance on {signal.buy_exchange}: "
                f"have {buy_wallet[quote_asset]}, need {total_buy_debit}"
            )
            logger.warning("Paper execution failed | {}", err)
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=executed_buy_price,
                    sell_price=executed_sell_price,
                    error_message=err,
                    now_ms=ts_ms,
                ),
                None,
            )

        can_cover_base = sell_wallet[base_asset] >= sell_vol or (
            self._auto_rebalance and self._total_asset_balance(base_asset) >= sell_vol
        )
        if not can_cover_base:
            err = (
                f"Insufficient {base_asset} reserve on {signal.sell_exchange}: "
                f"have {sell_wallet[base_asset]}, need {sell_vol}"
            )
            logger.warning("Paper execution failed | {}", err)
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=executed_buy_price,
                    sell_price=executed_sell_price,
                    error_message=err,
                    now_ms=ts_ms,
                ),
                None,
            )

        if self._auto_rebalance:
            transit_msgs: list[str] = []
            if buy_wallet[quote_asset] < total_buy_debit:
                msg = self._schedule_or_execute_rebalance(
                    signal.buy_exchange,
                    quote_asset,
                    total_buy_debit,
                    ts_ms,
                )
                if msg is not None:
                    transit_msgs.append(msg)
            if sell_wallet[base_asset] < sell_vol:
                msg = self._schedule_or_execute_rebalance(
                    signal.sell_exchange,
                    base_asset,
                    sell_vol,
                    ts_ms,
                )
                if msg is not None:
                    transit_msgs.append(msg)
            if transit_msgs:
                err = "; ".join(transit_msgs)
                logger.info("Paper execution deferred by rebalance transit | {}", err)
                return (
                    self._failed_result(
                        signal_id=signal_id,
                        signal=signal,
                        buy_price=executed_buy_price,
                        sell_price=executed_sell_price,
                        error_message=err,
                        now_ms=ts_ms,
                    ),
                    None,
                )

        if buy_sim.slippage_bps > ZERO or sell_sim.slippage_bps > ZERO or min(buy_vol, sell_vol) < target_volume:
            logger.info(
                "Simulated book impact | pair={} | target_vol={} | buy_vol={} | sell_vol={} | "
                "buy_vwap={} (slip={}bps) | sell_vwap={} (slip={}bps)",
                signal.pair,
                target_volume,
                buy_vol,
                sell_vol,
                executed_buy_price,
                buy_sim.slippage_bps,
                executed_sell_price,
                sell_sim.slippage_bps,
            )

        # Apply executed primary legs
        if buy_vol > ZERO:
            buy_wallet[quote_asset] -= total_buy_debit
            buy_wallet[base_asset] += buy_received_base
        if sell_vol > ZERO:
            sell_wallet[base_asset] -= sell_vol
            sell_wallet[quote_asset] += sell_notional - sell_fee

        fees_total_usdt = buy_fee + sell_fee
        if buy_vol == sell_vol:
            net_pnl_usdt = (sell_notional - buy_notional) - fees_total_usdt
            volume = buy_vol
            return (
                ExecutionResult(
                    signal_id=signal_id,
                    buy_exchange=signal.buy_exchange,
                    sell_exchange=signal.sell_exchange,
                    executed_buy_price=executed_buy_price,
                    executed_sell_price=executed_sell_price,
                    volume=volume,
                    net_pnl_usdt=net_pnl_usdt,
                    fees_total_usdt=fees_total_usdt,
                    success=True,
                    error_message=None,
                    timestamp_ms=ts_ms,
                ),
                None,
            )

        # Asymmetric fill -> build unwind context for either deferred or immediate market unwind
        if buy_vol > sell_vol:
            acquired_base = (
                buy_received_base
                if self._fee_currency_mode == "base_on_buy"
                else buy_vol
            )
            excess = max(ZERO, acquired_base - sell_vol)
            unwind_target = (
                self._round_exchange_qty(
                    signal.buy_exchange,
                    signal.pair,
                    min(excess, buy_wallet[base_asset]),
                )
                if self._rules_registry is not None
                else min(excess, buy_wallet[base_asset])
            )
            ctx = DeferredUnwindContext(
                signal_id=signal_id,
                signal=signal,
                base_asset=base_asset,
                quote_asset=quote_asset,
                unwind_exchange=signal.buy_exchange,
                unwind_side="sell",
                unwind_target_vol=unwind_target,
                buy_vol=buy_vol,
                sell_vol=sell_vol,
                executed_buy_price=executed_buy_price,
                executed_sell_price=executed_sell_price,
                buy_notional=buy_notional,
                sell_notional=sell_notional,
                primary_fees_usdt=fees_total_usdt,
                primary_settled_at_ms=ts_ms,
            )
            if defer_one_leg_unwind:
                return None, ctx
            res, _ = self.complete_deferred_unwind(
                ctx,
                unwind_quote=buy_quote,
                unwind_book=buy_book,
                now_ms=ts_ms,
            )
            return res, None

        excess = sell_vol - buy_vol
        unwind_target = (
            self._round_exchange_qty(signal.sell_exchange, signal.pair, excess)
            if self._rules_registry is not None
            else excess
        )
        ctx = DeferredUnwindContext(
            signal_id=signal_id,
            signal=signal,
            base_asset=base_asset,
            quote_asset=quote_asset,
            unwind_exchange=signal.sell_exchange,
            unwind_side="buy",
            unwind_target_vol=unwind_target,
            buy_vol=buy_vol,
            sell_vol=sell_vol,
            executed_buy_price=executed_buy_price,
            executed_sell_price=executed_sell_price,
            buy_notional=buy_notional,
            sell_notional=sell_notional,
            primary_fees_usdt=fees_total_usdt,
            primary_settled_at_ms=ts_ms,
        )
        if defer_one_leg_unwind:
            return None, ctx
        res, _ = self.complete_deferred_unwind(
            ctx,
            unwind_quote=sell_quote,
            unwind_book=sell_book,
            now_ms=ts_ms,
        )
        return res, None
