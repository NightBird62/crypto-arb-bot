"""Pure domain portfolio ledger, virtual wallets, rebalancing, and Mark-to-Market valuation.

Pure stdlib + Decimal: zero I/O, zero logging, zero wall-clock time calls.
"""

import heapq
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_DOWN, Decimal
from types import MappingProxyType

from arb_bot.core.errors import ExecutionErrorCode
from arb_bot.core.exchange_rules import ExchangeRulesRegistry, TransferCheckResult
from arb_bot.core.market_state import MarketSnapshot
from arb_bot.core.models import TradeSignal
from arb_bot.core.types import (
    ONE,
    TWO,
    VOLUME_QUANTIZE,
    ZERO,
    ExchangeId,
    FeeMode,
    RebalanceEventKind,
    Side,
    split_pair,
    to_strict_decimal,
)


@dataclass(frozen=True, slots=True)
class PendingTransfer:
    """Simulated in-transit inter-exchange rebalance transfer (no sleep)."""

    asset: str
    from_exchange: ExchangeId
    to_exchange: ExchangeId
    send_amount: Decimal
    receive_amount: Decimal
    fee_amount: Decimal
    reference_price_usdt: Decimal
    initiated_at_ms: int
    arrival_ms: int


@dataclass(frozen=True, slots=True)
class SettledRebalanceFee:
    """Realized rebalance transfer fee converted to USDT for profit accounting."""

    asset: str
    from_exchange: ExchangeId
    to_exchange: ExchangeId
    fee_amount: Decimal
    fee_usdt: Decimal
    timestamp_ms: int


@dataclass(frozen=True, slots=True)
class PortfolioValuation:
    """Exact Decimal Mark-to-Market valuation across all exchange wallets."""

    timestamp_ms: int
    total_equity_usdt: Decimal
    initial_equity_usdt: Decimal
    unpriced_assets: tuple[str, ...]
    asset_values_usdt: Mapping[str, Decimal]


@dataclass(frozen=True, slots=True)
class PortfolioBalancesSnapshot:
    """Immutable snapshot of virtual exchange wallets and baseline inventory for safe reads."""

    balances: Mapping[ExchangeId, Mapping[str, Decimal]]
    pending_transfers: tuple[PendingTransfer, ...]
    initial_asset_quantities: Mapping[str, Decimal]
    initial_asset_entry_prices: Mapping[str, Decimal]

    def get_balance(self, exchange: ExchangeId | str, asset: str) -> Decimal:
        """Return balance for `(exchange, asset)` in this snapshot."""
        return self.balances.get(ExchangeId.parse(exchange), {}).get(asset.upper(), ZERO)


@dataclass(frozen=True, slots=True)
class DeferredUnwindContext:
    """State of an executed asymmetric primary fill awaiting a delayed one-leg market unwind."""

    signal_id: str
    signal: TradeSignal
    base_asset: str
    quote_asset: str
    unwind_exchange: ExchangeId
    unwind_side: Side
    unwind_target_vol: Decimal
    buy_vol: Decimal
    sell_vol: Decimal
    executed_buy_price: Decimal
    executed_sell_price: Decimal
    buy_notional: Decimal
    sell_notional: Decimal
    primary_fees_usdt: Decimal
    primary_settled_at_ms: int


@dataclass(frozen=True, slots=True)
class RebalanceEvent:
    """Informational rebalance lifecycle record returned by PortfolioLedger."""

    kind: RebalanceEventKind
    asset: str
    from_exchange: ExchangeId
    to_exchange: ExchangeId
    send_amount: Decimal
    receive_amount: Decimal
    fee_amount: Decimal
    network: str | None = None
    delay_ms: int = 0


@dataclass(frozen=True, slots=True)
class BalanceReservationResult:
    """Outcome of checking balance sufficiency and optional auto-rebalancing."""

    ok: bool
    error_code: ExecutionErrorCode | None = None
    reason: str | None = None
    events: tuple[RebalanceEvent, ...] = ()

    def __bool__(self) -> bool:
        return self.ok


class PortfolioLedger:
    """Manages virtual exchange wallets, rebalancing, fee accounting, and MTM valuation."""

    def __init__(
        self,
        *,
        initial_usdt_balance: Decimal | str = Decimal("1000"),
        initial_crypto_balance: Decimal | str = Decimal("1000"),
        exchanges: Sequence[ExchangeId | str] = (ExchangeId.BINANCE, ExchangeId.BYBIT),
        pairs: Sequence[str] = ("SOL/USDT", "LINK/USDT", "ARB/USDT"),
        initial_balances: Mapping[ExchangeId | str, Mapping[str, Decimal | str]] | None = None,
        auto_rebalance: bool = False,
        rebalance_delay_ms: int = 0,
        rebalance_fee_pct: Decimal | str = ZERO,
        initial_crypto_value_usdt: Decimal | str | None = None,
        rules_registry: ExchangeRulesRegistry | None = None,
        require_known_wallets: bool = False,
    ) -> None:
        if rebalance_delay_ms < 0:
            raise ValueError("rebalance_delay_ms must be non-negative.")

        self._auto_rebalance = bool(auto_rebalance)
        self._rebalance_delay_ms = rebalance_delay_ms
        self._rebalance_fee_pct = to_strict_decimal(rebalance_fee_pct, "rebalance_fee_pct")
        if self._rebalance_fee_pct < ZERO or self._rebalance_fee_pct >= ONE:
            raise ValueError("rebalance_fee_pct must be in [0, 1).")

        self._initial_crypto_value_usdt = (
            to_strict_decimal(initial_crypto_value_usdt, "initial_crypto_value_usdt")
            if initial_crypto_value_usdt is not None
            else None
        )
        if self._initial_crypto_value_usdt is not None and self._initial_crypto_value_usdt < ZERO:
            raise ValueError("initial_crypto_value_usdt must be non-negative.")

        self._initial_usdt_balance = to_strict_decimal(
            initial_usdt_balance,
            "initial_usdt_balance",
        )
        self._initial_crypto_balance = to_strict_decimal(
            initial_crypto_balance,
            "initial_crypto_balance",
        )
        if self._initial_usdt_balance < ZERO or self._initial_crypto_balance < ZERO:
            raise ValueError("Initial virtual balances must be non-negative.")

        self._rules_registry = rules_registry
        self._require_known_wallets = bool(require_known_wallets)
        self._transfer_seq = 0
        self._pending_transfers: list[tuple[int, int, PendingTransfer]] = []
        self._settled_rebalance_fees: list[SettledRebalanceFee] = []
        self._asset_reference_prices: dict[str, Decimal] = {"USDT": ONE}

        self._balances: dict[ExchangeId, dict[str, Decimal]] = {}
        for ex in exchanges:
            ex_id = ExchangeId.parse(ex)
            wallet = self._balances.setdefault(ex_id, {})
            wallet["USDT"] = self._initial_usdt_balance
            for pair in pairs:
                base_asset, quote_asset = split_pair(pair)
                wallet.setdefault(quote_asset, self._initial_usdt_balance)
                if self._initial_crypto_value_usdt is None:
                    wallet.setdefault(base_asset, self._initial_crypto_balance)

        if initial_balances is not None:
            for ex, assets in initial_balances.items():
                ex_wallet = self._balances.setdefault(ExchangeId.parse(ex), {})
                for asset, amount in assets.items():
                    parsed_amount = to_strict_decimal(
                        amount,
                        f"initial_balances[{ex}][{asset}]",
                    )
                    if parsed_amount < ZERO:
                        raise ValueError(
                            f"Initial balance for {ex}:{asset} must be non-negative."
                        )
                    ex_wallet[asset.upper()] = parsed_amount

        self._initial_balances_snapshot: dict[ExchangeId, dict[str, Decimal]] = {
            ex: dict(wallet) for ex, wallet in self._balances.items()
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

    def reset(self) -> None:
        """Restore virtual exchange wallets to their initial configured balances."""
        self._balances = {
            ex: dict(wallet) for ex, wallet in self._initial_balances_snapshot.items()
        }
        self._pending_transfers.clear()
        self._transfer_seq = 0
        self._settled_rebalance_fees.clear()
        self._asset_reference_prices = {"USDT": ONE}
        self._initial_asset_entry_prices = {"USDT": ONE}
        self._rebuild_initial_asset_quantities()

    def update_parameters(
        self,
        *,
        auto_rebalance: bool | None = None,
        rebalance_delay_ms: int | None = None,
        rebalance_fee_pct: Decimal | str | None = None,
        require_known_wallets: bool | None = None,
        rules_registry: ExchangeRulesRegistry | None = None,
    ) -> None:
        """Dynamically update rebalancing parameters during configuration reload."""
        if auto_rebalance is not None:
            self._auto_rebalance = bool(auto_rebalance)
        if rebalance_delay_ms is not None:
            if rebalance_delay_ms < 0:
                raise ValueError("rebalance_delay_ms must be non-negative.")
            self._rebalance_delay_ms = rebalance_delay_ms
        if rebalance_fee_pct is not None:
            parsed_fee = to_strict_decimal(rebalance_fee_pct, "rebalance_fee_pct")
            if parsed_fee < ZERO or parsed_fee >= ONE:
                raise ValueError("rebalance_fee_pct must be in [0, 1).")
            self._rebalance_fee_pct = parsed_fee
        if require_known_wallets is not None:
            self._require_known_wallets = bool(require_known_wallets)
        if rules_registry is not None:
            self._rules_registry = rules_registry

    @property
    def initial_crypto_value_usdt(self) -> Decimal | None:
        """Configured USDT-equivalent target per pair for lazy base-asset seeding."""
        return self._initial_crypto_value_usdt

    @property
    def pending_transfers_count(self) -> int:
        """Number of simulated inter-exchange transfers currently in transit."""
        return len(self._pending_transfers)

    def has_asset(self, exchange: ExchangeId | str, asset: str) -> bool:
        """Return True if `asset` has been initialized in `exchange`'s wallet."""
        return asset.upper() in self._balances.get(ExchangeId.parse(exchange), {})

    def get_balance(self, exchange: ExchangeId | str, asset: str) -> Decimal:
        """Return current virtual balance for `(exchange, asset)`."""
        return self._balances.get(ExchangeId.parse(exchange), {}).get(asset.upper(), ZERO)

    def get_balances(self) -> dict[ExchangeId, dict[str, Decimal]]:
        """Return a deep copy of all virtual exchange wallets."""
        return {ex: dict(wallet) for ex, wallet in self._balances.items()}

    def snapshot(self) -> PortfolioBalancesSnapshot:
        """Capture an immutable PortfolioBalancesSnapshot for concurrent-safe valuation/reading."""
        return PortfolioBalancesSnapshot(
            balances=MappingProxyType(
                {ex: MappingProxyType(dict(wallet)) for ex, wallet in self._balances.items()}
            ),
            pending_transfers=tuple(entry[2] for entry in self._pending_transfers),
            initial_asset_quantities=MappingProxyType(dict(self._initial_asset_quantities)),
            initial_asset_entry_prices=MappingProxyType(dict(self._initial_asset_entry_prices)),
        )

    def total_asset_balance(self, asset: str) -> Decimal:
        """Return aggregate virtual balance of `asset` across all exchange wallets."""
        asset_key = asset.upper()
        return sum((wallet.get(asset_key, ZERO) for wallet in self._balances.values()), ZERO)

    def in_transit_asset_balance(
        self,
        asset: str,
        *,
        to_exchange: ExchangeId | None = None,
    ) -> Decimal:
        """Return aggregate net receive_amount of `asset` currently in transit."""
        asset_key = asset.upper()
        return sum(
            (
                xfer.receive_amount
                for _, _, xfer in self._pending_transfers
                if xfer.asset == asset_key
                and (to_exchange is None or xfer.to_exchange == to_exchange)
            ),
            ZERO,
        )

    def set_reference_price(self, base_asset: str, price_usdt: Decimal) -> None:
        """Record latest reference price in USDT for `base_asset`."""
        if price_usdt > ZERO:
            self._asset_reference_prices[base_asset.upper()] = price_usdt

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
        from_exchange: ExchangeId,
        to_exchange: ExchangeId,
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

    def process_pending_transfers(self, now_ms: int) -> list[PendingTransfer]:
        """Credit any simulated inter-exchange transfers whose arrival time has elapsed."""
        settled: list[PendingTransfer] = []
        while self._pending_transfers and self._pending_transfers[0][0] <= now_ms:
            _, _, xfer = heapq.heappop(self._pending_transfers)
            wallet = self._balances.setdefault(xfer.to_exchange, {})
            wallet[xfer.asset] = wallet.get(xfer.asset, ZERO) + xfer.receive_amount
            self._record_rebalance_fee(
                asset=xfer.asset,
                from_exchange=xfer.from_exchange,
                to_exchange=xfer.to_exchange,
                fee_amount=xfer.fee_amount,
                reference_price_usdt=xfer.reference_price_usdt,
                timestamp_ms=now_ms,
            )
            settled.append(xfer)
        return settled

    def ensure_wallet_assets(
        self,
        exchange: ExchangeId | str,
        base_asset: str,
        quote_asset: str,
        *,
        reference_price: Decimal | None = None,
    ) -> dict[str, Decimal]:
        """Ensure wallet and previously unseen assets are initialized with defaults."""
        ex_id = ExchangeId.parse(exchange)
        base_key = base_asset.upper()
        quote_key = quote_asset.upper()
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
                if quote_key not in ex_wallet:
                    ex_wallet[quote_key] = self._initial_usdt_balance
                    self._initial_asset_quantities[quote_key] = (
                        self._initial_asset_quantities.get(quote_key, ZERO)
                        + self._initial_usdt_balance
                    )
                if base_key not in ex_wallet:
                    ex_wallet[base_key] = default_base
                    self._initial_asset_quantities[base_key] = (
                        self._initial_asset_quantities.get(base_key, ZERO) + default_base
                    )
            self._initial_asset_entry_prices.setdefault(base_key, reference_price)

        wallet = self._balances.setdefault(ex_id, {})
        if quote_key not in wallet:
            wallet[quote_key] = self._initial_usdt_balance
            self._initial_asset_quantities[quote_key] = (
                self._initial_asset_quantities.get(quote_key, ZERO)
                + self._initial_usdt_balance
            )
        if base_key not in wallet:
            wallet[base_key] = default_base
            self._initial_asset_quantities[base_key] = (
                self._initial_asset_quantities.get(base_key, ZERO) + default_base
            )
            if reference_price is not None and reference_price > ZERO:
                self._initial_asset_entry_prices.setdefault(base_key, reference_price)
        return wallet

    def _has_in_transit_transfer(self, target_exchange: ExchangeId, asset: str) -> bool:
        asset_key = asset.upper()
        return any(
            xfer.to_exchange == target_exchange and xfer.asset == asset_key
            for _, _, xfer in self._pending_transfers
        )

    def _select_rebalance_donors(
        self,
        *,
        target_exchange: ExchangeId,
        asset_key: str,
        requested_amount: Decimal,
    ) -> tuple[list[ExchangeId], dict[ExchangeId, TransferCheckResult], str | None]:
        """Return candidate donor exchanges sorted by balance and optional per-donor transfer checks."""
        donors = sorted(
            (ex for ex in self._balances if ex != target_exchange),
            key=lambda ex: self._balances[ex].get(asset_key, ZERO),
            reverse=True,
        )
        if self._rules_registry is None:
            return donors, {}, None

        allowed_donors: list[ExchangeId] = []
        donor_checks: dict[ExchangeId, TransferCheckResult] = {}
        last_block_reason: str | None = None
        for donor in donors:
            donor_bal = self._balances[donor].get(asset_key, ZERO)
            if donor_bal <= ZERO:
                continue
            check = self._rules_registry.check_transfer(
                asset=asset_key,
                from_exchange=donor,
                to_exchange=target_exchange,
                amount=min(donor_bal, requested_amount),
                fallback_delay_ms=self._rebalance_delay_ms,
                fallback_fee_pct=self._rebalance_fee_pct,
                require_known_wallets=self._require_known_wallets,
            )
            if check.allowed:
                allowed_donors.append(donor)
                donor_checks[donor] = check
            elif last_block_reason is None:
                last_block_reason = check.reason
        return allowed_donors, donor_checks, last_block_reason

    def _compute_donor_transfer_terms(
        self,
        *,
        donor: ExchangeId,
        asset_key: str,
        send_amount: Decimal,
        check: TransferCheckResult | None,
    ) -> tuple[Decimal, int, str | None]:
        """Return `(fee_amount, delay_ms, network)` for a single donor transfer."""
        flat_fee: Decimal | None
        if check is not None and check.network is not None:
            delay_ms = check.estimated_delay_ms
            network = check.network
            flat_fee = check.withdraw_fee_asset
        else:
            delay_ms = self._rebalance_delay_ms
            network = None
            flat_fee = (
                self._rules_registry.get_withdrawal_fee_override(donor, asset_key, None)
                if self._rules_registry is not None
                else None
            )

        if flat_fee is not None and flat_fee > ZERO:
            fee_amount = min(
                send_amount,
                flat_fee.quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN),
            )
        elif flat_fee is not None and flat_fee == ZERO and check is not None and check.network is not None:
            fee_amount = ZERO
        elif self._rebalance_fee_pct > ZERO:
            fee_amount = (send_amount * self._rebalance_fee_pct).quantize(
                VOLUME_QUANTIZE,
                rounding=ROUND_DOWN,
            )
        else:
            fee_amount = ZERO
        return fee_amount, delay_ms, network

    def _plan_donor_transfers(
        self,
        *,
        donors: Sequence[ExchangeId],
        donor_checks: Mapping[ExchangeId, TransferCheckResult],
        asset_key: str,
        deficit: Decimal,
        target_level: Decimal,
        current: Decimal,
    ) -> tuple[
        dict[ExchangeId, Decimal],
        list[tuple[ExchangeId, Decimal, Decimal, Decimal, int, str | None]],
        Decimal,
    ]:
        """Allocate sends across donors, compute per-donor fees, and top up multi-donor flat fees."""
        net_factor = ONE - self._rebalance_fee_pct
        min_send = (
            (deficit / net_factor).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN) + VOLUME_QUANTIZE
            if self._rebalance_fee_pct > ZERO
            else deficit
        )
        first_check = donor_checks.get(donors[0]) if donors else None
        if first_check is not None and first_check.network is not None and first_check.withdraw_fee_asset > ZERO:
            min_send = max(min_send, deficit + first_check.withdraw_fee_asset)

        donor_virtual: dict[ExchangeId, Decimal] = {
            donor: self._balances[donor].get(asset_key, ZERO) for donor in donors
        }
        allocated_by_donor: dict[ExchangeId, Decimal] = {}
        remaining_desired = max(min_send, target_level - current)

        # Pass 1: draw surplus above equal-balance target_level
        for donor in donors:
            if remaining_desired <= ZERO:
                break
            surplus = donor_virtual[donor] - target_level
            if surplus <= ZERO:
                continue
            transfer = min(surplus, remaining_desired)
            donor_virtual[donor] -= transfer
            allocated_by_donor[donor] = allocated_by_donor.get(donor, ZERO) + transfer
            remaining_desired -= transfer

        # Pass 2: draw remaining needed amount from any donor balance if surplus fell short
        moved_so_far = sum(allocated_by_donor.values(), ZERO)
        still_needed = min_send - moved_so_far
        for donor in donors:
            if still_needed <= ZERO:
                break
            avail = donor_virtual[donor]
            if avail <= ZERO:
                continue
            transfer = min(avail, still_needed)
            donor_virtual[donor] -= transfer
            allocated_by_donor[donor] = allocated_by_donor.get(donor, ZERO) + transfer
            still_needed -= transfer

        def _build_plan() -> tuple[
            list[tuple[ExchangeId, Decimal, Decimal, Decimal, int, str | None]],
            Decimal,
        ]:
            planned: list[tuple[ExchangeId, Decimal, Decimal, Decimal, int, str | None]] = []
            receive_sum = ZERO
            for donor in donors:
                send_amount = allocated_by_donor.get(donor, ZERO)
                if send_amount <= ZERO:
                    continue
                fee_amount, delay_ms, network = self._compute_donor_transfer_terms(
                    donor=donor,
                    asset_key=asset_key,
                    send_amount=send_amount,
                    check=donor_checks.get(donor),
                )
                receive_amount = send_amount - fee_amount
                planned.append((donor, send_amount, receive_amount, fee_amount, delay_ms, network))
                receive_sum += receive_amount
            return planned, receive_sum

        planned_transfers, total_receive = _build_plan()

        # Pass 3: top up any shortfall caused by multi-donor flat fees
        if total_receive < deficit:
            shortfall = deficit - total_receive
            for donor in donors:
                if shortfall <= ZERO:
                    break
                avail = donor_virtual[donor]
                if avail <= ZERO:
                    continue
                extra = min(avail, shortfall)
                donor_virtual[donor] -= extra
                allocated_by_donor[donor] = allocated_by_donor.get(donor, ZERO) + extra
                shortfall -= extra
            planned_transfers, total_receive = _build_plan()

        return donor_virtual, planned_transfers, total_receive

    def _commit_planned_transfers(
        self,
        *,
        target_exchange: ExchangeId,
        target_wallet: dict[str, Decimal],
        asset_key: str,
        donor_virtual: Mapping[ExchangeId, Decimal],
        planned_transfers: Sequence[tuple[ExchangeId, Decimal, Decimal, Decimal, int, str | None]],
        now_ms: int,
    ) -> tuple[bool, list[RebalanceEvent], int]:
        """Debit donors, settle immediate or schedule delayed transfers, and emit RebalanceEvents."""
        for donor, new_bal in donor_virtual.items():
            self._balances[donor][asset_key] = new_bal

        events: list[RebalanceEvent] = []
        ref_price_usdt = self._asset_reference_prices.get(asset_key, ZERO)
        any_delayed = False
        max_delay_ms = 0

        for donor, send_amount, receive_amount, fee_amount, delay_ms, network in planned_transfers:
            if delay_ms <= 0:
                target_wallet[asset_key] = target_wallet.get(asset_key, ZERO) + receive_amount
                self._record_rebalance_fee(
                    asset=asset_key,
                    from_exchange=donor,
                    to_exchange=target_exchange,
                    fee_amount=fee_amount,
                    reference_price_usdt=ref_price_usdt,
                    timestamp_ms=now_ms,
                )
                events.append(
                    RebalanceEvent(
                        kind=RebalanceEventKind.REBALANCED,
                        asset=asset_key,
                        from_exchange=donor,
                        to_exchange=target_exchange,
                        send_amount=send_amount,
                        receive_amount=receive_amount,
                        fee_amount=fee_amount,
                        network=network,
                    )
                )
                continue

            any_delayed = True
            max_delay_ms = max(max_delay_ms, delay_ms)
            arrival_ms = now_ms + delay_ms
            self._transfer_seq += 1
            heapq.heappush(
                self._pending_transfers,
                (
                    arrival_ms,
                    self._transfer_seq,
                    PendingTransfer(
                        asset=asset_key,
                        from_exchange=donor,
                        to_exchange=target_exchange,
                        send_amount=send_amount,
                        receive_amount=receive_amount,
                        fee_amount=fee_amount,
                        reference_price_usdt=ref_price_usdt,
                        initiated_at_ms=now_ms,
                        arrival_ms=arrival_ms,
                    ),
                ),
            )
            events.append(
                RebalanceEvent(
                    kind=RebalanceEventKind.TRANSFER_INITIATED,
                    asset=asset_key,
                    from_exchange=donor,
                    to_exchange=target_exchange,
                    send_amount=send_amount,
                    receive_amount=receive_amount,
                    fee_amount=fee_amount,
                    network=network,
                    delay_ms=delay_ms,
                )
            )

        return any_delayed, events, max_delay_ms

    def _schedule_or_execute_rebalance(
        self,
        target_exchange: ExchangeId,
        asset: str,
        required_amount: Decimal,
        now_ms: int,
    ) -> tuple[ExecutionErrorCode | None, str | None, list[RebalanceEvent]]:
        """Rebalance `asset` into `target_exchange` immediately or via delayed transit."""
        asset_key = asset.upper()
        target_wallet = self._balances[target_exchange]
        current = target_wallet.get(asset_key, ZERO)
        deficit = required_amount - current
        if deficit <= ZERO:
            return None, None, []

        if self._has_in_transit_transfer(target_exchange, asset_key):
            return (
                ExecutionErrorCode.REBALANCE_IN_TRANSIT,
                f"Rebalance transfer for {asset_key} to {target_exchange} already in transit "
                f"(have {current}, need {required_amount})",
                [],
            )

        num_exchanges = max(len(self._balances), 1)
        target_level = (self.total_asset_balance(asset_key) / Decimal(num_exchanges)).quantize(
            VOLUME_QUANTIZE,
            rounding=ROUND_DOWN,
        )
        donors, donor_checks, last_block_reason = self._select_rebalance_donors(
            target_exchange=target_exchange,
            asset_key=asset_key,
            requested_amount=max(deficit, target_level - current),
        )
        if self._rules_registry is not None and not donors:
            return (
                ExecutionErrorCode.TRANSFERS_SUSPENDED,
                last_block_reason
                or f"Rebalance blocked: transfers unavailable for {asset_key} to {target_exchange}",
                [],
            )

        donor_virtual, planned_transfers, total_receive = self._plan_donor_transfers(
            donors=donors,
            donor_checks=donor_checks,
            asset_key=asset_key,
            deficit=deficit,
            target_level=target_level,
            current=current,
        )
        if current + total_receive < required_amount:
            return (
                ExecutionErrorCode.INSUFFICIENT_BALANCE,
                f"Insufficient {asset_key} balance across exchanges after transfer fee: "
                f"can reach {current + total_receive}, need {required_amount}",
                [],
            )

        any_delayed, events, max_delay_ms = self._commit_planned_transfers(
            target_exchange=target_exchange,
            target_wallet=target_wallet,
            asset_key=asset_key,
            donor_virtual=donor_virtual,
            planned_transfers=planned_transfers,
            now_ms=now_ms,
        )
        if any_delayed:
            return (
                ExecutionErrorCode.REBALANCE_IN_TRANSIT,
                f"Rebalance transfer initiated for {asset_key} to {target_exchange} "
                f"(arrives in {max_delay_ms}ms)",
                events,
            )
        return None, None, events

    def ensure_funds_or_rebalance(
        self,
        *,
        buy_exchange: ExchangeId,
        sell_exchange: ExchangeId,
        base_asset: str,
        quote_asset: str,
        required_quote_on_buy: Decimal,
        required_base_on_sell: Decimal,
        now_ms: int,
    ) -> BalanceReservationResult:
        """Verify buy-side quote and sell-side base sufficiency, triggering auto-rebalance if enabled."""
        buy_wallet = self._balances[buy_exchange]
        sell_wallet = self._balances[sell_exchange]

        can_cover_quote = buy_wallet.get(quote_asset, ZERO) >= required_quote_on_buy or (
            self._auto_rebalance
            and (self.total_asset_balance(quote_asset) + self.in_transit_asset_balance(quote_asset))
            >= required_quote_on_buy
        )
        if not can_cover_quote:
            return BalanceReservationResult(
                ok=False,
                error_code=ExecutionErrorCode.INSUFFICIENT_BALANCE,
                reason=(
                    f"Insufficient {quote_asset} balance on {buy_exchange}: "
                    f"have {buy_wallet.get(quote_asset, ZERO)}, need {required_quote_on_buy}"
                ),
            )

        can_cover_base = sell_wallet.get(base_asset, ZERO) >= required_base_on_sell or (
            self._auto_rebalance
            and (self.total_asset_balance(base_asset) + self.in_transit_asset_balance(base_asset))
            >= required_base_on_sell
        )
        if not can_cover_base:
            return BalanceReservationResult(
                ok=False,
                error_code=ExecutionErrorCode.INSUFFICIENT_BALANCE,
                reason=(
                    f"Insufficient {base_asset} reserve on {sell_exchange}: "
                    f"have {sell_wallet.get(base_asset, ZERO)}, need {required_base_on_sell}"
                ),
            )

        if not self._auto_rebalance:
            return BalanceReservationResult(ok=True)

        events: list[RebalanceEvent] = []
        transit_msgs: list[str] = []
        last_code: ExecutionErrorCode | None = None

        if buy_wallet.get(quote_asset, ZERO) < required_quote_on_buy:
            code, msg, ev = self._schedule_or_execute_rebalance(
                buy_exchange,
                quote_asset,
                required_quote_on_buy,
                now_ms,
            )
            events.extend(ev)
            if msg is not None:
                last_code = code
                transit_msgs.append(msg)

        if sell_wallet.get(base_asset, ZERO) < required_base_on_sell:
            code, msg, ev = self._schedule_or_execute_rebalance(
                sell_exchange,
                base_asset,
                required_base_on_sell,
                now_ms,
            )
            events.extend(ev)
            if msg is not None:
                last_code = code
                transit_msgs.append(msg)

        if transit_msgs:
            return BalanceReservationResult(
                ok=False,
                error_code=last_code or ExecutionErrorCode.REBALANCE_IN_TRANSIT,
                reason="; ".join(transit_msgs),
                events=tuple(events),
            )
        return BalanceReservationResult(ok=True, events=tuple(events))

    def apply_primary_fills(
        self,
        *,
        buy_exchange: ExchangeId,
        sell_exchange: ExchangeId,
        base_asset: str,
        quote_asset: str,
        buy_vol: Decimal,
        total_buy_debit: Decimal,
        buy_received_base: Decimal,
        sell_vol: Decimal,
        sell_notional: Decimal,
        sell_fee: Decimal,
    ) -> None:
        """Apply executed primary buy and sell leg deltas to exchange wallets."""
        if buy_vol > ZERO:
            buy_wallet = self._balances[buy_exchange]
            buy_wallet[quote_asset] -= total_buy_debit
            buy_wallet[base_asset] += buy_received_base
        if sell_vol > ZERO:
            sell_wallet = self._balances[sell_exchange]
            sell_wallet[base_asset] -= sell_vol
            sell_wallet[quote_asset] += sell_notional - sell_fee

    def apply_unwind_sell(
        self,
        *,
        exchange: ExchangeId,
        base_asset: str,
        quote_asset: str,
        unwind_vol: Decimal,
        unwind_notional: Decimal,
        unwind_fee: Decimal,
    ) -> None:
        """Apply market-sell unwind deltas on `exchange`."""
        if unwind_vol <= ZERO:
            return
        wallet = self._balances[exchange]
        wallet[base_asset] -= unwind_vol
        wallet[quote_asset] += unwind_notional - unwind_fee

    def apply_unwind_buy(
        self,
        *,
        exchange: ExchangeId,
        base_asset: str,
        quote_asset: str,
        unwind_vol: Decimal,
        unwind_notional: Decimal,
        unwind_fee_rate: Decimal,
        fee_mode: FeeMode,
    ) -> Decimal:
        """Apply market-buy unwind deltas on `exchange` and return fee in USDT."""
        if unwind_vol <= ZERO:
            return ZERO
        wallet = self._balances[exchange]
        avg_price = unwind_notional / unwind_vol
        if fee_mode is FeeMode.BASE_ON_BUY:
            fee_base = (unwind_vol * unwind_fee_rate).quantize(
                VOLUME_QUANTIZE,
                rounding=ROUND_DOWN,
            )
            wallet[quote_asset] -= unwind_notional
            wallet[base_asset] += unwind_vol - fee_base
            return fee_base * avg_price
        unwind_fee = unwind_notional * unwind_fee_rate
        wallet[quote_asset] -= unwind_notional + unwind_fee
        wallet[base_asset] += unwind_vol
        return unwind_fee

    @staticmethod
    def compute_valuation_from_snapshot(
        balances_snapshot: PortfolioBalancesSnapshot,
        market_snapshot: MarketSnapshot,
        *,
        max_quote_age_ms: int | None = None,
        now_ms: int,
    ) -> PortfolioValuation:
        """Compute exact Decimal Mark-to-Market equity purely from immutable snapshots."""
        current_totals: dict[str, Decimal] = {}
        for wallet in balances_snapshot.balances.values():
            for asset, amt in wallet.items():
                current_totals[asset] = current_totals.get(asset, ZERO) + amt
        for xfer in balances_snapshot.pending_transfers:
            current_totals[xfer.asset] = current_totals.get(xfer.asset, ZERO) + xfer.receive_amount

        all_assets = sorted(
            set(current_totals.keys()) | set(balances_snapshot.initial_asset_quantities.keys())
        )
        total_equity_usdt = ZERO
        initial_equity_usdt = ZERO
        unpriced_assets: list[str] = []
        asset_values_usdt: dict[str, Decimal] = {}

        for asset in all_assets:
            cur_qty = current_totals.get(asset, ZERO)
            init_qty = balances_snapshot.initial_asset_quantities.get(asset, ZERO)
            if cur_qty == ZERO and init_qty == ZERO:
                continue

            if asset == "USDT":
                mid_price: Decimal | None = ONE
            else:
                pair_quotes = market_snapshot.get_pair_quotes(f"{asset}/USDT")
                mids: list[Decimal] = []
                for q in pair_quotes.values():
                    if q.bid_price <= ZERO or q.ask_price <= ZERO:
                        continue
                    if max_quote_age_ms is not None and not market_snapshot.is_quote_fresh(
                        q, max_quote_age_ms, now_ms=now_ms
                    ):
                        continue
                    mids.append((q.bid_price + q.ask_price) / TWO)
                mid_price = (sum(mids, ZERO) / Decimal(len(mids))) if mids else None

            if mid_price is None:
                unpriced_assets.append(asset)
                continue

            entry_price = balances_snapshot.initial_asset_entry_prices.get(asset, mid_price)
            val_usdt = (cur_qty * mid_price).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
            init_val_usdt = (init_qty * entry_price).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)

            asset_values_usdt[asset] = val_usdt
            total_equity_usdt += val_usdt
            initial_equity_usdt += init_val_usdt

        return PortfolioValuation(
            timestamp_ms=now_ms,
            total_equity_usdt=total_equity_usdt,
            initial_equity_usdt=initial_equity_usdt,
            unpriced_assets=tuple(unpriced_assets),
            asset_values_usdt=MappingProxyType(asset_values_usdt),
        )

    def compute_portfolio_valuation(
        self,
        market_snapshot: MarketSnapshot,
        *,
        max_quote_age_ms: int | None = None,
        now_ms: int,
    ) -> PortfolioValuation:
        """Compute MTM equity using an immutable snapshot of current wallets and market prices."""
        bal_snap = self.snapshot()
        valuation = self.compute_valuation_from_snapshot(
            bal_snap,
            market_snapshot,
            max_quote_age_ms=max_quote_age_ms,
            now_ms=now_ms,
        )
        # Latch first-seen entry prices for assets that were just priced
        for asset in valuation.asset_values_usdt:
            if asset not in self._initial_asset_entry_prices and asset != "USDT":
                pair_quotes = market_snapshot.get_pair_quotes(f"{asset}/USDT")
                mids = [
                    (q.bid_price + q.ask_price) / TWO
                    for q in pair_quotes.values()
                    if q.bid_price > ZERO
                    and q.ask_price > ZERO
                    and (
                        max_quote_age_ms is None
                        or market_snapshot.is_quote_fresh(q, max_quote_age_ms, now_ms=now_ms)
                    )
                ]
                if mids:
                    self._initial_asset_entry_prices.setdefault(
                        asset, sum(mids, ZERO) / Decimal(len(mids))
                    )
        return valuation


VirtualPortfolio = PortfolioLedger
