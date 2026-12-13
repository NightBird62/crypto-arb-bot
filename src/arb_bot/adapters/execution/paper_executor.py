"""Shadow Mode (Paper Trading) execution adapter delegating accounting to PortfolioLedger.

SECURITY INVARIANT (v0.1): Strictly in-memory accounting. Zero network I/O,
zero real REST order endpoints, zero API keys or cryptographic signing.
"""

import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from decimal import ROUND_DOWN, Decimal
from typing import Self

from loguru import logger

from arb_bot.adapters.execution.rest_simulator import (
    SimulatedRestOrderAck,
    SimulatedRestOrderClient,
)
from arb_bot.clock import now_ms as clock_now_ms
from arb_bot.core.config import AppConfig, FeesConfig, PaperConfig, RiskConfig, SimulationConfig
from arb_bot.core.errors import ExecutionErrorCode
from arb_bot.core.exchange_rules import ExchangeRulesRegistry
from arb_bot.core.interfaces import ExecutionEngine, OrderBookFillModel
from arb_bot.core.market_impact import InstantTopOfBookFillModel
from arb_bot.core.market_state import MarketSnapshot, MarketState
from arb_bot.core.models import (
    ExecutionResult,
    FillSimulation,
    OrderBookSnapshot,
    Quote,
    TradeSignal,
)
from arb_bot.core.portfolio import (
    DeferredUnwindContext,
    PortfolioBalancesSnapshot,
    PortfolioLedger,
    PortfolioValuation,
    RebalanceEvent,
    SettledRebalanceFee,
)
from arb_bot.core.types import (
    ONE,
    TEN_THOUSAND,
    TWO,
    VOLUME_QUANTIZE,
    ZERO,
    ExchangeId,
    ExecutionStatus,
    FeeMode,
    OrderType,
    RebalanceEventKind,
    Side,
    parse_taker_fees_map,
    split_pair,
    to_strict_decimal,
)


@dataclass(frozen=True, slots=True)
class _PreparedExecution:
    """Validated sizing, IOC limits, fees, and asset identifiers for primary legs."""

    signal_id: str
    signal: TradeSignal
    ts_ms: int
    base_asset: str
    quote_asset: str
    target_volume: Decimal
    buy_fee_rate: Decimal
    sell_fee_rate: Decimal
    buy_limit_price: Decimal | None
    sell_limit_price: Decimal | None


@dataclass(frozen=True, slots=True)
class _RestDispatchOutcome:
    """Shadow REST dispatch status for both primary arbitrage legs."""

    buy_ok: bool
    sell_ok: bool
    buy_err: str | None
    sell_err: str | None


@dataclass(frozen=True, slots=True)
class _UnwindLegOutcome:
    """Accounting summary returned by executing a single market unwind leg."""

    unwind_vol: Decimal
    unwind_avg_px: Decimal
    unwind_fee: Decimal
    net_pnl_usdt: Decimal
    volume: Decimal
    effective_buy_price: Decimal
    effective_sell_price: Decimal
    failure_reason: str | None


class PaperExecutor(ExecutionEngine):
    """Simulates cross-exchange arbitrage execution against PortfolioLedger."""

    def __init__(
        self,
        trade_size_usdt: Decimal | str | None = None,
        initial_usdt_balance: Decimal | str | None = None,
        initial_crypto_balance: Decimal | str | None = None,
        default_taker_fee: Decimal | str | None = None,
        taker_fees: (
            Mapping[ExchangeId, Decimal | str]
            | Mapping[ExchangeId, Decimal]
            | Mapping[str, Decimal | str]
            | None
        ) = None,
        exchanges: Sequence[ExchangeId | str] = (ExchangeId.BINANCE, ExchangeId.BYBIT),
        pairs: Sequence[str] = ("SOL/USDT", "LINK/USDT", "ARB/USDT"),
        initial_balances: Mapping[ExchangeId | str, Mapping[str, Decimal | str]] | None = None,
        auto_rebalance: bool | None = None,
        fill_model: OrderBookFillModel | None = None,
        rebalance_delay_ms: int | None = None,
        rebalance_fee_pct: Decimal | str | None = None,
        initial_crypto_value_usdt: Decimal | str | None = None,
        unwind_one_leg: bool | None = None,
        rules_registry: ExchangeRulesRegistry | None = None,
        rest_client: SimulatedRestOrderClient | None = None,
        order_type: OrderType | str | None = None,
        ioc_slippage_bps: Decimal | str | None = None,
        fee_currency_mode: FeeMode | str | None = None,
        require_open_transfers: bool = False,
        require_known_wallets: bool = False,
        *,
        risk_config: RiskConfig | None = None,
        paper_config: PaperConfig | None = None,
        simulation_config: SimulationConfig | None = None,
        fees_config: FeesConfig | None = None,
    ) -> None:
        risk_cfg = risk_config or RiskConfig()
        paper_cfg = paper_config or PaperConfig()
        sim_cfg = simulation_config or SimulationConfig()
        fees_cfg = fees_config or FeesConfig()

        eff_trade_size = (
            trade_size_usdt if trade_size_usdt is not None else risk_cfg.default_trade_size_usdt
        )
        self._trade_size_usdt = to_strict_decimal(eff_trade_size, "trade_size_usdt")
        if self._trade_size_usdt <= ZERO:
            raise ValueError("trade_size_usdt must be strictly positive.")

        eff_default_fee = (
            default_taker_fee if default_taker_fee is not None else fees_cfg.default_taker_fee
        )
        self._default_taker_fee = to_strict_decimal(eff_default_fee, "default_taker_fee")
        if self._default_taker_fee < ZERO:
            raise ValueError("default_taker_fee must be non-negative.")

        raw_taker_fees = taker_fees if taker_fees is not None else fees_cfg.exchanges
        self._taker_fees: dict[ExchangeId, Decimal] = parse_taker_fees_map(raw_taker_fees)

        self._unwind_one_leg = bool(
            unwind_one_leg if unwind_one_leg is not None else sim_cfg.unwind_one_leg
        )
        self._fill_model: OrderBookFillModel = fill_model or InstantTopOfBookFillModel()
        self._rules_registry = rules_registry
        self._rest_client = rest_client
        self._order_type = OrderType.parse(
            order_type if order_type is not None else sim_cfg.order_type
        )
        eff_ioc_slippage = (
            ioc_slippage_bps if ioc_slippage_bps is not None else sim_cfg.ioc_slippage_bps
        )
        self._ioc_slippage_bps = to_strict_decimal(eff_ioc_slippage, "ioc_slippage_bps")
        if self._ioc_slippage_bps < ZERO:
            raise ValueError("ioc_slippage_bps must be non-negative.")
        self._fee_currency_mode = FeeMode.parse(
            fee_currency_mode if fee_currency_mode is not None else sim_cfg.fee_currency_mode
        )
        self._require_open_transfers = bool(require_open_transfers)
        self._require_known_wallets = bool(require_known_wallets)

        raw_init_crypto_val = (
            initial_crypto_value_usdt
            if initial_crypto_value_usdt is not None
            else paper_cfg.initial_crypto_value_usdt
        )
        eff_init_crypto_val: Decimal | None = None
        if raw_init_crypto_val is not None:
            total_crypto_budget = to_strict_decimal(
                raw_init_crypto_val, "initial_crypto_value_usdt"
            )
            if total_crypto_budget < ZERO:
                raise ValueError("initial_crypto_value_usdt must be non-negative.")
            unique_pairs = tuple(dict.fromkeys(p.strip().upper() for p in pairs if p.strip()))
            unique_exchanges = tuple(dict.fromkeys(ExchangeId.parse(ex) for ex in exchanges))
            slots = max(1, len(unique_pairs) * len(unique_exchanges))
            eff_init_crypto_val = total_crypto_budget / Decimal(slots)
        self._ledger = PortfolioLedger(
            initial_usdt_balance=(
                initial_usdt_balance
                if initial_usdt_balance is not None
                else paper_cfg.initial_usdt_balance
            ),
            initial_crypto_balance=(
                initial_crypto_balance
                if initial_crypto_balance is not None
                else paper_cfg.initial_crypto_balance
            ),
            exchanges=exchanges,
            pairs=pairs,
            initial_balances=initial_balances,
            auto_rebalance=(
                auto_rebalance if auto_rebalance is not None else paper_cfg.auto_rebalance
            ),
            rebalance_delay_ms=(
                rebalance_delay_ms
                if rebalance_delay_ms is not None
                else paper_cfg.rebalance_delay_ms
            ),
            rebalance_fee_pct=(
                rebalance_fee_pct
                if rebalance_fee_pct is not None
                else paper_cfg.rebalance_fee_pct
            ),
            initial_crypto_value_usdt=eff_init_crypto_val,
            rules_registry=rules_registry,
            require_known_wallets=require_known_wallets,
        )

    @classmethod
    def from_config(
        cls,
        config: AppConfig,
        *,
        fill_model: OrderBookFillModel | None = None,
        rules_registry: ExchangeRulesRegistry | None = None,
        rest_client: SimulatedRestOrderClient | None = None,
        require_open_transfers: bool = False,
        require_known_wallets: bool = False,
    ) -> Self:
        """Construct a PaperExecutor directly from structured AppConfig sub-configs."""
        return cls(
            exchanges=config.exchanges,
            pairs=config.pairs,
            fill_model=fill_model,
            rules_registry=rules_registry,
            rest_client=rest_client,
            require_open_transfers=require_open_transfers,
            require_known_wallets=require_known_wallets,
            risk_config=config.risk,
            paper_config=config.paper,
            simulation_config=config.simulation,
            fees_config=config.fees,
        )

    @property
    def supports_deferred_unwind(self) -> bool:
        return True

    @property
    def pending_transfers_count(self) -> int:
        """Number of simulated inter-exchange transfers currently in transit."""
        return self._ledger.pending_transfers_count

    def get_taker_fee(self, exchange: ExchangeId | str) -> Decimal:
        """Return configured taker fee fraction for `exchange`."""
        return self._taker_fees.get(ExchangeId.parse(exchange), self._default_taker_fee)

    def get_balance(self, exchange: ExchangeId | str, asset: str) -> Decimal:
        """Return current virtual balance for `(exchange, asset)`."""
        return self._ledger.get_balance(exchange, asset)

    def get_balances(self) -> dict[ExchangeId, dict[str, Decimal]]:
        """Return a deep copy of all virtual exchange wallets."""
        return self._ledger.get_balances()

    def get_balances_snapshot(self) -> PortfolioBalancesSnapshot:
        """Return an immutable snapshot of per-exchange wallet balances."""
        return self._ledger.snapshot()

    def seed_pair_from_quote(self, quote: Quote) -> bool:
        """Lazily seed initial base-asset inventory for `quote.symbol` when `initial_crypto_value_usdt > 0`."""
        target_val = self._ledger.initial_crypto_value_usdt
        if target_val is None or target_val <= ZERO or "/" not in quote.symbol:
            return False
        if quote.bid_price <= ZERO or quote.ask_price <= ZERO:
            return False
        base_asset, quote_asset = split_pair(quote.symbol)
        if self._ledger.has_asset(quote.exchange, base_asset):
            return False
        mid_price = (quote.bid_price + quote.ask_price) / TWO
        self._ledger.ensure_wallet_assets(
            quote.exchange,
            base_asset,
            quote_asset,
            reference_price=mid_price,
        )
        logger.info(
            "Seeded initial paper crypto inventory | pair={} | exchange={} | ref_price={} | target_usdt={}",
            quote.symbol,
            quote.exchange,
            mid_price,
            target_val,
        )
        return True

    def reset_balances(self) -> None:
        """Restore virtual exchange wallets to their initial configured balances."""
        self._ledger.reset()

    def pop_settled_rebalance_fees(self) -> list[SettledRebalanceFee]:
        """Drain and return newly settled rebalance fees in USDT for accounting."""
        return self._ledger.pop_settled_rebalance_fees()

    def process_pending_transfers(self, now_ms: int | None = None) -> int:
        """Credit any simulated inter-exchange transfers whose arrival time has elapsed."""
        ts_ms = now_ms if now_ms is not None else clock_now_ms()
        settled = self._ledger.process_pending_transfers(ts_ms)
        for xfer in settled:
            logger.info(
                "Paper transfer settled | asset={} | from={} | to={} | received={} | fee={}",
                xfer.asset,
                xfer.from_exchange,
                xfer.to_exchange,
                xfer.receive_amount,
                xfer.fee_amount,
            )
        return len(settled)

    def compute_portfolio_valuation(
        self,
        market_snapshot: MarketSnapshot | MarketState,
        *,
        max_quote_age_ms: int | None = None,
        now_ms: int | None = None,
    ) -> PortfolioValuation:
        """Compute exact Decimal Mark-to-Market equity across all exchanges."""
        ts_ms = now_ms if now_ms is not None else clock_now_ms()
        snap = (
            market_snapshot.snapshot()
            if isinstance(market_snapshot, MarketState)
            else market_snapshot
        )
        target_val = self._ledger.initial_crypto_value_usdt
        if target_val is not None and target_val > ZERO:
            for pair, ex_quotes in snap.quotes.items():
                if "/" not in pair:
                    continue
                for q in ex_quotes.values():
                    if q.bid_price > ZERO and q.ask_price > ZERO:
                        self.seed_pair_from_quote(q)
                        break
        return self._ledger.compute_portfolio_valuation(
            snap,
            max_quote_age_ms=max_quote_age_ms,
            now_ms=ts_ms,
        )

    def update_parameters(
        self,
        *,
        trade_size_usdt: Decimal | str | None = None,
        default_taker_fee: Decimal | str | None = None,
        taker_fees: (
            Mapping[ExchangeId, Decimal | str]
            | Mapping[ExchangeId, Decimal]
            | Mapping[str, Decimal | str]
            | None
        ) = None,
        auto_rebalance: bool | None = None,
        rebalance_delay_ms: int | None = None,
        rebalance_fee_pct: Decimal | str | None = None,
        unwind_one_leg: bool | None = None,
        order_type: OrderType | str | None = None,
        ioc_slippage_bps: Decimal | str | None = None,
        fee_currency_mode: FeeMode | str | None = None,
        require_open_transfers: bool | None = None,
        require_known_wallets: bool | None = None,
    ) -> None:
        """Dynamically update execution parameters during live configuration reload."""
        if trade_size_usdt is not None:
            parsed_size = to_strict_decimal(trade_size_usdt, "trade_size_usdt")
            if parsed_size <= ZERO:
                raise ValueError("trade_size_usdt must be strictly positive.")
            self._trade_size_usdt = parsed_size
        if default_taker_fee is not None:
            parsed_default = to_strict_decimal(default_taker_fee, "default_taker_fee")
            if parsed_default < ZERO:
                raise ValueError("default_taker_fee must be non-negative.")
            self._default_taker_fee = parsed_default
        if taker_fees is not None:
            self._taker_fees = parse_taker_fees_map(taker_fees)
        if unwind_one_leg is not None:
            self._unwind_one_leg = bool(unwind_one_leg)
        if order_type is not None:
            self._order_type = OrderType.parse(order_type)
        if ioc_slippage_bps is not None:
            parsed_slip = to_strict_decimal(ioc_slippage_bps, "ioc_slippage_bps")
            if parsed_slip < ZERO:
                raise ValueError("ioc_slippage_bps must be non-negative.")
            self._ioc_slippage_bps = parsed_slip
        if fee_currency_mode is not None:
            self._fee_currency_mode = FeeMode.parse(fee_currency_mode)
        if require_open_transfers is not None:
            self._require_open_transfers = bool(require_open_transfers)
        if require_known_wallets is not None:
            self._require_known_wallets = bool(require_known_wallets)

        self._ledger.update_parameters(
            auto_rebalance=auto_rebalance,
            rebalance_delay_ms=rebalance_delay_ms,
            rebalance_fee_pct=rebalance_fee_pct,
            require_known_wallets=require_known_wallets,
        )

    def apply_config(
        self,
        config: AppConfig,
        *,
        require_open_transfers: bool,
        require_known_wallets: bool,
    ) -> None:
        """Apply validated AppConfig updates during hot reload."""
        self.update_parameters(
            trade_size_usdt=config.risk.default_trade_size_usdt,
            default_taker_fee=config.fees.default_taker_fee,
            taker_fees=config.fees.exchanges,
            auto_rebalance=config.paper.auto_rebalance,
            rebalance_delay_ms=config.paper.rebalance_delay_ms,
            rebalance_fee_pct=config.paper.rebalance_fee_pct,
            unwind_one_leg=config.simulation.unwind_one_leg,
            order_type=config.simulation.order_type,
            ioc_slippage_bps=config.simulation.ioc_slippage_bps,
            fee_currency_mode=config.simulation.fee_currency_mode,
            require_open_transfers=require_open_transfers,
            require_known_wallets=require_known_wallets,
        )

    @staticmethod
    def _log_rebalance_events(events: Sequence[RebalanceEvent]) -> None:
        for ev in events:
            match ev.kind:
                case RebalanceEventKind.REBALANCED:
                    logger.info(
                        "Paper wallet rebalanced | asset={} | from={} | to={} | "
                        "network={} | received={} | fee={}",
                        ev.asset,
                        ev.from_exchange,
                        ev.to_exchange,
                        ev.network or "default",
                        ev.receive_amount,
                        ev.fee_amount,
                    )
                case RebalanceEventKind.TRANSFER_INITIATED:
                    logger.info(
                        "Paper transfer initiated | asset={} | from={} | to={} | "
                        "network={} | send={} | receive={} | delay_ms={}",
                        ev.asset,
                        ev.from_exchange,
                        ev.to_exchange,
                        ev.network or "default",
                        ev.send_amount,
                        ev.receive_amount,
                        ev.delay_ms,
                    )
                case RebalanceEventKind.TRANSFER_SETTLED:
                    logger.debug(
                        "Paper transfer settled | asset={} | from={} | to={} | received={}",
                        ev.asset,
                        ev.from_exchange,
                        ev.to_exchange,
                        ev.receive_amount,
                    )

    def _simulate_leg(
        self,
        side: Side,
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
            return self._fill_model.simulate_fill_from_book(
                side,
                book,
                target_volume,
                limit_price=limit_price,
                update_rate=update_rate,
            )
        if quote is not None:
            return self._fill_model.simulate_fill(
                side,
                quote,
                target_volume,
                limit_price=limit_price,
                update_rate=update_rate,
            )
        return FillSimulation(
            filled_volume=target_volume,
            avg_price=fallback_price,
            top_of_book_ratio=ONE,
            slippage_bps=ZERO,
            fully_filled=True,
        )

    def _round_exchange_qty(self, exchange: ExchangeId, pair: str, qty: Decimal) -> Decimal:
        """Floor `qty` to the exchange's configured lot `step_size`, or VOLUME_QUANTIZE."""
        if self._rules_registry is not None:
            rules = self._rules_registry.get_symbol_rules(exchange, pair)
            if rules is not None:
                return rules.round_qty(qty)
        return qty.quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)

    def _round_exchange_price(
        self,
        exchange: ExchangeId,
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
        error_code: ExecutionErrorCode,
        error_message: str,
        now_ms: int,
    ) -> ExecutionResult:
        return ExecutionResult(
            signal_id=signal_id,
            pair=signal.pair,
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            executed_buy_price=buy_price,
            executed_sell_price=sell_price,
            volume=ZERO,
            net_pnl_usdt=ZERO,
            fees_total_usdt=ZERO,
            status=ExecutionStatus.REJECTED_PRE_TRADE,
            error_code=error_code,
            error_message=error_message,
            timestamp_ms=now_ms,
        )

    def _reconcile_rest_ack(
        self,
        *,
        side: Side,
        exchange: ExchangeId,
        ack: SimulatedRestOrderAck,
    ) -> bool:
        """Resolve an ambiguous REST timeout ack via simulated order lookup."""
        if not ack.ambiguous_fill or self._rest_client is None:
            return ack.accepted
        confirmed = self._rest_client.reconcile_ambiguous_order(ack)
        logger.warning(
            "Reconciled ambiguous {} REST timeout | exchange={} | cid={} | confirmed_filled={}",
            side.value,
            exchange,
            ack.client_order_id,
            confirmed,
        )
        return confirmed

    def _dispatch_unwind_rest(
        self,
        *,
        exchange: ExchangeId,
        pair: str,
        side: Side,
        qty: Decimal,
        ref_price: Decimal,
        now_ms: int,
    ) -> tuple[bool, str | None]:
        """Dispatch emergency market unwind REST order if SimulatedRestOrderClient is enabled."""
        if self._rest_client is None:
            return True, None
        ack = self._rest_client.dispatch_shadow_order(
            exchange=exchange,
            pair=pair,
            side=side,
            qty=qty,
            price=ref_price,
            now_ms=now_ms,
            order_type=OrderType.MARKET,
        )
        rest_ok = self._reconcile_rest_ack(side=side, exchange=exchange, ack=ack)
        if not rest_ok:
            return False, ack.error_message or "Unwind REST order rejected."
        return True, None

    @staticmethod
    def _resolve_unwind_ref_price(
        side: Side,
        book: OrderBookSnapshot | None,
        quote: Quote | None,
        fallback_price: Decimal,
    ) -> Decimal:
        if side is Side.SELL:
            if book is not None and book.bids:
                return book.bids[0][0]
            if quote is not None and quote.bid_price > ZERO:
                return quote.bid_price
            return fallback_price
        if book is not None and book.asks:
            return book.asks[0][0]
        if quote is not None and quote.ask_price > ZERO:
            return quote.ask_price
        return fallback_price

    def _simulate_and_cap_unwind_fill(
        self,
        side: Side,
        ctx: DeferredUnwindContext,
        *,
        exchange: ExchangeId,
        wallet: Mapping[str, Decimal],
        fee_rate: Decimal,
        fallback_px: Decimal,
        unwind_target: Decimal,
        unwind_quote: Quote | None,
        unwind_book: OrderBookSnapshot | None,
        ts_ms: int,
        update_rate: Decimal | None,
    ) -> tuple[Decimal, Decimal, str | None]:
        """Dispatch unwind REST, simulate fill, and cap by available wallet funds."""
        is_sell_unwind = side is Side.SELL
        available_base = wallet.get(ctx.base_asset, ZERO)
        if unwind_target <= ZERO:
            msg = (
                f"Insufficient {ctx.base_asset} balance on {exchange} for unwind "
                f"(available={available_base}, target={ctx.unwind_target_vol})."
                if is_sell_unwind
                else f"Unwind target volume is zero on {exchange} (target={ctx.unwind_target_vol})."
            )
            return ZERO, ZERO, msg

        ref_px = self._resolve_unwind_ref_price(side, unwind_book, unwind_quote, fallback_px)
        rest_ok, rest_err = self._dispatch_unwind_rest(
            exchange=exchange,
            pair=ctx.signal.pair,
            side=side,
            qty=unwind_target,
            ref_price=ref_px,
            now_ms=ts_ms,
        )
        if not rest_ok:
            return ZERO, ZERO, rest_err

        sim = self._simulate_leg(
            side,
            unwind_quote,
            unwind_book,
            unwind_target,
            fallback_px,
            update_rate=update_rate,
        )
        unwind_vol = min(unwind_target, sim.filled_volume)
        cap_reason: str | None = None

        if is_sell_unwind:
            unwind_vol = min(unwind_vol, available_base)
            if available_base < ctx.unwind_target_vol:
                cap_reason = (
                    f"Insufficient {ctx.base_asset} balance for full unwind "
                    f"({available_base} < {ctx.unwind_target_vol})."
                )
        elif unwind_vol > ZERO and sim.avg_price > ZERO:
            unit_quote_cost = (
                sim.avg_price
                if self._fee_currency_mode is FeeMode.BASE_ON_BUY
                else sim.avg_price * (ONE + fee_rate)
            )
            max_affordable = (
                wallet.get(ctx.quote_asset, ZERO) / unit_quote_cost
            ).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
            if max_affordable < unwind_vol:
                unwind_vol = max_affordable
                cap_reason = (
                    f"Insufficient {ctx.quote_asset} balance on {exchange} "
                    f"for full unwind ({unwind_vol}/{ctx.unwind_target_vol})."
                )

        if self._rules_registry is not None:
            unwind_vol = self._round_exchange_qty(exchange, ctx.signal.pair, unwind_vol)
        unwind_avg_px = sim.avg_price if unwind_vol > ZERO else ZERO
        failure_reason: str | None = None
        if unwind_vol <= ZERO or unwind_vol < ctx.unwind_target_vol:
            failure_reason = (
                cap_reason
                or sim.reason
                or f"Insufficient unwind book liquidity ({unwind_vol}/{ctx.unwind_target_vol})."
            )
        return unwind_vol, unwind_avg_px, failure_reason

    def _execute_unwind_leg(
        self,
        side: Side,
        ctx: DeferredUnwindContext,
        *,
        unwind_quote: Quote | None,
        unwind_book: OrderBookSnapshot | None,
        ts_ms: int,
        update_rate: Decimal | None,
    ) -> _UnwindLegOutcome:
        """Execute a market unwind on `side` (`SELL` excess base or `BUY` back short base)."""
        signal = ctx.signal
        is_sell_unwind = side is Side.SELL
        exchange = signal.buy_exchange if is_sell_unwind else signal.sell_exchange
        fallback_px = ctx.executed_buy_price if is_sell_unwind else ctx.executed_sell_price
        wallet = self._ledger.ensure_wallet_assets(
            exchange,
            ctx.base_asset,
            ctx.quote_asset,
            reference_price=fallback_px,
        )
        fee_rate = self.get_taker_fee(exchange)
        available_base = wallet.get(ctx.base_asset, ZERO)
        raw_target = (
            min(ctx.unwind_target_vol, available_base) if is_sell_unwind else ctx.unwind_target_vol
        )
        unwind_target = (
            self._round_exchange_qty(exchange, signal.pair, raw_target)
            if self._rules_registry is not None
            else raw_target
        )

        unwind_vol, unwind_avg_px, failure_reason = self._simulate_and_cap_unwind_fill(
            side,
            ctx,
            exchange=exchange,
            wallet=wallet,
            fee_rate=fee_rate,
            fallback_px=fallback_px,
            unwind_target=unwind_target,
            unwind_quote=unwind_quote,
            unwind_book=unwind_book,
            ts_ms=ts_ms,
            update_rate=update_rate,
        )

        unwind_notional = unwind_vol * unwind_avg_px
        if is_sell_unwind:
            unwind_fee = unwind_notional * fee_rate
            self._ledger.apply_unwind_sell(
                exchange=exchange,
                base_asset=ctx.base_asset,
                quote_asset=ctx.quote_asset,
                unwind_vol=unwind_vol,
                unwind_notional=unwind_notional,
                unwind_fee=unwind_fee,
            )
            closed_vol = ctx.sell_vol + unwind_vol
            total_fees = ctx.primary_fees_usdt + unwind_fee
            net_pnl_usdt = (
                ctx.sell_notional + unwind_notional - (closed_vol * ctx.executed_buy_price)
            ) - total_fees
            volume = closed_vol if closed_vol > ZERO else ctx.buy_vol
            eff_buy_px = ctx.executed_buy_price
            if closed_vol <= ZERO:
                eff_sell_px = ZERO
            elif ctx.sell_vol == ZERO:
                eff_sell_px = unwind_avg_px
            else:
                eff_sell_px = (ctx.sell_notional + unwind_notional) / closed_vol
        else:
            unwind_fee = self._ledger.apply_unwind_buy(
                exchange=exchange,
                base_asset=ctx.base_asset,
                quote_asset=ctx.quote_asset,
                unwind_vol=unwind_vol,
                unwind_notional=unwind_notional,
                unwind_fee_rate=fee_rate,
                fee_mode=self._fee_currency_mode,
            )
            closed_vol = ctx.buy_vol + unwind_vol
            total_fees = ctx.primary_fees_usdt + unwind_fee
            net_pnl_usdt = (
                (closed_vol * ctx.executed_sell_price) - ctx.buy_notional - unwind_notional
            ) - total_fees
            volume = closed_vol if closed_vol > ZERO else ctx.sell_vol
            eff_sell_px = ctx.executed_sell_price
            if closed_vol <= ZERO:
                eff_buy_px = ZERO
            elif ctx.buy_vol == ZERO:
                eff_buy_px = unwind_avg_px
            else:
                eff_buy_px = (ctx.buy_notional + unwind_notional) / closed_vol

        return _UnwindLegOutcome(
            unwind_vol=unwind_vol,
            unwind_avg_px=unwind_avg_px,
            unwind_fee=unwind_fee,
            net_pnl_usdt=net_pnl_usdt,
            volume=volume,
            effective_buy_price=eff_buy_px,
            effective_sell_price=eff_sell_px,
            failure_reason=failure_reason,
        )

    @staticmethod
    def _finalize_zero_unwind_target(
        ctx: DeferredUnwindContext,
        *,
        ts_ms: int,
    ) -> tuple[ExecutionResult, Decimal]:
        """Classify asymmetric fill when post-fee/step residual requires zero unwind volume."""
        signal = ctx.signal
        if ctx.buy_vol > ctx.sell_vol:
            closed_vol = ctx.sell_vol
            net_pnl_usdt = (
                ctx.sell_notional - (closed_vol * ctx.executed_buy_price)
            ) - ctx.primary_fees_usdt
        else:
            closed_vol = ctx.buy_vol
            net_pnl_usdt = (
                (closed_vol * ctx.executed_sell_price) - ctx.buy_notional
            ) - ctx.primary_fees_usdt

        if ctx.buy_vol > ZERO and ctx.sell_vol > ZERO:
            return (
                ExecutionResult(
                    signal_id=ctx.signal_id,
                    pair=signal.pair,
                    buy_exchange=signal.buy_exchange,
                    sell_exchange=signal.sell_exchange,
                    executed_buy_price=ctx.executed_buy_price,
                    executed_sell_price=ctx.executed_sell_price,
                    volume=closed_vol,
                    net_pnl_usdt=net_pnl_usdt,
                    fees_total_usdt=ctx.primary_fees_usdt,
                    status=ExecutionStatus.FULL_ARBITRAGE,
                    error_code=None,
                    error_message=None,
                    timestamp_ms=ts_ms,
                ),
                ZERO,
            )

        return (
            ExecutionResult(
                signal_id=ctx.signal_id,
                pair=signal.pair,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=ctx.executed_buy_price if ctx.buy_vol > ZERO else ZERO,
                executed_sell_price=ctx.executed_sell_price if ctx.sell_vol > ZERO else ZERO,
                volume=max(ctx.buy_vol, ctx.sell_vol),
                net_pnl_usdt=net_pnl_usdt,
                fees_total_usdt=ctx.primary_fees_usdt,
                status=ExecutionStatus.ONE_LEG_UNWOUND,
                error_code=ExecutionErrorCode.ONE_LEG_MARKET_UNWIND,
                error_message="One-leg residual rounded to zero (below exchange lot step; no unwind required)",
                timestamp_ms=ts_ms,
            ),
            ZERO,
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
        ts_ms = now_ms if now_ms is not None else clock_now_ms()
        if ctx.unwind_target_vol <= ZERO:
            return self._finalize_zero_unwind_target(ctx, ts_ms=ts_ms)
        signal = ctx.signal
        outcome = self._execute_unwind_leg(
            ctx.unwind_side,
            ctx,
            unwind_quote=unwind_quote,
            unwind_book=unwind_book,
            ts_ms=ts_ms,
            update_rate=update_rate,
        )
        fees_total_usdt = ctx.primary_fees_usdt + outcome.unwind_fee
        side_label = ctx.unwind_side.value
        unclosed_exposure = max(ZERO, ctx.unwind_target_vol - outcome.unwind_vol)

        if (
            ctx.unwind_target_vol > ZERO
            and outcome.unwind_vol >= ctx.unwind_target_vol
            and outcome.failure_reason is None
        ):
            status = ExecutionStatus.ONE_LEG_UNWOUND
            error_code = ExecutionErrorCode.ONE_LEG_MARKET_UNWIND
            unwind_note = (
                f"One-leg market unwind ({side_label} {outcome.unwind_vol} @ {outcome.unwind_avg_px})"
            )
            logger.warning(
                "One-leg fill market-unwound | pair={} | bought={} | sold={} | unwound_{}={}@{} | net_pnl_usdt={}",
                signal.pair,
                ctx.buy_vol,
                ctx.sell_vol,
                side_label,
                outcome.unwind_vol,
                outcome.unwind_avg_px,
                outcome.net_pnl_usdt,
            )
        else:
            status = ExecutionStatus.ONE_LEG_FAILED
            error_code = ExecutionErrorCode.ONE_LEG_UNWIND_FAILED
            reason_text = (
                outcome.failure_reason
                or f"partial unwind {outcome.unwind_vol}/{ctx.unwind_target_vol}"
            )
            unwind_note = (
                f"One-leg unwind FAILED ({side_label} {outcome.unwind_vol}/{ctx.unwind_target_vol}, "
                f"open_exposure={unclosed_exposure} {ctx.base_asset}: {reason_text})"
            )
            logger.error(
                "One-leg unwind FAILED (OPEN EXPOSURE) | pair={} | exchange={} | side={} | "
                "bought={} | sold={} | unwound={} | open_exposure={} {} | fees_usdt={} | reason={}",
                signal.pair,
                ctx.unwind_exchange,
                side_label,
                ctx.buy_vol,
                ctx.sell_vol,
                outcome.unwind_vol,
                unclosed_exposure,
                ctx.base_asset,
                fees_total_usdt,
                reason_text,
            )

        return (
            ExecutionResult(
                signal_id=ctx.signal_id,
                pair=signal.pair,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=outcome.effective_buy_price,
                executed_sell_price=outcome.effective_sell_price,
                volume=outcome.volume,
                net_pnl_usdt=outcome.net_pnl_usdt,
                fees_total_usdt=fees_total_usdt,
                status=status,
                error_code=error_code,
                error_message=unwind_note,
                timestamp_ms=ts_ms,
            ),
            outcome.unwind_vol,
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
        """Simulate buy on `buy_exchange` and sell on `sell_exchange`."""
        outcome = await self.execute_primary_legs(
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
        match outcome:
            case ExecutionResult() as result:
                return result
            case DeferredUnwindContext():
                raise RuntimeError("execute_primary_legs returned deferred unwind unexpectedly.")

    def _compute_ioc_limits(
        self,
        signal: TradeSignal,
        *,
        ref_buy_px: Decimal,
        ref_sell_px: Decimal,
        buy_fee_rate: Decimal,
        sell_fee_rate: Decimal,
    ) -> tuple[Decimal | None, Decimal | None]:
        """Compute rounded LIMIT_IOC protective price bounds with spread-inversion guard."""
        if self._order_type is not OrderType.LIMIT_IOC:
            return None, None
        slip_frac = self._ioc_slippage_bps / TEN_THOUSAND
        buy_limit = self._round_exchange_price(
            signal.buy_exchange,
            signal.pair,
            ref_buy_px * (ONE + slip_frac),
            round_down=False,
        )
        sell_limit = self._round_exchange_price(
            signal.sell_exchange,
            signal.pair,
            ref_sell_px * (ONE - slip_frac),
            round_down=True,
        )
        worst_case_net = (sell_limit - buy_limit) - (
            (buy_limit * buy_fee_rate) + (sell_limit * sell_fee_rate)
        )
        if buy_limit > ZERO and sell_limit > buy_limit and worst_case_net > ZERO:
            return buy_limit, sell_limit

        clamped_buy = self._round_exchange_price(
            signal.buy_exchange, signal.pair, ref_buy_px, round_down=True
        )
        clamped_sell = self._round_exchange_price(
            signal.sell_exchange, signal.pair, ref_sell_px, round_down=False
        )
        buy_limit = clamped_buy if clamped_buy > ZERO else ref_buy_px
        sell_limit = clamped_sell if clamped_sell > ZERO else ref_sell_px
        if sell_limit <= buy_limit:
            return ref_buy_px, ref_sell_px
        return buy_limit, sell_limit

    def _prepare_and_clamp_sizing(
        self,
        signal: TradeSignal,
        *,
        signal_id: str,
        ts_ms: int,
        submitted_buy_price: Decimal | None,
        submitted_sell_price: Decimal | None,
    ) -> _PreparedExecution | ExecutionResult:
        """Validate pair/spread, clamp LIMIT_IOC bounds, apply exchange sizing, and pre-check balances."""
        try:
            base_asset, quote_asset = split_pair(signal.pair)
        except ValueError as exc:
            return self._failed_result(
                signal_id=signal_id,
                signal=signal,
                buy_price=signal.buy_price,
                sell_price=signal.sell_price,
                error_code=ExecutionErrorCode.INVALID_PAIR,
                error_message=str(exc),
                now_ms=ts_ms,
            )

        if signal.buy_price <= ZERO or signal.sell_price <= ZERO:
            return self._failed_result(
                signal_id=signal_id,
                signal=signal,
                buy_price=signal.buy_price,
                sell_price=signal.sell_price,
                error_code=ExecutionErrorCode.INVALID_PRICE,
                error_message="Buy and sell prices must be strictly positive.",
                now_ms=ts_ms,
            )

        ref_buy_px = (
            submitted_buy_price
            if submitted_buy_price is not None and submitted_buy_price > ZERO
            else signal.buy_price
        )
        ref_sell_px = (
            submitted_sell_price
            if submitted_sell_price is not None and submitted_sell_price > ZERO
            else signal.sell_price
        )
        if ref_sell_px <= ref_buy_px:
            return self._failed_result(
                signal_id=signal_id,
                signal=signal,
                buy_price=ref_buy_px,
                sell_price=ref_sell_px,
                error_code=ExecutionErrorCode.ZERO_OR_NEGATIVE_SPREAD,
                error_message="Zero or negative spread: sell_price <= buy_price.",
                now_ms=ts_ms,
            )

        buy_fee_rate = self.get_taker_fee(signal.buy_exchange)
        sell_fee_rate = self.get_taker_fee(signal.sell_exchange)
        self._ledger.set_reference_price(base_asset, signal.buy_price)

        buy_limit_price, sell_limit_price = self._compute_ioc_limits(
            signal,
            ref_buy_px=ref_buy_px,
            ref_sell_px=ref_sell_px,
            buy_fee_rate=buy_fee_rate,
            sell_fee_rate=sell_fee_rate,
        )

        raw_target_volume = self._trade_size_usdt / signal.buy_price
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
                return self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_code=ExecutionErrorCode.EXCHANGE_RULE_VIOLATION,
                    error_message=sizing.error,
                    now_ms=ts_ms,
                )
            target_volume = sizing.buy_qty
        else:
            target_volume = raw_target_volume.quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)

        if target_volume <= ZERO:
            return self._failed_result(
                signal_id=signal_id,
                signal=signal,
                buy_price=signal.buy_price,
                sell_price=signal.sell_price,
                error_code=ExecutionErrorCode.ZERO_VOLUME,
                error_message="Calculated trade volume rounded down to zero.",
                now_ms=ts_ms,
            )

        if self._require_open_transfers and self._rules_registry is not None:
            xfer_check = self._rules_registry.is_pair_transferable(
                pair=signal.pair,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                sample_base_amount=target_volume,
                sample_quote_amount=self._trade_size_usdt,
                require_known_wallets=self._require_known_wallets,
            )
            if not xfer_check.allowed:
                return self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_code=ExecutionErrorCode.TRANSFERS_SUSPENDED,
                    error_message=xfer_check.reason or "Transfers suspended for pair.",
                    now_ms=ts_ms,
                )

        self._ledger.ensure_wallet_assets(
            signal.buy_exchange, base_asset, quote_asset, reference_price=signal.buy_price
        )
        self._ledger.ensure_wallet_assets(
            signal.sell_exchange, base_asset, quote_asset, reference_price=signal.buy_price
        )

        est_buy_notional = target_volume * (buy_limit_price or signal.buy_price)
        est_buy_debit = (
            est_buy_notional
            if self._fee_currency_mode is FeeMode.BASE_ON_BUY
            else est_buy_notional * (ONE + buy_fee_rate)
        )
        pre_check = self._ledger.ensure_funds_or_rebalance(
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            base_asset=base_asset,
            quote_asset=quote_asset,
            required_quote_on_buy=est_buy_debit,
            required_base_on_sell=target_volume,
            now_ms=ts_ms,
        )
        self._log_rebalance_events(pre_check.events)
        if not pre_check.ok:
            if pre_check.error_code is ExecutionErrorCode.REBALANCE_IN_TRANSIT:
                logger.info("Paper execution deferred by rebalance transit | {}", pre_check.reason)
            else:
                logger.warning("Paper execution failed | {}", pre_check.reason)
            return self._failed_result(
                signal_id=signal_id,
                signal=signal,
                buy_price=signal.buy_price,
                sell_price=signal.sell_price,
                error_code=pre_check.error_code or ExecutionErrorCode.INSUFFICIENT_BALANCE,
                error_message=pre_check.reason or "Insufficient balance.",
                now_ms=ts_ms,
            )

        return _PreparedExecution(
            signal_id=signal_id,
            signal=signal,
            ts_ms=ts_ms,
            base_asset=base_asset,
            quote_asset=quote_asset,
            target_volume=target_volume,
            buy_fee_rate=buy_fee_rate,
            sell_fee_rate=sell_fee_rate,
            buy_limit_price=buy_limit_price,
            sell_limit_price=sell_limit_price,
        )

    def _dispatch_rest_simulation(
        self,
        prep: _PreparedExecution,
    ) -> _RestDispatchOutcome | ExecutionResult:
        """Simulate Shadow Mode REST order submission and timeout reconciliation."""
        if self._rest_client is None:
            return _RestDispatchOutcome(buy_ok=True, sell_ok=True, buy_err=None, sell_err=None)

        signal = prep.signal
        buy_ack = self._rest_client.dispatch_shadow_order(
            exchange=signal.buy_exchange,
            pair=signal.pair,
            side=Side.BUY,
            qty=prep.target_volume,
            price=prep.buy_limit_price or signal.buy_price,
            now_ms=prep.ts_ms,
            order_type=self._order_type,
        )
        sell_ack = self._rest_client.dispatch_shadow_order(
            exchange=signal.sell_exchange,
            pair=signal.pair,
            side=Side.SELL,
            qty=prep.target_volume,
            price=prep.sell_limit_price or signal.sell_price,
            now_ms=prep.ts_ms,
            order_type=self._order_type,
        )
        buy_ok = self._reconcile_rest_ack(
            side=Side.BUY, exchange=signal.buy_exchange, ack=buy_ack
        )
        sell_ok = self._reconcile_rest_ack(
            side=Side.SELL, exchange=signal.sell_exchange, ack=sell_ack
        )
        if not buy_ok and not sell_ok:
            err_msg = (
                "; ".join(e for e in (buy_ack.error_message, sell_ack.error_message) if e)
                or "REST orders rejected."
            )
            return self._failed_result(
                signal_id=prep.signal_id,
                signal=signal,
                buy_price=signal.buy_price,
                sell_price=signal.sell_price,
                error_code=ExecutionErrorCode.REST_ORDER_REJECTED,
                error_message=err_msg,
                now_ms=prep.ts_ms,
            )
        return _RestDispatchOutcome(
            buy_ok=buy_ok,
            sell_ok=sell_ok,
            buy_err=buy_ack.error_message,
            sell_err=sell_ack.error_message,
        )

    def _round_sim_to_lot_step(
        self,
        exchange: ExchangeId,
        pair: str,
        sim: FillSimulation,
        target_volume: Decimal,
    ) -> FillSimulation:
        if self._rules_registry is None:
            return sim
        rounded = self._round_exchange_qty(exchange, pair, sim.filled_volume)
        if rounded == sim.filled_volume:
            return sim
        return replace(sim, filled_volume=rounded, fully_filled=rounded >= target_volume)

    def _simulate_and_match_book_fills(
        self,
        prep: _PreparedExecution,
        rest: _RestDispatchOutcome,
        *,
        buy_quote: Quote | None,
        sell_quote: Quote | None,
        buy_book: OrderBookSnapshot | None,
        sell_book: OrderBookSnapshot | None,
        update_rate: Decimal | None,
    ) -> tuple[FillSimulation, FillSimulation] | ExecutionResult:
        """Simulate L2/BBO fills for both legs and align matched volume when unwind is off."""
        signal = prep.signal
        buy_sim = (
            self._simulate_leg(
                Side.BUY,
                buy_quote,
                buy_book,
                prep.target_volume,
                signal.buy_price,
                limit_price=prep.buy_limit_price,
                update_rate=update_rate,
            )
            if rest.buy_ok
            else FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=rest.buy_err or "Buy REST order rejected.",
            )
        )
        sell_sim = (
            self._simulate_leg(
                Side.SELL,
                sell_quote,
                sell_book,
                prep.target_volume,
                signal.sell_price,
                limit_price=prep.sell_limit_price,
                update_rate=update_rate,
            )
            if rest.sell_ok
            else FillSimulation(
                filled_volume=ZERO,
                avg_price=ZERO,
                top_of_book_ratio=ZERO,
                slippage_bps=ZERO,
                fully_filled=False,
                reason=rest.sell_err or "Sell REST order rejected.",
            )
        )

        buy_sim = self._round_sim_to_lot_step(
            signal.buy_exchange, signal.pair, buy_sim, prep.target_volume
        )
        sell_sim = self._round_sim_to_lot_step(
            signal.sell_exchange, signal.pair, sell_sim, prep.target_volume
        )

        if buy_sim.filled_volume <= ZERO and sell_sim.filled_volume <= ZERO:
            err = buy_sim.reason or sell_sim.reason or "Zero fillable book liquidity."
            logger.warning("Paper execution rejected by book depth | pair={} | {}", signal.pair, err)
            return self._failed_result(
                signal_id=prep.signal_id,
                signal=signal,
                buy_price=signal.buy_price,
                sell_price=signal.sell_price,
                error_code=ExecutionErrorCode.ZERO_BOOK_LIQUIDITY,
                error_message=err,
                now_ms=prep.ts_ms,
            )

        if self._unwind_one_leg:
            return buy_sim, sell_sim

        matched_volume = min(buy_sim.filled_volume, sell_sim.filled_volume)
        if self._rules_registry is not None:
            matched_volume = min(
                self._round_exchange_qty(signal.buy_exchange, signal.pair, matched_volume),
                self._round_exchange_qty(signal.sell_exchange, signal.pair, matched_volume),
            )
        if matched_volume <= ZERO:
            err = buy_sim.reason or sell_sim.reason or "Zero fillable book liquidity."
            logger.warning("Paper execution rejected by book depth | pair={} | {}", signal.pair, err)
            return self._failed_result(
                signal_id=prep.signal_id,
                signal=signal,
                buy_price=signal.buy_price,
                sell_price=signal.sell_price,
                error_code=ExecutionErrorCode.ZERO_BOOK_LIQUIDITY,
                error_message=err,
                now_ms=prep.ts_ms,
            )
        if matched_volume != buy_sim.filled_volume:
            buy_sim = self._simulate_leg(
                Side.BUY,
                buy_quote,
                buy_book,
                matched_volume,
                signal.buy_price,
                limit_price=prep.buy_limit_price,
                update_rate=update_rate,
            )
        if matched_volume != sell_sim.filled_volume:
            sell_sim = self._simulate_leg(
                Side.SELL,
                sell_quote,
                sell_book,
                matched_volume,
                signal.sell_price,
                limit_price=prep.sell_limit_price,
                update_rate=update_rate,
            )
        return buy_sim, sell_sim

    def _build_unwind_context(
        self,
        prep: _PreparedExecution,
        *,
        buy_vol: Decimal,
        sell_vol: Decimal,
        buy_received_base: Decimal,
        executed_buy_price: Decimal,
        executed_sell_price: Decimal,
        buy_notional: Decimal,
        sell_notional: Decimal,
        fees_total_usdt: Decimal,
    ) -> DeferredUnwindContext:
        signal = prep.signal
        if buy_vol > sell_vol:
            acquired_base = (
                buy_received_base if self._fee_currency_mode is FeeMode.BASE_ON_BUY else buy_vol
            )
            excess = max(ZERO, acquired_base - sell_vol)
            available_buy_base = self.get_balance(signal.buy_exchange, prep.base_asset)
            raw_target = min(excess, available_buy_base)
            unwind_exchange = signal.buy_exchange
            unwind_side = Side.SELL
        else:
            raw_target = sell_vol - buy_vol
            unwind_exchange = signal.sell_exchange
            unwind_side = Side.BUY

        unwind_target = (
            self._round_exchange_qty(unwind_exchange, signal.pair, raw_target)
            if self._rules_registry is not None
            else raw_target
        )
        return DeferredUnwindContext(
            signal_id=prep.signal_id,
            signal=signal,
            base_asset=prep.base_asset,
            quote_asset=prep.quote_asset,
            unwind_exchange=unwind_exchange,
            unwind_side=unwind_side,
            unwind_target_vol=unwind_target,
            buy_vol=buy_vol,
            sell_vol=sell_vol,
            executed_buy_price=executed_buy_price,
            executed_sell_price=executed_sell_price,
            buy_notional=buy_notional,
            sell_notional=sell_notional,
            primary_fees_usdt=fees_total_usdt,
            primary_settled_at_ms=prep.ts_ms,
        )

    def _settle_or_defer(
        self,
        prep: _PreparedExecution,
        buy_sim: FillSimulation,
        sell_sim: FillSimulation,
        *,
        buy_quote: Quote | None,
        sell_quote: Quote | None,
        buy_book: OrderBookSnapshot | None,
        sell_book: OrderBookSnapshot | None,
        defer_one_leg_unwind: bool,
        update_rate: Decimal | None = None,
    ) -> ExecutionResult | DeferredUnwindContext:
        """Deduct fees, apply ledger fills, and return ExecutionResult or DeferredUnwindContext."""
        signal = prep.signal
        buy_vol = buy_sim.filled_volume
        sell_vol = sell_sim.filled_volume
        executed_buy_price = buy_sim.avg_price if buy_vol > ZERO else signal.buy_price
        executed_sell_price = sell_sim.avg_price if sell_vol > ZERO else signal.sell_price

        buy_notional = buy_vol * executed_buy_price
        sell_notional = sell_vol * executed_sell_price
        if self._fee_currency_mode is FeeMode.BASE_ON_BUY:
            buy_fee_base = (buy_vol * prep.buy_fee_rate).quantize(
                VOLUME_QUANTIZE, rounding=ROUND_DOWN
            )
            buy_received_base = buy_vol - buy_fee_base
            buy_fee = buy_fee_base * executed_buy_price
            total_buy_debit = buy_notional
        else:
            buy_received_base = buy_vol
            buy_fee = buy_notional * prep.buy_fee_rate
            total_buy_debit = buy_notional + buy_fee
        sell_fee = sell_notional * prep.sell_fee_rate

        post_check = self._ledger.ensure_funds_or_rebalance(
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            base_asset=prep.base_asset,
            quote_asset=prep.quote_asset,
            required_quote_on_buy=total_buy_debit,
            required_base_on_sell=sell_vol,
            now_ms=prep.ts_ms,
        )
        self._log_rebalance_events(post_check.events)
        if not post_check.ok:
            if post_check.error_code is ExecutionErrorCode.REBALANCE_IN_TRANSIT:
                logger.info("Paper execution deferred by rebalance transit | {}", post_check.reason)
            else:
                logger.warning("Paper execution failed | {}", post_check.reason)
            return self._failed_result(
                signal_id=prep.signal_id,
                signal=signal,
                buy_price=executed_buy_price,
                sell_price=executed_sell_price,
                error_code=post_check.error_code or ExecutionErrorCode.INSUFFICIENT_BALANCE,
                error_message=post_check.reason or "Insufficient balance.",
                now_ms=prep.ts_ms,
            )

        if (
            buy_sim.slippage_bps > ZERO
            or sell_sim.slippage_bps > ZERO
            or min(buy_vol, sell_vol) < prep.target_volume
        ):
            logger.info(
                "Simulated book impact | pair={} | target_vol={} | buy_vol={} | sell_vol={} | "
                "buy_vwap={} (slip={}bps) | sell_vwap={} (slip={}bps)",
                signal.pair,
                prep.target_volume,
                buy_vol,
                sell_vol,
                executed_buy_price,
                buy_sim.slippage_bps,
                executed_sell_price,
                sell_sim.slippage_bps,
            )

        self._ledger.apply_primary_fills(
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            base_asset=prep.base_asset,
            quote_asset=prep.quote_asset,
            buy_vol=buy_vol,
            total_buy_debit=total_buy_debit,
            buy_received_base=buy_received_base,
            sell_vol=sell_vol,
            sell_notional=sell_notional,
            sell_fee=sell_fee,
        )

        fees_total_usdt = buy_fee + sell_fee
        if buy_vol == sell_vol:
            net_pnl_usdt = (sell_notional - buy_notional) - fees_total_usdt
            return ExecutionResult(
                signal_id=prep.signal_id,
                pair=signal.pair,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=executed_buy_price,
                executed_sell_price=executed_sell_price,
                volume=buy_vol,
                net_pnl_usdt=net_pnl_usdt,
                fees_total_usdt=fees_total_usdt,
                status=ExecutionStatus.FULL_ARBITRAGE,
                error_code=None,
                error_message=None,
                timestamp_ms=prep.ts_ms,
            )

        ctx = self._build_unwind_context(
            prep,
            buy_vol=buy_vol,
            sell_vol=sell_vol,
            buy_received_base=buy_received_base,
            executed_buy_price=executed_buy_price,
            executed_sell_price=executed_sell_price,
            buy_notional=buy_notional,
            sell_notional=sell_notional,
            fees_total_usdt=fees_total_usdt,
        )
        if ctx.unwind_target_vol <= ZERO:
            zero_res, _ = self._finalize_zero_unwind_target(ctx, ts_ms=prep.ts_ms)
            return zero_res
        if defer_one_leg_unwind:
            return ctx
        unwind_q = buy_quote if ctx.unwind_side is Side.SELL else sell_quote
        unwind_b = buy_book if ctx.unwind_side is Side.SELL else sell_book
        res, _ = self.complete_deferred_unwind(
            ctx,
            unwind_quote=unwind_q,
            unwind_book=unwind_b,
            now_ms=prep.ts_ms,
            update_rate=update_rate,
        )
        return res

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
    ) -> ExecutionResult | DeferredUnwindContext:
        """Execute primary legs and either finalize immediately or return a DeferredUnwindContext."""
        signal_id = f"{signal.pair}:{uuid.uuid4().hex}"
        ts_ms = now_ms if now_ms is not None else clock_now_ms()
        self.process_pending_transfers(ts_ms)

        prep = self._prepare_and_clamp_sizing(
            signal,
            signal_id=signal_id,
            ts_ms=ts_ms,
            submitted_buy_price=submitted_buy_price,
            submitted_sell_price=submitted_sell_price,
        )
        if isinstance(prep, ExecutionResult):
            return prep

        rest_outcome = self._dispatch_rest_simulation(prep)
        if isinstance(rest_outcome, ExecutionResult):
            return rest_outcome

        fills = self._simulate_and_match_book_fills(
            prep,
            rest_outcome,
            buy_quote=buy_quote,
            sell_quote=sell_quote,
            buy_book=buy_book,
            sell_book=sell_book,
            update_rate=update_rate,
        )
        if isinstance(fills, ExecutionResult):
            return fills
        buy_sim, sell_sim = fills

        return self._settle_or_defer(
            prep,
            buy_sim,
            sell_sim,
            buy_quote=buy_quote,
            sell_quote=sell_quote,
            buy_book=buy_book,
            sell_book=sell_book,
            defer_one_leg_unwind=defer_one_leg_unwind,
            update_rate=update_rate,
        )
