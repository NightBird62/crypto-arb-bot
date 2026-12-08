"""Shadow Mode (Paper Trading) execution adapter delegating accounting to PortfolioLedger.

SECURITY INVARIANT (v0.1): Strictly in-memory accounting. Zero network I/O,
zero real REST order endpoints, zero API keys or cryptographic signing.
"""

from collections.abc import Mapping, Sequence
from decimal import Decimal, ROUND_DOWN
import time
import uuid

from loguru import logger

from arb_bot.adapters.execution.rest_simulator import SimulatedRestOrderClient
from arb_bot.core.config import AppConfig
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
    VOLUME_QUANTIZE,
    ZERO,
    ExchangeId,
    ExecutionStatus,
    FeeMode,
    OrderType,
    Side,
    split_pair,
    to_strict_decimal,
)


class PaperExecutor(ExecutionEngine):
    """Simulates cross-exchange arbitrage execution against PortfolioLedger."""

    def __init__(
        self,
        trade_size_usdt: Decimal | str = Decimal("50.0"),
        initial_usdt_balance: Decimal | str = Decimal("1000"),
        initial_crypto_balance: Decimal | str = Decimal("1000"),
        default_taker_fee: Decimal | str = Decimal("0.001"),
        taker_fees: Mapping[ExchangeId | str, Decimal | str] | None = None,
        exchanges: Sequence[ExchangeId | str] = (ExchangeId.BINANCE, ExchangeId.BYBIT),
        pairs: Sequence[str] = ("SOL/USDT", "LINK/USDT", "ARB/USDT"),
        initial_balances: Mapping[ExchangeId | str, Mapping[str, Decimal | str]] | None = None,
        auto_rebalance: bool = False,
        fill_model: OrderBookFillModel | None = None,
        rebalance_delay_ms: int = 0,
        rebalance_fee_pct: Decimal | str = ZERO,
        initial_crypto_value_usdt: Decimal | str | None = None,
        unwind_one_leg: bool = False,
        rules_registry: ExchangeRulesRegistry | None = None,
        rest_client: SimulatedRestOrderClient | None = None,
        order_type: OrderType | str = OrderType.MARKET,
        ioc_slippage_bps: Decimal | str = ZERO,
        fee_currency_mode: FeeMode | str = FeeMode.QUOTE_ALWAYS,
        require_open_transfers: bool = False,
        require_known_wallets: bool = False,
    ) -> None:
        self._trade_size_usdt = to_strict_decimal(trade_size_usdt, "trade_size_usdt")
        if self._trade_size_usdt <= ZERO:
            raise ValueError("trade_size_usdt must be strictly positive.")

        self._default_taker_fee = to_strict_decimal(default_taker_fee, "default_taker_fee")
        if self._default_taker_fee < ZERO:
            raise ValueError("default_taker_fee must be non-negative.")

        self._taker_fees: dict[ExchangeId, Decimal] = {}
        if taker_fees is not None:
            for ex, fee in taker_fees.items():
                parsed_fee = to_strict_decimal(fee, f"taker_fees[{ex}]")
                if parsed_fee < ZERO:
                    raise ValueError(f"Taker fee for {ex} must be non-negative.")
                self._taker_fees[ExchangeId.parse(ex)] = parsed_fee

        self._unwind_one_leg = bool(unwind_one_leg)
        self._fill_model: OrderBookFillModel = fill_model or InstantTopOfBookFillModel()
        self._rules_registry = rules_registry
        self._rest_client = rest_client
        self._order_type = OrderType.parse(order_type)
        self._ioc_slippage_bps = to_strict_decimal(ioc_slippage_bps, "ioc_slippage_bps")
        if self._ioc_slippage_bps < ZERO:
            raise ValueError("ioc_slippage_bps must be non-negative.")
        self._fee_currency_mode = FeeMode.parse(fee_currency_mode)
        self._require_open_transfers = bool(require_open_transfers)
        self._require_known_wallets = bool(require_known_wallets)

        self._ledger = PortfolioLedger(
            initial_usdt_balance=initial_usdt_balance,
            initial_crypto_balance=initial_crypto_balance,
            exchanges=exchanges,
            pairs=pairs,
            initial_balances=initial_balances,
            auto_rebalance=auto_rebalance,
            rebalance_delay_ms=rebalance_delay_ms,
            rebalance_fee_pct=rebalance_fee_pct,
            initial_crypto_value_usdt=initial_crypto_value_usdt,
            rules_registry=rules_registry,
            require_known_wallets=require_known_wallets,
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

    def reset_balances(self) -> None:
        """Restore virtual exchange wallets to their initial configured balances."""
        self._ledger.reset()

    def pop_settled_rebalance_fees(self) -> list[SettledRebalanceFee]:
        """Drain and return newly settled rebalance fees in USDT for accounting."""
        return self._ledger.pop_settled_rebalance_fees()

    def process_pending_transfers(self, now_ms: int | None = None) -> int:
        """Credit any simulated inter-exchange transfers whose arrival time has elapsed."""
        ts_ms = now_ms if now_ms is not None else (time.time_ns() // 1_000_000)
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
        ts_ms = now_ms if now_ms is not None else (time.time_ns() // 1_000_000)
        snap = (
            market_snapshot.snapshot()
            if isinstance(market_snapshot, MarketState)
            else market_snapshot
        )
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
        taker_fees: Mapping[ExchangeId | str, Decimal | str] | None = None,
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
            updated_fees: dict[ExchangeId, Decimal] = {}
            for ex, fee in taker_fees.items():
                parsed_fee = to_strict_decimal(fee, f"taker_fees[{ex}]")
                if parsed_fee < ZERO:
                    raise ValueError(f"Taker fee for {ex} must be non-negative.")
                updated_fees[ExchangeId.parse(ex)] = parsed_fee
            self._taker_fees = updated_fees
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
            if ev.kind == "rebalanced":
                logger.info(
                    "Paper wallet rebalanced | asset={} | from={} | to={} | network={} | received={} | fee={}",
                    ev.asset,
                    ev.from_exchange,
                    ev.to_exchange,
                    ev.network or "default",
                    ev.receive_amount,
                    ev.fee_amount,
                )
            elif ev.kind == "transfer_initiated":
                logger.info(
                    "Paper transfer initiated | asset={} | from={} | to={} | network={} | send={} | receive={} | delay_ms={}",
                    ev.asset,
                    ev.from_exchange,
                    ev.to_exchange,
                    ev.network or "default",
                    ev.send_amount,
                    ev.receive_amount,
                    ev.delay_ms,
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
        rest_ok = ack.accepted
        if ack.ambiguous_fill:
            rest_ok = self._rest_client.reconcile_ambiguous_order(ack)
            logger.warning(
                "Reconciled ambiguous {} unwind REST timeout | exchange={} | cid={} | confirmed_filled={}",
                side.value,
                exchange,
                ack.client_order_id,
                rest_ok,
            )
        if not rest_ok:
            return False, ack.error_message or "Unwind REST order rejected."
        return True, None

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
        ts_ms = now_ms if now_ms is not None else (time.time_ns() // 1_000_000)
        signal = ctx.signal
        fees_total_usdt = ctx.primary_fees_usdt
        unwind_vol = ZERO
        unwind_avg_px = ZERO
        unwind_failure_reason: str | None = None

        if ctx.unwind_side is Side.SELL:
            buy_wallet = self._ledger.ensure_wallet_assets(
                signal.buy_exchange,
                ctx.base_asset,
                ctx.quote_asset,
                reference_price=ctx.executed_buy_price,
            )
            buy_fee_rate = self.get_taker_fee(signal.buy_exchange)
            available_base = buy_wallet.get(ctx.base_asset, ZERO)
            unwind_target = (
                self._round_exchange_qty(
                    signal.buy_exchange,
                    signal.pair,
                    min(ctx.unwind_target_vol, available_base),
                )
                if self._rules_registry is not None
                else min(ctx.unwind_target_vol, available_base)
            )
            if unwind_target <= ZERO:
                unwind_failure_reason = (
                    f"Insufficient {ctx.base_asset} balance on {signal.buy_exchange} "
                    f"for unwind (available={available_base}, target={ctx.unwind_target_vol})."
                )
            else:
                ref_px = (
                    unwind_book.bids[0][0]
                    if unwind_book is not None and unwind_book.bids
                    else (
                        unwind_quote.bid_price
                        if unwind_quote is not None and unwind_quote.bid_price > ZERO
                        else ctx.executed_buy_price
                    )
                )
                rest_ok, rest_err = self._dispatch_unwind_rest(
                    exchange=signal.buy_exchange,
                    pair=signal.pair,
                    side=Side.SELL,
                    qty=unwind_target,
                    ref_price=ref_px,
                    now_ms=ts_ms,
                )
                if not rest_ok:
                    unwind_failure_reason = rest_err
                else:
                    unwind_sim = self._simulate_leg(
                        Side.SELL,
                        unwind_quote,
                        unwind_book,
                        unwind_target,
                        ctx.executed_buy_price,
                        update_rate=update_rate,
                    )
                    unwind_vol = min(unwind_target, unwind_sim.filled_volume, available_base)
                    if self._rules_registry is not None:
                        unwind_vol = self._round_exchange_qty(
                            signal.buy_exchange,
                            signal.pair,
                            unwind_vol,
                        )
                    unwind_avg_px = unwind_sim.avg_price if unwind_vol > ZERO else ZERO
                    if unwind_vol <= ZERO or unwind_vol < ctx.unwind_target_vol:
                        if available_base < ctx.unwind_target_vol:
                            unwind_failure_reason = (
                                f"Insufficient {ctx.base_asset} balance for full unwind "
                                f"({available_base} < {ctx.unwind_target_vol})."
                            )
                        else:
                            unwind_failure_reason = (
                                unwind_sim.reason
                                or f"Insufficient unwind book liquidity ({unwind_vol}/{ctx.unwind_target_vol})."
                            )

            unwind_notional = unwind_vol * unwind_avg_px
            unwind_fee = unwind_notional * buy_fee_rate
            self._ledger.apply_unwind_sell(
                exchange=signal.buy_exchange,
                base_asset=ctx.base_asset,
                quote_asset=ctx.quote_asset,
                unwind_vol=unwind_vol,
                unwind_notional=unwind_notional,
                unwind_fee=unwind_fee,
            )
            fees_total_usdt += unwind_fee
            closed_buy_vol = ctx.sell_vol + unwind_vol
            closed_buy_cost = closed_buy_vol * ctx.executed_buy_price
            net_pnl_usdt = (ctx.sell_notional + unwind_notional - closed_buy_cost) - fees_total_usdt
            volume = closed_buy_vol if closed_buy_vol > ZERO else ctx.buy_vol
            effective_buy_price = ctx.executed_buy_price
            if closed_buy_vol > ZERO:
                effective_sell_price = (
                    unwind_avg_px
                    if ctx.sell_vol == ZERO
                    else (ctx.sell_notional + unwind_notional) / closed_buy_vol
                )
            else:
                effective_sell_price = ZERO
        else:
            sell_wallet = self._ledger.ensure_wallet_assets(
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
            if unwind_target <= ZERO:
                unwind_failure_reason = (
                    f"Unwind target volume is zero on {signal.sell_exchange} "
                    f"(target={ctx.unwind_target_vol})."
                )
            else:
                ref_px = (
                    unwind_book.asks[0][0]
                    if unwind_book is not None and unwind_book.asks
                    else (
                        unwind_quote.ask_price
                        if unwind_quote is not None and unwind_quote.ask_price > ZERO
                        else ctx.executed_sell_price
                    )
                )
                rest_ok, rest_err = self._dispatch_unwind_rest(
                    exchange=signal.sell_exchange,
                    pair=signal.pair,
                    side=Side.BUY,
                    qty=unwind_target,
                    ref_price=ref_px,
                    now_ms=ts_ms,
                )
                if not rest_ok:
                    unwind_failure_reason = rest_err
                else:
                    unwind_sim = self._simulate_leg(
                        Side.BUY,
                        unwind_quote,
                        unwind_book,
                        unwind_target,
                        ctx.executed_sell_price,
                        update_rate=update_rate,
                    )
                    unwind_vol = min(unwind_target, unwind_sim.filled_volume)
                    affordable_cap_hit = False
                    if unwind_vol > ZERO and unwind_sim.avg_price > ZERO:
                        max_affordable = (
                            sell_wallet.get(ctx.quote_asset, ZERO)
                            / (unwind_sim.avg_price * (ONE + sell_fee_rate))
                        ).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
                        if max_affordable < unwind_vol:
                            affordable_cap_hit = True
                            unwind_vol = max_affordable
                        if self._rules_registry is not None:
                            unwind_vol = self._round_exchange_qty(
                                signal.sell_exchange,
                                signal.pair,
                                unwind_vol,
                            )
                    unwind_avg_px = unwind_sim.avg_price if unwind_vol > ZERO else ZERO
                    if unwind_vol <= ZERO or unwind_vol < ctx.unwind_target_vol:
                        if affordable_cap_hit:
                            unwind_failure_reason = (
                                f"Insufficient {ctx.quote_asset} balance on {signal.sell_exchange} "
                                f"for full unwind ({unwind_vol}/{ctx.unwind_target_vol})."
                            )
                        else:
                            unwind_failure_reason = (
                                unwind_sim.reason
                                or f"Insufficient unwind book liquidity ({unwind_vol}/{ctx.unwind_target_vol})."
                            )

            unwind_notional = unwind_vol * unwind_avg_px
            unwind_fee = self._ledger.apply_unwind_buy(
                exchange=signal.sell_exchange,
                base_asset=ctx.base_asset,
                quote_asset=ctx.quote_asset,
                unwind_vol=unwind_vol,
                unwind_notional=unwind_notional,
                unwind_fee_rate=sell_fee_rate,
                fee_mode=self._fee_currency_mode,
            )
            fees_total_usdt += unwind_fee
            closed_sell_vol = ctx.buy_vol + unwind_vol
            closed_sell_rev = closed_sell_vol * ctx.executed_sell_price
            net_pnl_usdt = (closed_sell_rev - ctx.buy_notional - unwind_notional) - fees_total_usdt
            volume = closed_sell_vol if closed_sell_vol > ZERO else ctx.sell_vol
            effective_sell_price = ctx.executed_sell_price
            if closed_sell_vol > ZERO:
                effective_buy_price = (
                    unwind_avg_px
                    if ctx.buy_vol == ZERO
                    else (ctx.buy_notional + unwind_notional) / closed_sell_vol
                )
            else:
                effective_buy_price = ZERO

        side_label = ctx.unwind_side.value
        unclosed_exposure = max(ZERO, ctx.unwind_target_vol - unwind_vol)
        if (
            ctx.unwind_target_vol > ZERO
            and unwind_vol >= ctx.unwind_target_vol
            and unwind_failure_reason is None
        ):
            status = ExecutionStatus.ONE_LEG_UNWOUND
            error_code = ExecutionErrorCode.ONE_LEG_MARKET_UNWIND
            unwind_note = f"One-leg market unwind ({side_label} {unwind_vol} @ {unwind_avg_px})"
            logger.warning(
                "One-leg fill market-unwound | pair={} | bought={} | sold={} | unwound_{}={}@{} | net_pnl_usdt={}",
                signal.pair,
                ctx.buy_vol,
                ctx.sell_vol,
                side_label,
                unwind_vol,
                unwind_avg_px,
                net_pnl_usdt,
            )
        else:
            status = ExecutionStatus.ONE_LEG_FAILED
            error_code = ExecutionErrorCode.ONE_LEG_UNWIND_FAILED
            reason_text = (
                unwind_failure_reason
                or f"partial unwind {unwind_vol}/{ctx.unwind_target_vol}"
            )
            unwind_note = (
                f"One-leg unwind FAILED ({side_label} {unwind_vol}/{ctx.unwind_target_vol}, "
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
                unwind_vol,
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
                executed_buy_price=effective_buy_price,
                executed_sell_price=effective_sell_price,
                volume=volume,
                net_pnl_usdt=net_pnl_usdt,
                fees_total_usdt=fees_total_usdt,
                status=status,
                error_code=error_code,
                error_message=unwind_note,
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
        """Simulate buy on `buy_exchange` and sell on `sell_exchange`."""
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
        ts_ms = now_ms if now_ms is not None else (time.time_ns() // 1_000_000)
        self.process_pending_transfers(ts_ms)

        try:
            base_asset, quote_asset = split_pair(signal.pair)
        except ValueError as exc:
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_code=ExecutionErrorCode.INVALID_PAIR,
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
                    error_code=ExecutionErrorCode.INVALID_PRICE,
                    error_message="Buy and sell prices must be strictly positive.",
                    now_ms=ts_ms,
                ),
                None,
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
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=ref_buy_px,
                    sell_price=ref_sell_px,
                    error_code=ExecutionErrorCode.ZERO_OR_NEGATIVE_SPREAD,
                    error_message="Zero or negative spread: sell_price <= buy_price.",
                    now_ms=ts_ms,
                ),
                None,
            )

        buy_fee_rate = self.get_taker_fee(signal.buy_exchange)
        sell_fee_rate = self.get_taker_fee(signal.sell_exchange)

        self._ledger.set_reference_price(base_asset, signal.buy_price)
        raw_target_volume = self._trade_size_usdt / signal.buy_price

        buy_limit_price: Decimal | None = None
        sell_limit_price: Decimal | None = None
        if self._order_type is OrderType.LIMIT_IOC:
            slip_frac = self._ioc_slippage_bps / TEN_THOUSAND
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
            worst_case_net = (sell_limit_price - buy_limit_price) - (
                (buy_limit_price * buy_fee_rate) + (sell_limit_price * sell_fee_rate)
            )
            if (
                buy_limit_price <= ZERO
                or sell_limit_price <= buy_limit_price
                or worst_case_net <= ZERO
            ):
                clamped_buy = self._round_exchange_price(
                    signal.buy_exchange,
                    signal.pair,
                    ref_buy_px,
                    round_down=True,
                )
                clamped_sell = self._round_exchange_price(
                    signal.sell_exchange,
                    signal.pair,
                    ref_sell_px,
                    round_down=False,
                )
                buy_limit_price = clamped_buy if clamped_buy > ZERO else ref_buy_px
                sell_limit_price = clamped_sell if clamped_sell > ZERO else ref_sell_px
                if sell_limit_price <= buy_limit_price:
                    buy_limit_price = ref_buy_px
                    sell_limit_price = ref_sell_px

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
                        error_code=ExecutionErrorCode.EXCHANGE_RULE_VIOLATION,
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
                    error_code=ExecutionErrorCode.ZERO_VOLUME,
                    error_message="Calculated trade volume rounded down to zero.",
                    now_ms=ts_ms,
                ),
                None,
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
                return (
                    self._failed_result(
                        signal_id=signal_id,
                        signal=signal,
                        buy_price=signal.buy_price,
                        sell_price=signal.sell_price,
                        error_code=ExecutionErrorCode.TRANSFERS_SUSPENDED,
                        error_message=xfer_check.reason or "Transfers suspended for pair.",
                        now_ms=ts_ms,
                    ),
                    None,
                )

        self._ledger.ensure_wallet_assets(
            signal.buy_exchange,
            base_asset,
            quote_asset,
            reference_price=signal.buy_price,
        )
        self._ledger.ensure_wallet_assets(
            signal.sell_exchange,
            base_asset,
            quote_asset,
            reference_price=signal.buy_price,
        )

        # Pre-flight wallet sufficiency & rebalance check before dispatching REST orders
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
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=signal.buy_price,
                    sell_price=signal.sell_price,
                    error_code=pre_check.error_code or ExecutionErrorCode.INSUFFICIENT_BALANCE,
                    error_message=pre_check.reason or "Insufficient balance.",
                    now_ms=ts_ms,
                ),
                None,
            )

        # Simulate Shadow Mode REST order dispatch
        buy_rest_ok = True
        sell_rest_ok = True
        buy_rest_err: str | None = None
        sell_rest_err: str | None = None
        if self._rest_client is not None:
            buy_ack = self._rest_client.dispatch_shadow_order(
                exchange=signal.buy_exchange,
                pair=signal.pair,
                side=Side.BUY,
                qty=target_volume,
                price=buy_limit_price or signal.buy_price,
                now_ms=ts_ms,
                order_type=self._order_type,
            )
            sell_ack = self._rest_client.dispatch_shadow_order(
                exchange=signal.sell_exchange,
                pair=signal.pair,
                side=Side.SELL,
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
                        error_code=ExecutionErrorCode.REST_ORDER_REJECTED,
                        error_message=err_msg,
                        now_ms=ts_ms,
                    ),
                    None,
                )

        buy_sim = (
            self._simulate_leg(
                Side.BUY,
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
                Side.SELL,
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

        if self._rules_registry is not None:
            rounded_buy_vol = self._round_exchange_qty(
                signal.buy_exchange, signal.pair, buy_sim.filled_volume
            )
            if rounded_buy_vol != buy_sim.filled_volume:
                buy_sim = FillSimulation(
                    filled_volume=rounded_buy_vol,
                    avg_price=buy_sim.avg_price,
                    top_of_book_ratio=buy_sim.top_of_book_ratio,
                    slippage_bps=buy_sim.slippage_bps,
                    fully_filled=rounded_buy_vol >= target_volume,
                    reason=buy_sim.reason,
                )
            rounded_sell_vol = self._round_exchange_qty(
                signal.sell_exchange, signal.pair, sell_sim.filled_volume
            )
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
                    error_code=ExecutionErrorCode.ZERO_BOOK_LIQUIDITY,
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
                        error_code=ExecutionErrorCode.ZERO_BOOK_LIQUIDITY,
                        error_message=err,
                        now_ms=ts_ms,
                    ),
                    None,
                )
            if matched_volume != buy_sim.filled_volume:
                buy_sim = self._simulate_leg(
                    Side.BUY,
                    buy_quote,
                    buy_book,
                    matched_volume,
                    signal.buy_price,
                    limit_price=buy_limit_price,
                )
            if matched_volume != sell_sim.filled_volume:
                sell_sim = self._simulate_leg(
                    Side.SELL,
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
        if self._fee_currency_mode is FeeMode.BASE_ON_BUY:
            buy_fee_base = (buy_vol * buy_fee_rate).quantize(VOLUME_QUANTIZE, rounding=ROUND_DOWN)
            buy_received_base = buy_vol - buy_fee_base
            buy_fee = buy_fee_base * executed_buy_price
            total_buy_debit = buy_notional
        else:
            buy_received_base = buy_vol
            buy_fee = buy_notional * buy_fee_rate
            total_buy_debit = buy_notional + buy_fee
        sell_fee = sell_notional * sell_fee_rate

        post_check = self._ledger.ensure_funds_or_rebalance(
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            base_asset=base_asset,
            quote_asset=quote_asset,
            required_quote_on_buy=total_buy_debit,
            required_base_on_sell=sell_vol,
            now_ms=ts_ms,
        )
        self._log_rebalance_events(post_check.events)
        if not post_check.ok:
            if post_check.error_code is ExecutionErrorCode.REBALANCE_IN_TRANSIT:
                logger.info("Paper execution deferred by rebalance transit | {}", post_check.reason)
            else:
                logger.warning("Paper execution failed | {}", post_check.reason)
            return (
                self._failed_result(
                    signal_id=signal_id,
                    signal=signal,
                    buy_price=executed_buy_price,
                    sell_price=executed_sell_price,
                    error_code=post_check.error_code or ExecutionErrorCode.INSUFFICIENT_BALANCE,
                    error_message=post_check.reason or "Insufficient balance.",
                    now_ms=ts_ms,
                ),
                None,
            )

        if (
            buy_sim.slippage_bps > ZERO
            or sell_sim.slippage_bps > ZERO
            or min(buy_vol, sell_vol) < target_volume
        ):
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

        self._ledger.apply_primary_fills(
            buy_exchange=signal.buy_exchange,
            sell_exchange=signal.sell_exchange,
            base_asset=base_asset,
            quote_asset=quote_asset,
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
            return (
                ExecutionResult(
                    signal_id=signal_id,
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
                    timestamp_ms=ts_ms,
                ),
                None,
            )

        if buy_vol > sell_vol:
            acquired_base = (
                buy_received_base
                if self._fee_currency_mode is FeeMode.BASE_ON_BUY
                else buy_vol
            )
            excess = max(ZERO, acquired_base - sell_vol)
            available_buy_base = self.get_balance(signal.buy_exchange, base_asset)
            unwind_target = (
                self._round_exchange_qty(
                    signal.buy_exchange,
                    signal.pair,
                    min(excess, available_buy_base),
                )
                if self._rules_registry is not None
                else min(excess, available_buy_base)
            )
            ctx = DeferredUnwindContext(
                signal_id=signal_id,
                signal=signal,
                base_asset=base_asset,
                quote_asset=quote_asset,
                unwind_exchange=signal.buy_exchange,
                unwind_side=Side.SELL,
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
            unwind_side=Side.BUY,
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
