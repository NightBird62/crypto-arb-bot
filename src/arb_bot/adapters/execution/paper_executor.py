"""Shadow Mode (Paper Trading) execution simulator.

SECURITY INVARIANT (v0.1): Strictly in-memory accounting. Zero network I/O,
zero REST order endpoints, zero API keys or cryptographic signing.
"""

from collections.abc import Mapping, Sequence
from decimal import Decimal, ROUND_DOWN
import time
from typing import Any
import uuid

from loguru import logger

from arb_bot.core.interfaces import ExecutionEngine
from arb_bot.core.models import ExecutionResult, TradeSignal

VOLUME_QUANTIZE = Decimal("0.00000001")
ZERO = Decimal("0")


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
    ) -> None:
        self._trade_size_usdt = _to_strict_decimal(trade_size_usdt, "trade_size_usdt")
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

    def _ensure_wallet_assets(
        self,
        exchange: str,
        base_asset: str,
        quote_asset: str,
    ) -> dict[str, Decimal]:
        """Ensure wallet and previously unseen assets are initialized with defaults."""
        wallet = self._balances.setdefault(exchange.lower(), {})
        if quote_asset not in wallet:
            wallet[quote_asset] = self._initial_usdt_balance
        if base_asset not in wallet:
            wallet[base_asset] = self._initial_crypto_balance
        return wallet

    async def execute_arbitrage(self, signal: TradeSignal) -> ExecutionResult:
        """Simulate atomic buy on `buy_exchange` and sell on `sell_exchange`."""
        signal_id = f"{signal.pair}:{uuid.uuid4().hex}"
        now_ms = int(time.time() * 1000)

        try:
            base_asset, quote_asset = _split_pair(signal.pair)
        except ValueError as exc:
            return ExecutionResult(
                signal_id=signal_id,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=signal.buy_price,
                executed_sell_price=signal.sell_price,
                volume=ZERO,
                net_pnl_usdt=ZERO,
                fees_total_usdt=ZERO,
                success=False,
                error_message=str(exc),
                timestamp_ms=now_ms,
            )

        if signal.buy_price <= ZERO or signal.sell_price <= ZERO:
            return ExecutionResult(
                signal_id=signal_id,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=signal.buy_price,
                executed_sell_price=signal.sell_price,
                volume=ZERO,
                net_pnl_usdt=ZERO,
                fees_total_usdt=ZERO,
                success=False,
                error_message="Buy and sell prices must be strictly positive.",
                timestamp_ms=now_ms,
            )

        volume = (self._trade_size_usdt / signal.buy_price).quantize(
            VOLUME_QUANTIZE,
            rounding=ROUND_DOWN,
        )
        if volume <= ZERO:
            return ExecutionResult(
                signal_id=signal_id,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=signal.buy_price,
                executed_sell_price=signal.sell_price,
                volume=ZERO,
                net_pnl_usdt=ZERO,
                fees_total_usdt=ZERO,
                success=False,
                error_message="Calculated trade volume rounded down to zero.",
                timestamp_ms=now_ms,
            )

        executed_buy_price = signal.buy_price
        executed_sell_price = signal.sell_price

        buy_notional = volume * executed_buy_price
        sell_notional = volume * executed_sell_price

        buy_fee = buy_notional * self.get_taker_fee(signal.buy_exchange)
        sell_fee = sell_notional * self.get_taker_fee(signal.sell_exchange)
        fees_total_usdt = buy_fee + sell_fee

        gross_pnl_usdt = sell_notional - buy_notional
        net_pnl_usdt = gross_pnl_usdt - fees_total_usdt

        total_buy_debit = buy_notional + buy_fee
        net_sell_credit = sell_notional - sell_fee

        buy_wallet = self._ensure_wallet_assets(
            signal.buy_exchange,
            base_asset,
            quote_asset,
        )
        sell_wallet = self._ensure_wallet_assets(
            signal.sell_exchange,
            base_asset,
            quote_asset,
        )

        if buy_wallet[quote_asset] < total_buy_debit:
            err = (
                f"Insufficient {quote_asset} balance on {signal.buy_exchange}: "
                f"have {buy_wallet[quote_asset]}, need {total_buy_debit}"
            )
            logger.warning("Paper execution failed | {}", err)
            return ExecutionResult(
                signal_id=signal_id,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=executed_buy_price,
                executed_sell_price=executed_sell_price,
                volume=ZERO,
                net_pnl_usdt=ZERO,
                fees_total_usdt=ZERO,
                success=False,
                error_message=err,
                timestamp_ms=now_ms,
            )

        if sell_wallet[base_asset] < volume:
            err = (
                f"Insufficient {base_asset} reserve on {signal.sell_exchange}: "
                f"have {sell_wallet[base_asset]}, need {volume}"
            )
            logger.warning("Paper execution failed | {}", err)
            return ExecutionResult(
                signal_id=signal_id,
                buy_exchange=signal.buy_exchange,
                sell_exchange=signal.sell_exchange,
                executed_buy_price=executed_buy_price,
                executed_sell_price=executed_sell_price,
                volume=ZERO,
                net_pnl_usdt=ZERO,
                fees_total_usdt=ZERO,
                success=False,
                error_message=err,
                timestamp_ms=now_ms,
            )

        buy_wallet[quote_asset] -= total_buy_debit
        buy_wallet[base_asset] += volume
        sell_wallet[base_asset] -= volume
        sell_wallet[quote_asset] += net_sell_credit

        return ExecutionResult(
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
            timestamp_ms=now_ms,
        )
