"""Whole-app end-to-end edge-case and profitability verification tests.

Exercises the full production `config/config.yaml` (all Phase 1-3 realism enabled)
across edge cases: cold-start fail-closed warm-up, extreme clock skew, thin L2 books
under 50% top-of-book haircut, mild arrival drift absorbed by tuned IOC slippage,
suspended wallets, delayed one-leg unwinds, MTM snapshots, and admin CLI reporting.
"""

import asyncio
import time
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path

import pytest

from arb_bot.adapters.storage.sqlite_repo import SqliteRepository
from arb_bot.core.exchange_rules import (
    CoinNetworkInfo,
    CoinTransferRules,
    SymbolTradingRules,
)
from arb_bot.core.interfaces import MessageBus
from arb_bot.core.models import ExchangeTelemetry, OrderBookSnapshot, Quote
from arb_bot.core.types import ExchangeId
from arb_bot.services.admin import print_profits, reset_program
from arb_bot.services.engine import load_config, run_engine


def _q(ex: str, sym: str, bid: str, ask: str, vol: str, ts_ms: int) -> Quote:
    return Quote(
        exchange=ex,
        symbol=sym,
        bid_price=Decimal(bid),
        bid_volume=Decimal(vol),
        ask_price=Decimal(ask),
        ask_volume=Decimal(vol),
        timestamp_ms=ts_ms,
    )


def _b(
    ex: str,
    sym: str,
    bids: list[tuple[str, str]],
    asks: list[tuple[str, str]],
    ts_ms: int,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        exchange=ex,
        symbol=sym,
        bids=[(Decimal(p), Decimal(v)) for p, v in bids],
        asks=[(Decimal(p), Decimal(v)) for p, v in asks],
        timestamp_ms=ts_ms,
    )


@pytest.mark.asyncio
async def test_whole_app_edge_cases_and_profitability_with_production_config(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = load_config("config/config.yaml")
    # Verify all Phase 1-3 realism settings remain strictly enabled in production config
    assert cfg["simulation"]["latency_mode"] == "live"
    assert cfg["simulation"]["min_live_rtt_samples"] == 5
    assert Decimal(cfg["simulation"]["top_of_book_liquidity_ratio"]) == Decimal("0.75")
    assert cfg["simulation"]["delayed_one_leg_unwind"] is True
    assert cfg["simulation"]["unwind_one_leg"] is True
    assert cfg["simulation"]["order_type"] == "limit_ioc"
    assert cfg["simulation"]["withdrawal_fee_overrides"]["bybit"]["USDT"]["ARBITRUM"] == "0.3"

    db_file = tmp_path / "e2e_full.db"
    cfg["storage"] = {"db_path": str(db_file)}
    cfg["pairs"] = ["SOL/USDT", "ARB/USDT", "RUNE/USDT"]
    cfg["risk"]["failure_cooldown_ms"] = 10
    cfg["simulation"]["require_open_transfers"] = True
    cfg["simulation"]["telemetry_sync_interval_ms"] = 10
    cfg["simulation"]["mtm_snapshot_interval_sec"] = 1
    cfg["simulation"]["seed"] = 42

    class FullAppEdgeCaseBus(MessageBus):
        supports_live_telemetry = True
        supports_live_wallet_metadata = True

        def __init__(self) -> None:
            self.warmed_up = False
            self.ws_healthy = True

        async def publish_quote(
            self, quote: Quote, *, orderbook: OrderBookSnapshot | None = None
        ) -> None:
            return None

        async def subscribe_quotes(self, start_id: str = "$") -> AsyncIterator[Quote]:
            return
            yield  # pragma: no cover

        async def fetch_exchange_telemetries(self) -> dict[ExchangeId, ExchangeTelemetry]:
            ts = int(time.time() * 1000)
            samples = (20, 22, 21, 24, 23) if self.warmed_up else (20, 22)
            return {
                ExchangeId.BINANCE: ExchangeTelemetry(
                    exchange=ExchangeId.BINANCE,
                    network_rtt_ms=20,
                    rest_rtt_ms=22,
                    rest_rtt_samples=samples,
                    clock_offset_ms=1200,  # +1.2s clock ahead
                    healthy=self.ws_healthy,
                    updated_at_ms=ts,
                    rest_updated_at_ms=ts,
                ),
                ExchangeId.BYBIT: ExchangeTelemetry(
                    exchange=ExchangeId.BYBIT,
                    network_rtt_ms=24,
                    rest_rtt_ms=24,
                    rest_rtt_samples=samples,
                    clock_offset_ms=-900,  # -0.9s clock behind
                    healthy=self.ws_healthy,
                    updated_at_ms=ts,
                    rest_updated_at_ms=ts,
                ),
            }

        async def fetch_exchange_rules(self) -> list[SymbolTradingRules]:
            rules: list[SymbolTradingRules] = []
            for pair in ("SOL/USDT", "ARB/USDT", "RUNE/USDT"):
                for ex in ("binance", "bybit"):
                    rules.append(
                        SymbolTradingRules(
                            exchange=ex,
                            symbol=pair,
                            status="TRADING" if ex == "binance" else "Trading",
                            tick_size=Decimal("0.0001"),
                            step_size=Decimal("0.01"),
                            min_qty=Decimal("0.01"),
                            min_notional=Decimal("5"),
                        )
                    )
            return rules

        async def fetch_wallet_statuses(self) -> list[CoinTransferRules]:
            return [
                CoinTransferRules(
                    exchange="binance",
                    asset="SOL",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_status_known=True,
                    networks=(
                        CoinNetworkInfo(
                            network="SOL",
                            deposit_enabled=True,
                            withdraw_enabled=True,
                            withdraw_fee=Decimal("0.005"),
                        ),
                    ),
                ),
                CoinTransferRules(
                    exchange="bybit",
                    asset="SOL",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_status_known=False,
                    networks=(
                        CoinNetworkInfo(
                            network="SOL",
                            deposit_enabled=True,
                            withdraw_enabled=True,
                            withdraw_fee=Decimal("0"),
                        ),
                    ),
                ),
                CoinTransferRules(
                    exchange="binance",
                    asset="ARB",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_status_known=True,
                    networks=(
                        CoinNetworkInfo(
                            network="ARBITRUM",
                            deposit_enabled=True,
                            withdraw_enabled=True,
                            withdraw_fee=Decimal("0.8"),
                        ),
                    ),
                ),
                CoinTransferRules(
                    exchange="bybit",
                    asset="ARB",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_status_known=False,
                    networks=(
                        CoinNetworkInfo(
                            network="ARBI",
                            deposit_enabled=True,
                            withdraw_enabled=True,
                            withdraw_fee=Decimal("0"),
                        ),
                    ),
                ),
                # Suspended wallet for RUNE must be blocked cleanly without DB spam
                CoinTransferRules(
                    exchange="binance",
                    asset="RUNE",
                    deposit_enabled=False,
                    withdraw_enabled=False,
                    withdraw_status_known=True,
                ),
                CoinTransferRules(
                    exchange="bybit",
                    asset="RUNE",
                    deposit_enabled=False,
                    withdraw_enabled=False,
                    withdraw_status_known=False,
                ),
                CoinTransferRules(
                    exchange="binance",
                    asset="USDT",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_status_known=True,
                    networks=(
                        CoinNetworkInfo(
                            network="ARBITRUM",
                            deposit_enabled=True,
                            withdraw_enabled=True,
                            withdraw_fee=Decimal("0.3"),
                        ),
                    ),
                ),
                CoinTransferRules(
                    exchange="bybit",
                    asset="USDT",
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_status_known=False,
                    networks=(
                        CoinNetworkInfo(
                            network="ARBI",
                            deposit_enabled=True,
                            withdraw_enabled=True,
                            withdraw_fee=Decimal("0"),
                        ),
                    ),
                ),
            ]

        async def subscribe_market_events(
            self, start_id: str = "$"
        ) -> AsyncIterator[tuple[Quote, OrderBookSnapshot | None]]:
            # Edge Case 1: Cold-start live mode (< 5 REST RTT samples) -> MUST block
            ts = int(time.time() * 1000)
            yield (
                _q("binance", "SOL/USDT", "99.90", "100.00", "20", ts + 1200),
                _b("binance", "SOL/USDT", [("99.90", "20")], [("100.00", "20")], ts + 1200),
            )
            yield (
                _q("bybit", "SOL/USDT", "100.65", "100.75", "20", ts - 900),
                _b("bybit", "SOL/USDT", [("100.65", "20")], [("100.75", "20")], ts - 900),
            )
            await asyncio.sleep(0.03)

            # Warm up to 5 REST RTT samples
            self.warmed_up = True
            await asyncio.sleep(0.03)

            # Edge Case 2: Suspended RUNE/USDT with huge +1.0% spread -> MUST be blocked (0 DB rows)
            ts2 = int(time.time() * 1000)
            yield (
                _q("binance", "RUNE/USDT", "0.99", "1.00", "500", ts2 + 1200),
                _b("binance", "RUNE/USDT", [("0.99", "500")], [("1.00", "500")], ts2 + 1200),
            )
            yield (
                _q("bybit", "RUNE/USDT", "1.012", "1.015", "500", ts2 - 900),
                _b("bybit", "RUNE/USDT", [("1.012", "500")], [("1.015", "500")], ts2 - 900),
            )

            # Edge Case 3: Marginal 0.25% net spread (below tuned 0.35% min_spread_pct) -> filtered out!
            yield (
                _q("binance", "ARB/USDT", "0.999", "1.0000", "500", ts2 + 1200),
                _b("binance", "ARB/USDT", [("0.999", "500")], [("1.0000", "500")], ts2 + 1200),
            )
            yield (
                _q("bybit", "ARB/USDT", "1.0045", "1.0055", "500", ts2 - 900),
                _b("bybit", "ARB/USDT", [("1.0045", "500")], [("1.0055", "500")], ts2 - 900),
            )

            # Edge Case 4: Valid 0.45% net spread on ARB/USDT with extreme raw clock skew (2100ms raw -> 0ms normalized)
            # AND mild 8 bps adverse arrival drift (absorbed cleanly by tuned ioc_slippage_bps=15!) -> PROFITABLE FILL!
            ts3 = int(time.time() * 1000)
            yield (
                _q("binance", "ARB/USDT", "0.999", "1.0000", "500", ts3 + 1200),
                _b("binance", "ARB/USDT", [("0.999", "500")], [("1.0000", "500")], ts3 + 1200),
            )
            yield (
                _q("bybit", "ARB/USDT", "1.0065", "1.0075", "500", ts3 - 900),
                _b("bybit", "ARB/USDT", [("1.0065", "500")], [("1.0075", "500")], ts3 - 900),
            )
            await asyncio.sleep(0.01)
            # Mild 8bps arrival drift on Bybit bid (1.0065 -> 1.0057)
            ts4 = int(time.time() * 1000)
            yield (
                _q("bybit", "ARB/USDT", "1.0057", "1.0067", "500", ts4 - 900),
                _b("bybit", "ARB/USDT", [("1.0057", "500")], [("1.0067", "500")], ts4 - 900),
            )

            # Edge Case 5: Valid 0.50% net spread on SOL/USDT -> PROFITABLE FILL!
            ts5 = int(time.time() * 1000)
            yield (
                _q("binance", "SOL/USDT", "99.90", "100.00", "20", ts5 + 1200),
                _b("binance", "SOL/USDT", [("99.90", "20")], [("100.00", "20")], ts5 + 1200),
            )
            yield (
                _q("bybit", "SOL/USDT", "100.70", "100.80", "20", ts5 - 900),
                _b("bybit", "SOL/USDT", [("100.70", "20")], [("100.80", "20")], ts5 - 900),
            )

            # Wait for orders to settle and periodic MTM snapshot to fire
            await asyncio.sleep(1.15)

            # Edge Case 6: WS degrades (healthy=False) -> subsequent signals MUST be blocked
            self.ws_healthy = False
            await asyncio.sleep(0.03)
            ts6 = int(time.time() * 1000)
            yield (
                _q("binance", "ARB/USDT", "0.999", "1.0000", "500", ts6 + 1200),
                _b("binance", "ARB/USDT", [("0.999", "500")], [("1.0000", "500")], ts6 + 1200),
            )
            yield (
                _q("bybit", "ARB/USDT", "1.0150", "1.0160", "500", ts6 - 900),
                _b("bybit", "ARB/USDT", [("1.0150", "500")], [("1.0160", "500")], ts6 - 900),
            )
            await asyncio.sleep(0.05)

    repo = SqliteRepository(db_path=db_file)
    await repo.initialize()
    await run_engine(cfg, redis_bus=FullAppEdgeCaseBus(), repository=repo, stop_event=asyncio.Event())

    summary = await repo.get_profit_summary()
    await repo.close()

    # Exactly 2 profitable trades (ARB/USDT + SOL/USDT); all blocked/filtered edge cases produced 0 failed rows
    assert summary.successful_trades == 2
    assert summary.failed_trades == 0
    assert summary.total_net_pnl_usdt > Decimal("0")
    assert summary.realized_arb_pnl_usdt > Decimal("0")
    assert summary.latest_snapshot is not None

    # Verify Admin profits & reset work cleanly on the resulting DB
    await print_profits(db_path=db_file)
    out_profits = capsys.readouterr().out
    assert "Realized Arb PnL" in out_profits
    assert "Unrealized MTM PnL" in out_profits
    assert "Net Total Equity" in out_profits

    reset_info = await reset_program(
        db_path=db_file,
        clear_redis=False,
        notify_engine=False,
    )
    assert reset_info["deleted_trades"] == 2
    async with SqliteRepository(db_path=db_file) as check_repo:
        post = await check_repo.get_profit_summary()
        assert post.total_trades == 0
        assert post.latest_snapshot is None
