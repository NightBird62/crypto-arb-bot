# Market Realism Simulation & Projections

This document summarizes how **Crypto Arb Bot** (v0.1 Shadow Mode) models CEX-CEX spot execution across Binance and Bybit, what remains unmodeled vs. live production, and the expected unit economics. Active configuration values live in [config/config.yaml](../config/config.yaml).

## 1. How the Realism Model Works

Instead of crediting 100% of top-of-book spreads at zero latency and zero slippage, the engine runs an event-driven simulation in strict `decimal.Decimal` arithmetic:

```mermaid
flowchart TD
    A["Live L2 Feeds\n(Binance depth20 + bookTicker / Bybit orderbook.50)"] --> B["Feed Hygiene & Circuit Breaker\n(Uncrossed filter, sequence checks, RTT/lag breaker)"]
    C["RestLatencyProber (2s Keep-Alive)\n& Public REST Metadata Sync (60s)"] --> D["Redis Telemetry & Rules\n(tick/lot/notional, wallet status, RTT, clock offset)"]
    B --> E["MarketState\n(Clock-normalized quotes, L2 books, update rate)"]
    E --> F["ArbitrageStrategy\n(L2 VWAP + worst price, depth cushion, skew & slippage buffer)"]
    F --> G["Pre-Trade Gates\n(Cooldowns, RTT warm-up, feed health, wallet transfers, RiskManager)"]
    G --> H["ExecutionScheduler + HybridLatencyModel\n(Live empirical RTT/2 + load-scaled order processing)"]
    H --> I["Arrival Book Capture & PaperExecutor\n(Exchange rules, Shadow REST 400/429/503/504, LIMIT IOC)"]
    I --> J["RealOrderBookFillModel\n(L2 VWAP walk + dynamic level-0 queue haircut)"]
    J --> K{"Asymmetric Fill?"}
    K -->|"Yes"| L["Delayed One-Leg Market Unwind\n(Return half-RTT + unwind latency against later book)"]
    K -->|"No"| M["PortfolioLedger Settlement\n(base_on_buy fees, local liquidity consumption)"]
    L --> M
    M --> N["Delayed Auto-Rebalance & 60s MTM Snapshots"]
```

### Execution Lifecycle

1. **Live L2 Market Data & Clock Calibration**:
   `ingestor` streams Binance `@depth20@100ms` (with `@bookTicker` BBO overlay so delayed depth snapshots never regress top-of-book) and Bybit `orderbook.50` (snapshot + delta with monotonic `u` checks and per-symbol unsubscribe/subscribe resync). Both feeds reject crossed books (`bid >= ask`), trip circuit breakers above `max_ws_rtt_ms`, and purge cached books on disconnect. `RestLatencyProber` probes public `/time` endpoints over persistent HTTP Keep-Alive connections to measure live REST RTT and NTP-midpoint clock offsets (`server_time - (local_send + rtt // 2)`).

2. **Depth-Aware Signal Detection**:
   `ArbitrageStrategy` checks clock-normalized freshness (`<= max_quote_age_ms`) and cross-exchange skew (`<= max_quote_skew_ms`), then walks L2 depth on both venues for the target notional with a `min_depth_multiplier` cushion. After round-trip taker fees (`0.20%`) and `slippage_buffer_bps`, both VWAP and marginal (`worst_price`) spreads must clear the inventory-skew-adjusted `min_spread_pct` (floored at `>= 0`) and `min_profit_threshold_usdt`.

3. **Pre-Trade Gates**:
   `engine` blocks signals if a pair already has an order or unwind in flight (`ExecutionScheduler`), an anti-storm cooldown is active (`TradeCooldownTracker`), either exchange fails feed-health / live RTT warm-up / RTT ceiling checks (`HybridLatencyModel`), wallet transfers lack an active common network (`ExchangeRulesRegistry`), or `RiskManager` spread, profit, size, and rate limits fail.

4. **In-Flight Latency Simulation**:
   Dispatched signals enter `ExecutionScheduler` rather than executing immediately. In `live` latency mode, each leg draws an empirical one-way deviation from the rolling REST RTT window plus load-scaled order processing:
   - `network_one_way_ms = max(0, (effective_rtt_ms // 2) + ((sample_rtt - median_rtt) // 2))`
   - `order_processing_ms = round(base_order_processing_ms + load_processing_scale_ms * l2_update_rate)`
   Quotes continue streaming while orders are in flight, so arrival snapshots naturally reproduce spread evaporation and adverse selection.

5. **Shadow Execution, Delayed Unwind & Accounting**:
   `PaperExecutor` computes `LIMIT IOC` bounds (`+/- ioc_slippage_bps`), quantizes quantities and prices to live exchange `stepSize`/`tickSize` rules, lazily seeds base-asset wallets on first quote, and dispatches through `SimulatedRestOrderClient` (HTTP 400/429/503/504 fault simulation with ambiguous 504 reconciliation). `RealOrderBookFillModel` walks the arrival L2 book with a dynamic level-0 queue haircut:
   - `effective_level0_ratio = max(min_top_of_book_liquidity_ratio, top_of_book_liquidity_ratio - queue_haircut_rate_scale * l2_update_rate)`
   Asymmetric fills trigger a deferred market unwind (`delayed_one_leg_unwind`) adding return half-RTT plus unwind leg latency (flushed safely on shutdown). `PortfolioLedger` deducts `base_on_buy` fees, consumes local liquidity (`MarketState.consume_liquidity`), schedules delayed inter-exchange rebalances when a wallet runs short, and persists periodic Mark-to-Market (`portfolio_snapshots`) equity valuations.

## 2. What Is Still Missing vs. Live Production

1. **Heuristic Queue Haircut vs. FIFO Priority**:
   Scaling level-0 liquidity by L2 update rate approximates queue competition, but cannot model FIFO queue position, hidden/iceberg orders, or deterministic `<20 ms` sweeps by co-located HFT desks.
2. **Binance Levels 2-20 Snapshot Cadence**:
   `@bookTicker` keeps Binance BBO real-time, while deeper book levels still refresh on the `100 ms` `@depth20` snapshot cadence rather than tick-by-tick diff-depth book reconstruction.
3. **Unhedged Spot Inventory & Missing Futures/Borrow Costs**:
   Holding `$3,500` across 21 altcoin pairs leaves the portfolio directionally exposed. A broad 5% market drop produces a `-$175` MTM drawdown that dwarfs spot arbitrage gains, and perpetual-futures hedging is not simulated.
4. **Bybit Public API Withdrawal Switch Gap**:
   Static `withdrawal_fee_overrides` in [config/config.yaml](../config/config.yaml) supply realistic flat withdrawal fees, but Bybit's public API does not expose live withdrawal suspension switches (`assume_withdraw_matches_deposit_when_unknown: true` remains necessary).
5. **Synthetic Private Order Lifecycle**:
   REST 400/429/503/504 errors are injected in memory without authenticated private WebSocket user-data streams or HMAC/Ed25519 signing and TLS payload overhead.
6. **Flat VIP0 Fees & Un-Swept Base-Asset Dust**:
   Assumes flat `0.10%` taker fees on both venues (no VIP tiers or BNB/MNT discounts) and leaves fractional `base_on_buy` fee dust below `stepSize` / `minNotional` unswept.
7. **Transient Local Liquidity Consumption**:
   `MarketState.consume_liquidity()` prevents phantom double-fills only until the next live WebSocket update overwrites the local book with exchange state.
8. **Reactive Rebalancing & In-Transit Drift**:
   Rebalancing triggers only after a balance check fails (missing that trade and starting a route failure cooldown), and coins locked in transit ignore price drift during settlement.

## 3. Unit Economics & Daily P&L Reality Check

Baseline assumes `$25.00` target trade size, `0.20%` round-trip VIP0 taker fees (`$0.0500`), `0.02%` min net spread (`>= 0.22%` gross before `1 bps` slippage buffer and `+/-3 bps` inventory skew), `8 bps` IOC cap, and `$5,500` total initial equity (`$2,000` USDT + `$3,500` crypto inventory across 42 `(pair, exchange)` slots):

### Per-Trade Outcomes (`$25.00` Notional)

- **Round-trip Taker Fees**: `-$0.0500` (`0.10%` buy + `0.10%` sell)
- **Threshold Win (`0.22%-0.23%` gross -> `0.02%-0.03%` net)**: `+$0.0050` to `+$0.0075`
- **Moderate Spike Win (`0.30%` gross -> `0.10%` net)**: `+$0.0250`
- **Evaporation Inside 8 bps IOC Band (`0.14%` gross -> `-0.06%` net)**: `-$0.0150`
- **Delayed One-Leg Unwind Loss**: `-$0.07` to `-$0.15` (erases ~10-30 threshold wins)
- **Rebalance Transfer Cost (Bybit flat override or 0.1% fallback)**: `-$0.30` to `-$4.00+`

### Daily P&L Projections (21 Configured Pairs)

| Market Regime | Expected Signals / Day | Expected Executed / Day | Gross Arb P&L | Net Arb P&L / Day (After Unwinds & Rebalances) |
| :--- | :--- | :--- | :--- | :--- |
| Calm / Sideways | 5 - 20 | 2 - 8 | `+$0.02` to `+$0.12` | `-$0.30` to `+$0.05` |
| Normal Volatility | 15 - 45 | 5 - 18 | `+$0.06` to `+$0.35` | `-$0.50` to `+$0.20` |
| High Volatility / News | 40 - 100+ | 12 - 35 | `+$0.20` to `+$1.20` | `-$0.80` to `+$0.60` |
| Rate-Limit Ceiling (`10/min`) | - | 14,400 | N/A | Unreachable on real Binance/Bybit spreads |

### Key Configuration Knobs

All parameters are defined in [config/config.yaml](../config/config.yaml) using quoted Decimal strings:
- **Sizing & Fees**: `$25.00` target notional, `0.10%` default taker fee per leg (`0.20%` round-trip), `base_on_buy` fee settlement.
- **Spread & Risk Gates**: `0.02%` min net spread, `$0.002` min profit, `1 bps` slippage buffer, `+/-3 bps` inventory skew, `1.1x` L2 depth cushion, `10/min` trade limit, and per-pair/same-quote/failure cooldowns (`5s` / `30s` / `30s`).
- **Execution Realism**: `live` latency mode (`5`-sample warm-up, `15`-sample window, `2000 ms` Keep-Alive probes), `limit_ioc` (`8 bps` tolerance), dynamic level-0 queue haircut (`0.75 -> 0.10`), delayed one-leg unwinds, and `25 bps` / `15 bps` Shadow REST fault injection.

### Key Takeaways

1. **Fee Wall (`0.20%` RT)**: Binance and Bybit are continuously arbitraged by VIP/market-maker desks paying `0.00%-0.04%` fees, so retail VIP0 spreads rarely clear `0.22%` outside brief bursts on mid-cap alts and memecoins.
2. **Latency & Queue Disadvantage**: Live host REST RTT, dynamic level-0 queue haircuts (`0.75 -> 0.10`), and delayed one-leg unwinds mean marginal `0.02%` wins (`+$0.005`) are easily wiped out by a single asymmetric unwind (`-$0.07` to `-$0.15`).
3. **Rebalance & Inventory Drag**: On `$25` trades with `~$83.33` seeded per `(pair, exchange)` slot, fixed withdrawal fees (`$0.30-$4.00`) and unhedged MTM variance across `$3,500` of spot altcoins dominate realized arbitrage P&L.
