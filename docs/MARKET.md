# Market Realism Simulation & Projections (`Crypto Arb Bot` v0.1 — Shadow Mode)

This document explains how artificial market realism is constructed in **Crypto Arb Bot**, catalogs every component added to simulate live CEX–CEX (Binance ↔ Bybit) spot execution, identifies what is still missing compared to live production trading, lists all active configuration constants, and provides realistic daily trade-volume and P&L projections under the current setup.

---

## 1. How Artificial Market Realism Works

In naive paper trading, an arbitrage bot detects a spread on top-of-book (BBO) quotes and instantaneously credits itself with 100% of the spread at zero slippage and zero latency. **Crypto Arb Bot** replaces that idealized model with a **hybrid live-plus-synthetic event-driven execution pipeline** running strictly in memory (`Decimal` precision throughout, zero blocking `sleep`, zero real API keys or order signing):

```mermaid
flowchart TD
    A["Live WS L2 Order Books\n(Binance depth20@100ms / Bybit orderbook.50)"] --> B["Feed Hygiene & Circuit Breaker\n(Crossed-book filter, RTT & liveness checks)"]
    C["Public REST Metadata Sync (60s)\n& REST RTT Probes (15s)"] --> D["Redis Telemetry & Rules Store\n(tick/lot/notional, wallet status, RTT)"]
    B --> E["MarketState\n(Live BBO + L2 OrderBookSnapshot)"]
    E --> F["ArbitrageStrategy\n(L2 VWAP + marginal worst_price >= min_spread_pct)"]
    F --> G["Pre-Trade Gates\n(Cooldowns, Feed Health, Wallet Transfers, RiskManager)"]
    G --> H["ExecutionScheduler\n(Non-blocking in-flight queue)"]
    D --> I["HybridLatencyModel\n(Live EWMA RTT/2 + Engine Overhead + Skewed Jitter)"]
    I --> H
    H -->|"Buy leg arrives at t + lat_buy\nSell leg arrives at t + lat_sell"| J["Arrival Market Capture\n(Actual L2 books & quotes at arrival time)"]
    J --> K["PaperExecutor\n(Exchange Rules, Shadow REST 429/400, LIMIT IOC 5 bps)"]
    K --> L["RealOrderBookFillModel\n(VWAP walk across live L2 depth)"]
    L --> M{"Asymmetric Fill?"}
    M -->|"Yes"| N["Market Unwind Excess Leg\n(Spread + extra taker fee)"]
    M -->|"No"| O["Dual-Wallet Settlement\n(base_on_buy fees, local liquidity consumption)"]
    N --> O
    O --> P["Delayed Auto-Rebalance\n(In-transit lock + network/fallback fee)"]
```

### End-to-End Execution Lifecycle
1. **Live L2 Market Data Ingestion**: The `ingestor` streams real Level-2 order books from Binance (`@depth20@100ms`) and Bybit (`orderbook.50`), rejecting crossed/locked books (`best_bid >= best_ask`), monitoring WebSocket health, and publishing live RTT telemetry every second.
2. **Depth-Aware Signal Detection**: `ArbitrageStrategy` walks the live L2 order books on both exchanges to compute the **VWAP** and **marginal (`worst_price`)** execution prices for the target `$25.00` notional, requiring both the VWAP net spread and marginal net spread (after `0.20%` round-trip taker fees) to meet `min_spread_pct` (`0.05%`).
3. **Pre-Trade Realism Gates**: Before an order is dispatched, the engine verifies:
   - No order is already in flight for the pair.
   - Cooldowns are clear (`TradeCooldownTracker`).
   - Both exchanges' WebSocket feeds are healthy and within the `1500 ms` RTT ceiling.
   - Both base (buy → sell) and quote (sell → buy) assets have open deposits/withdrawals and a shared active blockchain network (`ExchangeRulesRegistry`).
   - `RiskManager` spread, notional size, and sliding-window rate limits pass.
4. **In-Flight Latency Simulation (`ExecutionScheduler` + `HybridLatencyModel`)**: Instead of executing immediately, the signal enters a non-blocking in-flight queue. Each leg (`buy` and `sell`) independently samples a one-way arrival latency:
   $$\text{leg\_latency\_ms} = \left\lfloor \frac{\text{effective\_rtt\_ms}}{2} \right\rfloor + \text{order\_processing\_ms} + \text{jitter\_ms}$$
   Live quotes and L2 books continue streaming while the order is in flight. When each leg's arrival timestamp is reached, the scheduler snapshots the **actual market state at that moment**, naturally reproducing **spread evaporation**, **adverse selection**, and **inter-leg arrival skew**. Because `abort_if_unprofitable_on_arrival` is `false`, in-flight orders cannot be magically cancelled mid-flight.
5. **Exchange-Compliant Shadow Execution (`PaperExecutor`)**:
   - Computes `LIMIT IOC` price caps (`±5 bps` from submission prices) and quantizes quantities/prices to both exchanges' live `stepSize` and `tickSize`, validating `minQty`, `maxQty`, `minNotional`, and `TRADING` status.
   - Checks dual-exchange virtual wallet balances; if insufficient, initiates a delayed inter-exchange rebalance transfer (locking funds in transit) and defers the trade.
   - Runs `SimulatedRestOrderClient` to build real Binance (`POST /api/v3/order`) and Bybit (`POST /v5/order/create`) payloads, enforcing sliding-window HTTP 429 rate limits and HTTP 400 filter rejections.
   - Walks the arrival L2 order book via `RealOrderBookFillModel`, respecting the `LIMIT IOC` price cap.
   - If one leg fills more than the other (one-leg risk), immediately market-unwinds the excess exposure on the filled exchange (`unwind_one_leg: true`).
   - Deducts fees realistically (`base_on_buy`: buy fee taken in base coin, sell fee taken in USDT) and subtracts filled volume from local `MarketState` (`consume_liquidity`) so the same resting liquidity cannot be double-filled before the next market update.

---

## 2. Exactly What Was Added to Achieve Market Realism

| Category | Module / File | Implemented Realism Mechanism |
| :--- | :--- | :--- |
| **Live L2 Order Books** | `adapters/exchanges/binance.py`, `bybit.py`, `services/ingestor.py` | Upgraded from BBO (`@bookTicker` / `orderbook.1`) to live L2 depth (`@depth20@100ms` on Binance; `orderbook.50` on Bybit with snapshot + delta reconstruction and monotonic sequence `u` checks). Rejects crossed/locked books (`bid >= ask`). |
| **Feed Health & Circuit Breaker** | `binance.py`, `bybit.py`, `core/latency.py`, `services/engine.py` | Active WS RTT probing (5s Binance, 10s Bybit), 5s liveness/pong timeout, automatic reconnect on RTT > `1500 ms`, 1s telemetry heartbeat to Redis, and execution blocking whenever either feed is unhealthy or telemetry is stale (> `20 s`). Disabled artificial re-timestamping (`quote_refresh_interval_ms: 0`). |
| **Hybrid Live + Synthetic Latency** | `core/latency.py` (`HybridLatencyModel`) | Tracks EWMA (`alpha = 0.3`) of live WS RTT, feed delay, and public HTTP REST RTT (probed every 15s via `/api/v3/time` & `/v5/market/time`), falling back to configured baselines (`280 ms` RTT) if telemetry expires (`20 s` TTL). Adds exchange matching-engine overhead (`45 ms` Binance, `60 ms` Bybit) and right-skewed triangular jitter (observed 32-sample RTT spread floored at half fallback jitter) with a **5% tail-spike probability** (up to `2×` max jitter). |
| **Async In-Flight Order Pipeline** | `core/execution_pipeline.py` (`ExecutionScheduler`) | Non-blocking per-leg arrival scheduling (`buy_arrival_ms`, `sell_arrival_ms`), capturing independent arrival quotes and L2 books per exchange. Prevents overlapping in-flight orders on the same pair (`max_pending_orders = 32`). |
| **L2 VWAP & IOC Fill Simulation** | `core/market_impact.py` (`RealOrderBookFillModel`), `core/strategy.py` | Exact `Decimal` VWAP book-walking across live L2 levels for both signal evaluation (VWAP + marginal worst-level check) and execution. Enforces `LIMIT IOC` price bounds (`±5 bps` tolerance) so adverse price moves result in partial fills or zero-fill misses. |
| **Local Liquidity Consumption** | `core/market_state.py` (`consume_liquidity`) | Subtracts simulated filled volume from the local L2 book and BBO immediately after execution to prevent phantom double-fills on the same resting order before the next WS tick. |
| **One-Leg Risk & Market Unwind** | `adapters/execution/paper_executor.py` | When `buy_vol != sell_vol` (due to IOC price miss, thin depth, or single-leg REST rejection), automatically unwinds the excess position at market on the filled leg's exchange, absorbing real spread loss and an extra taker fee. |
| **Live Exchange Filters & Rules** | `core/exchange_rules.py`, `adapters/exchanges/rest_metadata.py` | Syncs live public REST symbol rules every 60s (`tickSize`, `stepSize`, `minQty`, `maxQty`, `minNotional`, `maxNotional`, trading status) from Binance `/api/v3/exchangeInfo` and Bybit `/v5/market/instruments-info`. Snaps both legs to the stricter common `stepSize`. |
| **Shadow REST Dispatch & Rate Limits** | `core/rest_simulator.py` (`SimulatedRestOrderClient`, `RestRateLimiter`) | Constructs exchange-accurate dry-run REST payloads (`POST /api/v3/order`, `POST /v5/order/create`), simulates HTTP 400 filter rejections, and enforces per-exchange sliding-window HTTP 429 rate limits (50/10s Binance, 100/5s Bybit). |
| **Wallet Transfer & Network Rules** | `core/exchange_rules.py`, `rest_metadata.py`, `paper_executor.py` | Polls live public deposit/withdrawal statuses (Binance `getNetworkCoinAll`, Bybit `query-allowed-list`), canonicalizes chain names (`ARBI`↔`ARBITRUM`, `BEP20`↔`BSC`, `ERC20`↔`ETH`, etc.), selects the cheapest common active chain, and blocks trading on pairs with suspended transfers. |
| **Realistic Fees & Delayed Rebalancing** | `paper_executor.py`, `adapters/storage/sqlite_repo.py` | Implements `base_on_buy` fee currency mechanics (buy fee deducted from base asset, sell fee in USDT). Tracks separate Binance/Bybit virtual wallets and models delayed in-transit rebalancing (`max(300s, 90s + min_confirm * block_time_ms)`) with flat network withdrawal fees (or `0.1%` fallback) persisted to SQLite (`rebalance_fees`) and deducted from cumulative net P&L. |
| **Anti-Storm Cooldowns** | `services/engine.py` (`TradeCooldownTracker`) | Suppresses duplicate-quote trade storms via `pair_cooldown_ms` (5s), `same_quote_cooldown_ms` (30s if either leg's price is unchanged), and `failure_cooldown_ms` (30s per failing route). |

---

## 3. What Is Still Missing (Realism Gaps vs. Live Production)

Despite the extensive simulation layer, several real-world microstructure and operational effects are **not** yet modeled:

1. **Queue Competition & Race-Condition Fill Probability (Adverse Selection)**:
   - The simulator assumes that any liquidity still visible on the L2 snapshot at `arrival_ms` is 100% fillable by our bot. In reality, co-located HFT/arbitrage participants (with `<5–20 ms` RTT vs. our `~205–280 ms`) compete for the exact same levels; many fills that appear available at arrival would already be swept by faster orders in flight.
2. **Instantaneous One-Leg Unwind (Missing Second-Leg Latency)**:
   - When `unwind_one_leg` triggers, the unwind market order executes against the *same* arrival order book snapshot (`buy_book`/`sell_book`) with zero additional flight time. In production, detecting a partial/missed leg and sending a market unwind incurs another full round-trip (`~200+ ms`), during which the market typically moves further against the trapped inventory.
3. **Binance Snapshot Cadence vs. Tick-by-Tick Diff Book**:
   - Binance uses `@depth20@100ms` (100ms periodic snapshots) rather than local order book reconstruction from tick-by-tick diff-depth streams (`@depth@100ms` + REST snapshot) combined with `@bookTicker`. Intra-100ms micro-sweeps and price flickers are invisible.
4. **Incomplete Public Bybit Withdrawal Metadata**:
   - Bybit's public `/v5/asset/deposit/query-allowed-list` does not expose withdrawal switches, flat `withdraw_fee`, or `min_withdraw`. The simulator therefore assumes `withdraw_enabled == deposit_enabled` (`assume_withdraw_matches_deposit_when_unknown: true`) and falls back to `rebalance_fee_pct: 0.001` (`0.1%`) instead of real flat on-chain withdrawal fees (which can be `$0.50–$5.00+` per transfer and heavily penalize small rebalances).
5. **No Mark-to-Market (MTM) Inventory Risk or Hedging Costs**:
   - Holding `$250` of each traded base coin on both exchanges (`$500`/pair, up to `$10,500` across 21 pairs) creates substantial directional crypto exposure. A `5%` altcoin drop causes a `-$525` MTM inventory drawdown—dwarfing weeks of spot arbitrage profit. Current P&L tracks only realized spread, trading fees, and rebalance fees, excluding MTM inventory P&L or perpetual-futures hedging/funding costs.
6. **No Real Private Order Lifecycle or Network Fault Injection**:
   - No authenticated WebSocket user-data stream (`NEW → PARTIALLY_FILLED → FILLED/EXPIRED/CANCELED`), no TCP/TLS handshake overhead, no HTTP 5xx/timeout errors, and no "unknown order state" reconciliation delays.
7. **Dust Accumulation & Fee Tier Simplifications**:
   - Assumes flat VIP0 `0.10%` taker fees on both exchanges (no BNB/MNT fee discount or volume-based VIP tiers). Under `base_on_buy`, fractional base-asset fee deductions leave un-tradable dust below `stepSize` / `minNotional` that is not actively swept.
8. **No Clock-Skew (NTP / Exchange Server Time) Calibration**:
   - Freshness checks (`max_quote_age_ms`) and feed-delay metrics compare local system time directly against exchange timestamps without dynamic server-time offset estimation.
9. **Transient Local Liquidity Consumption**:
   - `MarketState.consume_liquidity()` only persists until the next WebSocket update (~100ms later), which overwrites the local book with the real exchange state (where our paper fill never occurred).
10. **Reactive (Not Proactive) Rebalancing & In-Transit Price Drift**:
    - Rebalancing only fires when a trade fails a pre-flight balance check (missing that trade and triggering a 30s route failure cooldown), and coins locked in 5-minute transit do not account for adverse price drift during transfer.
11. **Infrastructure, Margin Borrow, and Tax Overhead**:
    - Excludes VPS/co-location costs, margin borrowing interest (if avoiding spot inventory), and per-trade tax/accounting drag.

---

## 4. Currently Active Constants (`config/config.yaml` & Code Defaults)

### 4.1. Capital, Sizing & Fees
| Parameter | Current Value | Scope / Effective Meaning |
| :--- | :--- | :--- |
| `mode` | `"shadow"` | Strictly paper trading; zero real orders or API keys. |
| `exchanges` | `["binance", "bybit"]` | 2 spot exchanges. |
| `pairs` | `21` USDT pairs | 6 core (`SOL`, `LINK`, `ARB`, `RUNE`, `ZEN`, `UNI`), 7 L1/L2 (`BNB`, `TRX`, `APT`, `DOT`, `ATOM`, `SEI`, `STX`), 5 DeFi/AI (`AAVE`, `PENDLE`, `RENDER`, `GALA`, `JASMY`), 3 memecoins (`FLOKI`, `BONK`, `PEPE`). |
| `paper.initial_usdt_balance` | **`1000.0` USDT** | Per exchange (`2,000.0 USDT` total cash across Binance + Bybit). |
| `paper.initial_crypto_value_usdt` | **`250.0` USDT** | Per base asset per exchange, initialized lazily on first trade (`500.0 USDT` per active pair; up to **`10,500.0 USDT`** crypto inventory if all 21 pairs trade → **`12,500.0 USDT`** theoretical peak capital). |
| `paper.initial_crypto_balance` | `"0"` | Overridden by `initial_crypto_value_usdt`. |
| `risk.default_trade_size_usdt` | **`25.0` USDT** | Target notional per arbitrage trade (both buy and sell legs). |
| `fees.default_taker_fee` *(code default)* | **`0.001` (0.10%)** | Per leg on both Binance and Bybit (**`0.20%` round-trip** = `$0.05` fee per `$25` trade). |
| `risk.min_spread_pct` | **`0.05`%** | Minimum **net** spread after fees → requires **`>= 0.25%` (25 bps) gross spread** to trigger. |
| `simulation.fee_currency_mode` | `"base_on_buy"` | Buy taker fee deducted from base coin; sell taker fee deducted from USDT. |

### 4.2. Risk, Rate Limits & Cooldowns
| Parameter | Current Value | Purpose |
| :--- | :--- | :--- |
| `risk.max_quote_age_ms` | `2000` ms | Max allowed quote and L2 order book staleness (2s). |
| `risk.max_trades_per_min` | `10` | Sliding 60s trade limit (hard ceiling: 14,400 trades/day). |
| `risk.pair_cooldown_ms` | `5000` ms | 5s cooldown per pair after a successful trade. |
| `risk.same_quote_cooldown_ms` | `30000` ms | 30s suppression if same route and either buy or sell price is unchanged. |
| `risk.failure_cooldown_ms` | `30000` ms | 30s suppression per `(pair, buy_ex, sell_ex)` after any failure/block. |
| `risk.enforce_wallet_transfer_checks` | `true` | Blocks trading when asset deposits/withdrawals are suspended. |

### 4.3. Rebalancing Constants
| Parameter | Current Value | Purpose |
| :--- | :--- | :--- |
| `paper.auto_rebalance` | `true` | Automatically transfers deficit assets between Binance and Bybit. |
| `paper.rebalance_delay_ms` | `300000` ms (5 min) | Minimum/fallback in-transit transfer lock duration. |
| `paper.rebalance_fee_pct` | `0.001` (0.10%) | Fallback transfer fee when flat on-chain `withdraw_fee` is unavailable. |
| `simulation.withdraw_processing_ms` | `90000` ms (90s) | Base exchange withdrawal processing time added to `min_confirm × block_time_ms`. |
| `simulation.block_on_suspended_transfers` | `true` | Blocks rebalancing & trading if wallet transfers are closed. |
| `simulation.require_open_transfers` | `true` | Requires open deposit/withdraw path on both legs before execution. |
| `simulation.assume_withdraw_matches_deposit_when_unknown` | `true` | Infers Bybit withdrawal status from public deposit status. |

### 4.4. Latency, Order Book & REST Simulation Constants
| Parameter | Current Value | Purpose |
| :--- | :--- | :--- |
| `simulation.enabled` | `true` | Enables latency scheduler, L2 fill model, rules, and REST simulator. |
| `simulation.use_l2_orderbook` | `true` | Uses `RealOrderBookFillModel` on live L2 depth (Binance 20 lvls @ 100ms, Bybit 50 lvls). |
| `simulation.order_type` | `"limit_ioc"` | Immediate-Or-Cancel limit orders on both legs. |
| `simulation.ioc_slippage_bps` | `"5"` (0.05%) | Max adverse price tolerance from submission price (`buy × 1.0005`, `sell × 0.9995`). |
| `simulation.unwind_one_leg` | `true` | Market-unwinds excess exposure on asymmetric fills. |
| `simulation.abort_if_unprofitable_on_arrival` | `false` | Dispatched orders cannot be cancelled mid-flight. |
| `simulation.max_ws_rtt_ms` | `1500` ms | WS circuit breaker & execution gate RTT ceiling. |
| `simulation.require_healthy_feeds` | `true` | Blocks execution if either exchange WS is unhealthy/stale. |
| `simulation.quote_refresh_interval_ms` | `0` | Disables synthetic re-timestamping of standing quotes. |
| `simulation.telemetry_sync_interval_ms` | `1000` ms | Engine telemetry/rules poll interval from Redis. |
| `simulation.telemetry_ttl_ms` | `20000` ms | Live telemetry expiry window (20s) before fallback to baseline profile. |
| `simulation.rest_metadata_sync` | `true` | Public REST rules/wallet sync (`60 s`) and RTT probes (`15 s`). |
| `simulation.rest_simulation_enabled` | `true` | Dry-run REST payload validation & HTTP 429 rate limiting. |
| `simulation.book_level_step_bps` / `partial_fill_only` / `max_depth_multiplier` | `"10"` / `true` / `"3"` | Fallback parameters for `DepthAwareSlippageFillModel` (**inactive** while `use_l2_orderbook: true`). |
| **Binance Profile** | RTT `280 ms`, feed `60 ms`, proc `45 ms`, jitter `40 ms` | Expected one-way baseline flight: **`~205 ms`** (spikes up to ~265 ms). REST limit: **50 orders / 10s**. |
| **Bybit Profile** | RTT `280 ms`, feed `60 ms`, proc `60 ms`, jitter `40 ms` | Expected one-way baseline flight: **`~220 ms`** (spikes up to ~280 ms). REST limit: **100 orders / 5s**. |
| **Internal Code Constants** | `EWMA α = 0.3`, `tail spike = 5%`, `max_pending = 32` | `HybridLatencyModel` (32-sample jitter window), `ExecutionScheduler`, `RedisBus` (`maxlen ~10000`). |

---

## 5. Expected Trades per Day & Profit Projections

> **Baseline Note**: `data/trades.db` currently contains `0` recorded trades (fresh/reset database). The estimates below are derived analytically from the active configuration constants (`$25` trade size, `0.20%` round-trip VIP0 taker fees, `>= 0.25%` gross spread threshold, `~205–220 ms` baseline leg latency, `5 bps` IOC cap) and observed Binance ↔ Bybit spot market microstructure across the 21 configured pairs.

### 5.1. Unit Economics per `$25.00` Trade
- **Round-trip Taker Fees**: `$25.00 × 0.20% = $0.0500`
- **Winning Trade at Threshold (`0.25%` gross → `0.05%` net)**: **`+$0.0125`** (~1.25 cents)
- **Winning Trade on Strong Spike (`0.35%` gross → `0.15%` net)**: **`+$0.0375`** (~3.75 cents)
- **Spread Evaporation Inside IOC Band (`0.15%` gross → `-0.05%` net)**: **`-$0.0125`**
- **One-Leg Unwind Loss** (missed 5 bps IOC on one leg + unwind spread + 2nd taker fee): **`-$0.06` to `-$0.10`** (erases ~5–8 minimum-threshold wins)
- **Rebalance Transfer Cost** (`$250` transfer at `0.1%` fallback or flat network fee): **`-$0.25` to `-$2.00`** (erases ~20–160 minimum-threshold wins)

### 5.2. Projected Daily Activity & Net P&L

| Market Regime | Expected Signals / Day | Expected Executed Trades / Day | Gross Arb P&L (Before Unwinds & Rebalances) | Estimated Net P&L / Day (After Unwinds & Rebalance Fees) |
| :--- | :--- | :--- | :--- | :--- |
| **Calm / Sideways Market** | 2 – 10 *(mostly memecoins & thin alts; majors ~0)* | **1 – 5** | `+$0.02` to `+$0.15` | **`-$0.20` to `+$0.10`** |
| **Normal / Moderate Volatility** | 8 – 25 | **3 – 12** | `+$0.08` to `+$0.40` | **`-$0.30` to `+$0.25`** |
| **High Volatility / News / Crash** | 20 – 60+ | **8 – 25** *(throttled by IOC misses, cooldowns & 5m rebalance locks)* | `+$0.25` to `+$1.50` | **`-$0.50` to `+$0.80`** |
| **Architectural Rate-Limit Ceiling** | — | `14,400` *(10/min × 1440 min)* | N/A | Unreachable under real Binance/Bybit spreads |

### 5.3. Key Structural Takeaways
1. **Fee Wall (`0.20%` RT)**: Because Binance and Bybit are among the two most liquid CEXs globally and are continuously arbitraged by VIP/market-maker bots paying `0.00%–0.04%` fees, gross spreads rarely exceed `0.25%` outside brief volatility bursts on mid-cap alts and memecoins (`FLOKI`, `BONK`, `PEPE`, `ZEN`, `JASMY`, `GALA`, `RUNE`).
2. **Latency Disadvantage (`~205–280 ms` vs. `<10 ms`)**: A ~210 ms one-way flight time causes a high fraction of detected `>= 0.25%` spreads to evaporate before arrival, triggering either zero-fill IOC misses (safe) or one-leg unwinds (costly).
3. **Capital & Trade-Size Scaling**: At `$25` per trade, each win generates only `~$0.01–$0.04`, making fixed on-chain withdrawal fees (`$0.25–$2.00`) disproportionately expensive. Real profitability in CEX–CEX spot arbitrage typically requires **lower fee tiers** (VIP/maker rebates), **lower latency** (co-location near Tokyo/Singapore AWS regions), **larger trade sizes** (scaled to actual L2 depth), and **delta-neutral inventory hedging** to neutralize directional exposure on the held spot coins.
