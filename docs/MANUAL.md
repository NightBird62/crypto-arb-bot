# Operations Manual — Crypto Arb Bot (v0.1 Shadow Mode)

Complete technical and operational documentation for **Crypto Arb Bot** — a cross-exchange CEX–CEX arbitrage bot (Binance ↔ Bybit) operating in **Shadow Mode (Paper Trading)** on rootless Podman containers.

---

## Table of Contents

1. [Introduction & System Architecture](#1-introduction--system-architecture)
2. [Application Lifecycle & Podman Orchestration](#2-application-lifecycle--podman-orchestration)
3. [Live Monitoring & Diagnostics](#3-live-monitoring--diagnostics)
4. [SQLite Database & Trade Analytics](#4-sqlite-database--trade-analytics)
5. [Configuration Guide (`config/config.yaml`)](#5-configuration-guide-configconfigyaml)
6. [Troubleshooting](#6-troubleshooting)
7. [Developer Tools & Testing](#7-developer-tools--testing)

---

## 1. Introduction & System Architecture

### 1.1. Hexagonal Architecture & Event-Driven Pipeline

The system is designed around **Hexagonal Architecture (Ports and Adapters)** combined with an **Event-Driven** pipeline. Domain logic in `src/arb_bot/core/` has no dependencies on specific networking or database libraries — it communicates exclusively through abstract ports defined in `src/arb_bot/core/interfaces.py` (`ExchangeFeed`, `MessageBus`, `ExecutionEngine`, `TradeRepository`) and immutable domain models in `src/arb_bot/core/models.py` (`Quote`, `TradeSignal`, `ExecutionResult`, `OrderBookSnapshot`).

```mermaid
flowchart LR
    subgraph Exchanges["CEX Exchanges (Public WS)"]
        BIN["Binance Spot\n@bookTicker"]
        BYB["Bybit v5 Spot\norderbook.1"]
    end

    subgraph Ingestor["Service: ingestor"]
        BF["BinanceFeed\n(ExchangeFeed)"]
        YF["BybitFeed\n(ExchangeFeed)"]
    end

    subgraph Bus["Service: redis (arb_internal)"]
        RS[("Redis Streams\nmarket:quotes\nmaxlen ~10000")]
    end

    subgraph Engine["Service: engine (arb_internal)"]
        MS["MarketState\n(symbol -> exchange -> Quote)"]
        ST["ArbitrageStrategy\n(gross/net spread)"]
        RM["RiskManager\n(thresholds, sizing, rate limit)"]
        PE["PaperExecutor\n(in-memory virtual wallets)"]
    end

    subgraph Storage["Volume ./data"]
        DB[("SQLite WAL\ndata/trades.db")]
    end

    BIN --> BF
    BYB --> YF
    BF -->|"XADD (JSON/str)"| RS
    YF -->|"XADD (JSON/str)"| RS
    RS -->|"XREAD"| MS
    MS --> ST
    ST -->|"TradeSignal"| RM
    RM -->|"Validation OK"| PE
    PE -->|"ExecutionResult"| DB
```

The data pipeline consists of five clearly separated stages:

1. **Ingestor (`src/arb_bot/services/ingestor.py`)**
   - Maintains persistent asynchronous WebSocket connections to public market data streams:
     - `BinanceFeed` (`wss://stream.binance.com:9443/ws`) — L2 `@depth20@100ms` stream (when `simulation.use_l2_orderbook: true`) or `@bookTicker`.
     - `BybitFeed` (`wss://stream.bybit.com/v5/public/spot`) — `orderbook.50.<SYMBOL>` (L2) or `orderbook.1.<SYMBOL>` topic with application-level `ping`/`pong` every 10s, a hard `pong` timeout (5s), initial `snapshot` validation, and monotonic sequence `u` enforcement.
   - Both connectors reject crossed/locked order books (`best_bid >= best_ask`), implement an **active WebSocket circuit breaker** (automatic disconnect and clean reconnect when `simulation.max_ws_rtt_ms` is exceeded, on ping timeout, or on socket silence), stamp incoming frames with local reception time **without artificially refreshing stagnant quotes** (`quote_refresh_interval_ms: 0` by default), and publish a feed health heartbeat (`healthy`, `network_rtt_ms`, `rest_rtt_ms`) to Redis every 1s.
2. **Event Bus (`src/arb_bot/adapters/bus/redis_bus.py`)**
   - `RedisBus` publishes normalized quotes (along with optional L2 `OrderBookSnapshot` data) to the `market:quotes` Redis Stream via `XADD` with an approximate length cap (`maxlen=10000`, `approximate=True`), while storing health/RTT telemetry, exchange rules, and wallet statuses in dedicated Redis hashes.
   - On startup, `engine` fetches the latest market events per `(symbol, exchange)` via `fetch_latest_market_events()` (`XREVRANGE`), populates `MarketState`, and resumes `XREAD` from the latest stream ID (`count=100`, `block=1000 ms`).
3. **Decision Engine (`src/arb_bot/services/engine.py`)**
   - **`MarketState` (`core/market_state.py`)**: stores the latest quotes and L2 order books in a `symbol -> exchange -> Quote / OrderBookSnapshot` structure, checks actual freshness against wall-clock time (`is_quote_fresh`), and locally consumes traded liquidity (`consume_liquidity`) immediately after virtual execution.
   - **`ArbitrageStrategy` (`core/strategy.py`)**: evaluates both directions (`binance -> bybit` and `bybit -> binance`) for each pair using L2 depth (VWAP and marginal `worst_price`), computing:
     - gross spread: `(bid_B - ask_A) / ask_A`,
     - net spread: `gross_spread - (taker_fee_A + taker_fee_B)`,
     - net spread percentage: `net_spread * 100`.
     If the result exceeds `min_spread_pct`, the best `TradeSignal` is emitted.
   - **Health, Cooldown & Risk Gates (`HybridLatencyModel`, `TradeCooldownTracker`, `RiskManager`)**: before admitting a signal and again upon simulated order arrival (`ExecutionScheduler`), the engine verifies WebSocket health and RTT limits on both exchanges (`require_healthy_feeds`), guards against unchanged standing quotes within `same_quote_cooldown_ms`, checks wallet transfer status, and enforces `RiskManager` limits (`min_spread_pct`, `trade_size_usdt`, sliding 60s `max_trades_per_min` window).
4. **Execution (`src/arb_bot/adapters/execution/paper_executor.py`)**
   - `PaperExecutor` simulates an atomic buy on `buy_exchange` and sell on `sell_exchange` against virtual wallets kept strictly in RAM (defaulting to `1000 USDT` and `1000` units of each base asset per exchange).
   - Computes volume as `trade_size_usdt / buy_price` quantized to `0.00000001` (`ROUND_DOWN`), deducts two-sided taker fees, and updates virtual balances.
5. **Persistence (`src/arb_bot/adapters/storage/sqlite_repo.py`)**
   - `SqliteRepository` asynchronously (`aiosqlite`) persists each `ExecutionResult` to `data/trades.db` in **WAL** mode (`PRAGMA journal_mode=WAL`), ensuring non-blocking `asyncio` execution and safe concurrent reads.
   - During `engine` shutdown, any in-flight trade persistence is protected by `asyncio.shield` to guarantee SQLite writes complete before closing the connection.

### 1.2. Financial Precision Discipline (`decimal.Decimal`)

Binary floating-point (`float`) is strictly prohibited across the entire system for any financial value (prices, volumes, spreads, fees, PnL). IEEE 754 representation introduces rounding artifacts (e.g., `0.1 + 0.2 != 0.3`) that are unacceptable in arbitrage accounting.

Precision safeguards operate across all layers:

| Layer | Precision Safeguard |
| :--- | :--- |
| **Domain Models (`core/models.py`)** | `to_strict_decimal` rejects `float`, `bool`, `NaN`, and `Infinity` at construction time (`ModelValidationError`). All models are immutable (`frozen=True, slots=True`). |
| **Configuration (`config/config.yaml`)** | All decimal parameters are quoted as strings (e.g., `"0.05"`, `"50.0"`) so PyYAML never parses them as `float`. Config validation strictly rejects `float` values. |
| **JSON Serialization (Redis Streams)** | `RedisBus.serialize_quote()` explicitly encodes all `Decimal` fields as strings (`str(quote.bid_price)`, etc.), and `deserialize_quote()` restores exact values via strict `Decimal` validation. |
| **Database (`data/trades.db`)** | All price, volume, fee, and PnL columns in `trades` use `TEXT` (written via `str(Decimal)`, read via `Decimal(str(val))`), eliminating SQLite `REAL` (`float64`) conversion. |
| **Static Audit (`tests/test_code_standards.py`)** | Automated AST and token scanners fail CI if any `float(...)` call or floating-point literal appears in `src/arb_bot/core/`. |

### 1.3. Paper Trading Mode (Shadow Mode)

Version **v0.1** runs exclusively in **Shadow Mode**:

- **Live market data**: the bot connects to production public WebSocket feeds on Binance and Bybit, processing real quotes and measuring real network latency and arbitrage spreads.
- **Zero capital risk**: no API keys, no cryptographic request signing (HMAC/Ed25519), and no private exchange REST calls. All trades settle exclusively against virtual capital inside `PaperExecutor`.
- **Defense in Depth**:
  - **Code level**: `AppConfig` rejects startup with `ConfigValidationError` if `mode` in `config/config.yaml` is anything other than `"shadow"`.
  - **Container network level (`docker-compose.yml`)**: `engine` and `redis` attach only to the isolated internal network `arb_internal` (`internal: true`) with zero internet routing. Only `ingestor` has external egress (`arb_egress`) to consume public read-only market streams.

---

## 2. Application Lifecycle & Podman Orchestration

The application stack consists of three containers defined in `docker-compose.yml`:
- `crypto-arb-bot_redis_1` — Redis 7 event bus (Alpine, no disk persistence: `--save "" --appendonly no`, `user: "999:999"`),
- `crypto-arb-bot_ingestor_1` — WebSocket connectors (`USER 10001:10001`),
- `crypto-arb-bot_engine_1` — Arbitrage engine and SQLite persistence (`USER 10001:10001`).

All containers are hardened for **rootless Podman**: `cap_drop: ALL`, `security_opt: [no-new-privileges:true]`, and relative bind mounts with SELinux labels (`:ro,Z` for config and `:Z` for data).

### 2.1. Starting the Stack

```bash
podman-compose --in-pod false up -d
```

> **Why is `--in-pod false` critical in rootless Podman?**
> By default, `podman-compose` may try to place all project services into a single shared Pod. Because Podman shares the user namespace (`userns`) across the entire Pod, a conflict arises when `ingestor` and `engine` require `userns_mode: "keep-id:uid=10001,gid=10001"` while `redis` uses standard `user: "999:999"`. Passing `--in-pod false` runs each service as an independent container on Compose networks without a shared Pod, preventing `keep-id` user-namespace conflicts.

### 2.2. Checking Container Status

```bash
podman ps
```

Inspect all containers including stopped ones:

```bash
podman ps -a
```

In a healthy deployment, all three containers show status `Up` and `crypto-arb-bot_redis_1` reports `(healthy)` (via `redis-cli ping` every 5s). `ingestor` and `engine` wait for Redis `service_healthy` before starting.

### 2.3. Pausing and Resuming (`stop` / `start`)

Temporarily stop processing without removing containers or networks:

```bash
podman-compose --in-pod false stop
```

Resume stopped containers:

```bash
podman-compose --in-pod false start
```

### 2.4. Clean Shutdown and Removal (`down`)

Stop the application and remove containers and Compose networks (`config/config.yaml` and `data/trades.db` on the host remain untouched):

```bash
podman-compose --in-pod false down
```

### 2.5. Reloading After Configuration Changes (`restart`)

`config/config.yaml` is mounted read-only (`./config:/app/config:ro,Z`) and read at process startup (and via `SIGHUP` in `engine`).

- After updating risk (`risk.*`) or fee (`fees.*`) parameters, restart the engine:

```bash
podman restart crypto-arb-bot_engine_1
```

- After updating `pairs` or `exchanges`, restart both application services:

```bash
podman restart crypto-arb-bot_ingestor_1 crypto-arb-bot_engine_1
```

---

## 3. Live Monitoring & Diagnostics

### 3.1. Viewing Application Logs (`loguru`)

Logs stream unbuffered to `stdout`/`stderr` (`PYTHONUNBUFFERED=1`). Always use `--tail` for live inspection:

```bash
# Engine logs (signals, RiskManager decisions, PaperExecutor executions)
podman logs --tail 50 -f crypto-arb-bot_engine_1

# Ingestor logs (WebSocket connections, subscriptions, reconnects)
podman logs --tail 50 -f crypto-arb-bot_ingestor_1
```

> **Note — Podman vs. Docker (`--tail` vs. `-n`):**
> In Docker, `-n 50` is an alias for `--tail 50`. In Podman, `-n` means **`--names`** (display container names instead of IDs), **not** line count. Always pass `--tail <count>` in Podman.

Key `engine` log events:
- `Bootstrapped MarketState with ... fresh quotes from Redis` — initial market state warm-up on startup.
- `Engine started (Shadow Mode) | ...` — active startup configuration summary.
- `TradeSignal detected | pair=... | route=... | spread_net_pct=...%` — arbitrage opportunity found by `ArbitrageStrategy`.
- `TradeSignal blocked (exchange feed unhealthy/stale)` / `In-flight TradeSignal aborted (...)` — WebSocket health/RTT circuit breaker or stale arrival quote rejection.
- `Signal rejected (...)` — rejection by `RiskManager` (e.g., rate limit or insufficient spread).
- `Paper trade executed & saved | id=... | net_pnl_usdt=...` and `Cumulative net profit | total_net_pnl_usdt=...` — virtual execution persisted to SQLite with updated cumulative PnL.

### 3.2. Inspecting the Redis Streams Event Bus

#### Checking Stream Depth (`XLEN`)

```bash
podman exec -it crypto-arb-bot_redis_1 redis-cli XLEN market:quotes
```

`RedisBus` trims `market:quotes` with `maxlen=10000` (`approximate=True`). In a running system:
- counts growing from `0` toward `~10000` confirm active publishing from `ingestor`,
- `0` indicates no quotes are arriving from `ingestor` (check `crypto-arb-bot_ingestor_1` logs and network connectivity).

#### Reading the Latest Quote (`XREVRANGE`)

```bash
podman exec -it crypto-arb-bot_redis_1 redis-cli XREVRANGE market:quotes + - COUNT 1
```

Sample output includes the Redis stream entry ID (`<timestamp_ms>-<seq>`) and the `quote` JSON payload where all prices and volumes are encoded as strings:

```text
1) 1) "1764602100123-0"
   2) 1) "quote"
      2) "{\"exchange\": \"binance\", \"symbol\": \"SOL/USDT\", \"bid_price\": \"142.51000000\", \"bid_volume\": \"18.40000000\", \"ask_price\": \"142.52000000\", \"ask_volume\": \"12.10000000\", \"timestamp_ms\": 1764602100118}"
```

Comparing `timestamp_ms` inside the JSON payload against current Unix epoch milliseconds immediately reveals ingestor latency.

#### Additional Stream Diagnostics

```bash
# Stream metadata (first/last entry, total length)
podman exec -it crypto-arb-bot_redis_1 redis-cli XINFO STREAM market:quotes

# Quick Redis connectivity check
podman exec -it crypto-arb-bot_redis_1 redis-cli PING
```

### 3.3. Live Market & Wallet Inspector (`inspect-pair` / `monitor`)

`arb_bot.services.admin` provides a non-blocking CLI inspector showing live quotes, gross/net `decimal.Decimal` spreads, and deposit/withdrawal status for any pair without interrupting the running engine.

#### Running Inside the Podman Stack (reading from Redis)

```bash
podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin inspect-pair RUNE/USDT
podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin inspect-pair SOL/USDT --watch --interval 2
```

#### Running Directly from Host (public exchange REST APIs)

```bash
uv run python -m arb_bot.services.admin inspect-pair RUNE/USDT --live-rest
uv run python -m arb_bot.services.admin monitor SOL/USDT --live-rest --watch
```

Available options for `inspect-pair` (alias `monitor`):
- `--live-rest` — queries public REST endpoints directly (`PublicExchangeRestClient`) instead of reading cached Redis state (also activates automatically as fallback if Redis is unreachable from host).
- `--watch` / `--interval <seconds>` — periodic terminal refresh (default `2s`).
- `--redis-url <url>` — override the Redis URL from `config/config.yaml`.

The inspector renders four sections:
1. **Market Quotes (Top of Book)** — `Bid (Sell)`, `Ask (Buy)`, timestamp, and quote age in `ms` for Binance and Bybit.
2. **Arbitrage Spreads (Decimal)** — exact `decimal.Decimal` gross spread, total taker fees, and net spread for both routes (`binance->bybit` and `bybit->binance`).
3. **Wallet & Transfer Status** — `Deposit` and `Withdraw` status (`Active` / `Suspended`) for the base asset, verification timestamp, and data source (`RedisBus` / `PublicExchangeRestClient`).
4. **Route Execution Eligibility** — shows whether each route is `ALLOWED (transfers open)` or `BLOCKED` with reason.

---

## 4. SQLite Database & Trade Analytics

### 4.1. `trades` Table Schema (`data/trades.db`)

All simulated trades are persisted to `data/trades.db` in **WAL** (`Write-Ahead Logging`) mode so analytical `SELECT` queries can run concurrently alongside the `engine` container.

Table definition from `src/arb_bot/adapters/storage/sqlite_repo.py`:

```sql
CREATE TABLE IF NOT EXISTS trades (
    id TEXT PRIMARY KEY,
    timestamp_ms INTEGER NOT NULL,
    pair TEXT NOT NULL,
    buy_exchange TEXT NOT NULL,
    sell_exchange TEXT NOT NULL,
    buy_price TEXT NOT NULL,
    sell_price TEXT NOT NULL,
    volume TEXT NOT NULL,
    net_pnl_usdt TEXT NOT NULL,
    fees_total_usdt TEXT NOT NULL,
    success INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'full_arbitrage',
    error_code TEXT,
    error_message TEXT
);
```

> **Why are financial columns typed as `TEXT`?**
> SQLite has no native fixed-point `DECIMAL` type — `REAL` is a 64-bit binary `float`. Storing values as `TEXT` guarantees lossless persistence of exact `decimal.Decimal` figures. For the same reason, **do not** use SQL `SUM(net_pnl_usdt)` for exact accounting (SQLite implicitly converts `TEXT` to `REAL`); aggregate values in Python with `Decimal` (Section 4.3).

### 4.2. Ready-to-Use `sqlite3` Queries

#### Total Recorded Orders (by status)

```bash
sqlite3 data/trades.db "SELECT COUNT(*) AS total, SUM(CASE WHEN success = 1 THEN 1 ELSE 0 END) AS succeeded, SUM(CASE WHEN success = 0 THEN 1 ELSE 0 END) AS failed FROM trades;"
```

#### Order Counts by Pair and Direction

```bash
sqlite3 -header -column data/trades.db "
SELECT
    pair,
    buy_exchange || ' -> ' || sell_exchange AS route,
    COUNT(*) AS trades_count
FROM trades
WHERE success = 1
GROUP BY pair, buy_exchange, sell_exchange
ORDER BY trades_count DESC;
"
```

#### Successful Trades Only (`WHERE success = 1`)

```bash
sqlite3 -header -column data/trades.db "
SELECT
    datetime(timestamp_ms / 1000, 'unixepoch', 'localtime') AS executed_at,
    pair,
    buy_exchange || ' -> ' || sell_exchange AS route,
    buy_price,
    sell_price,
    volume,
    fees_total_usdt,
    net_pnl_usdt
FROM trades
WHERE success = 1
ORDER BY timestamp_ms DESC, rowid DESC
LIMIT 20;
"
```

#### Last 20 Execution Attempts with Readable Status

```bash
sqlite3 -header -column data/trades.db "
SELECT
    datetime(timestamp_ms / 1000, 'unixepoch', 'localtime') AS executed_at,
    pair,
    buy_exchange || ' -> ' || sell_exchange AS route,
    buy_price,
    sell_price,
    volume,
    fees_total_usdt,
    net_pnl_usdt,
    status,
    error_message
FROM trades
ORDER BY timestamp_ms DESC, rowid DESC
LIMIT 20;
"
```

*(Omit `'localtime'` in `datetime(...)` to display timestamps in UTC.)*

### 4.3. Exact Python `Decimal` PnL & Fee Aggregation

```bash
uv run python -c "import sqlite3; from decimal import Decimal; conn = sqlite3.connect('data/trades.db'); rows = conn.execute('SELECT net_pnl_usdt, fees_total_usdt FROM trades WHERE success = 1').fetchall(); pnl = sum((Decimal(r[0]) for r in rows), Decimal('0')); fees = sum((Decimal(r[1]) for r in rows), Decimal('0')); print(f'Trades: {len(rows)} | Net PnL: {pnl:.8f} USDT | Total Fees: {fees:.8f} USDT')"
```

Sample output:

```text
Trades: 14 | Net PnL: 0.42815023 USDT | Total Fees: 1.40085630 USDT
```

### 4.4. On-Demand Profit Report & Full Program Reset (`arb_bot.services.admin`)

`src/arb_bot/services/admin.py` exposes Python helpers (`calculate_profits()`, `print_profits()`, `reset_program()`) and a CLI for inspecting cumulative profits and resetting program state.

#### Printing Profits On Demand (`profits`)

Inside Podman:

```bash
podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin profits
```

Locally via `uv`:

```bash
uv run python -m arb_bot.services.admin profits
```

Sample output:

```text
=== Crypto Arb Bot — Profit Report (Shadow Mode) ===
Total trades      : 10 (successful=10, failed=0)
Gross PnL (USDT)  : 3.9948453607800000000
Total fees (USDT) : 1.0039948453495800000
Net PnL (USDT)    : 2.9908505154304200000
Net PnL by pair   :
  - RUNE/USDT: 2.9908505154304200000 USDT
```

You can also print the live profit counter directly to the running engine logs via `SIGUSR1`:

```bash
podman kill --signal USR1 crypto-arb-bot_engine_1
```

#### Full Program Reset (`reset`)

Inside Podman:

```bash
podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin reset
```

This performs an atomic reset:
1. Deletes all records from `trades`, `rebalance_fees`, and `portfolio_snapshots` in `data/trades.db` and runs `PRAGMA wal_checkpoint(TRUNCATE);`.
2. Clears the `market:quotes` Redis stream (`RedisBus.clear_stream()`).
3. Sends `SIGHUP` to the running `Engine` process, resetting `cumulative_net_pnl_usdt`, clearing `MarketState` and `RiskManager` rate-limit history, and restoring initial virtual balances in `PaperExecutor` without restarting the container.

Sample output:

```text
=== Crypto Arb Bot — Full Reset Complete ===
Database          : data/trades.db
Deleted trades    : 190
Profit counter    : 0 USDT
Redis stream wiped: True
Engine RAM reset  : True
```

*(When running locally without Redis, pass `--no-redis`: `uv run python -m arb_bot.services.admin reset --no-redis`. To reset only the in-memory engine state without wiping the database, send `podman kill --signal HUP crypto-arb-bot_engine_1` or restart `crypto-arb-bot_engine_1`.)*

---

## 5. Configuration Guide (`config/config.yaml`)

`config/config.yaml` configures both `ingestor` and `engine`.

> **YAML Formatting Rule:** All decimal fields (`min_spread_pct`, `default_trade_size_usdt`, `fees.*`) **must be quoted as strings** (e.g., `"0.05"`). Unquoted decimals are parsed as `float` by PyYAML and intentionally rejected by `AppConfig` validation at startup.

### 5.1. Parameter Reference

```yaml
# Execution mode - v0.1 strictly enforces "shadow"
mode: "shadow"

# Active exchanges (minimum 2 for cross-exchange arbitrage)
exchanges:
  - "binance"
  - "bybit"

# Monitored pairs in canonical BASE/QUOTE format
pairs:
  - "SOL/USDT"
  - "LINK/USDT"
  - "ARB/USDT"
  - "RUNE/USDT"
  - "ZEN/USDT"
  - "UNI/USDT"
  - "RENDER/USDT"

# Strategy and risk management parameters
risk:
  min_spread_pct: "0.05"                # Minimum NET spread in % (after two-sided fees)
  max_quote_age_ms: 2000                # Maximum quote age in ms relative to host clock
  max_trades_per_min: 10                # Max trades in sliding 60s window
  default_trade_size_usdt: "25.0"       # Nominal trade size per leg in USDT
  pair_cooldown_ms: 5000                # Minimum interval between trades on the same pair
  same_quote_cooldown_ms: 30000         # Suppresses repeats when buy OR sell price has not moved
  failure_cooldown_ms: 30000            # Route cooldown after failed execution or feed block
  enforce_wallet_transfer_checks: true  # Blocks trading on pairs with suspended deposits/withdrawals

# Market realism simulation and circuit breaker parameters
simulation:
  enabled: true
  use_l2_orderbook: true                # Subscribe to L2 (@depth20@100ms / orderbook.50)
  quote_refresh_interval_ms: 0          # 0 = do not artificially refresh stagnant quote timestamps
  max_ws_rtt_ms: 1500                   # RTT threshold (ms) triggering WebSocket circuit breaker
  require_healthy_feeds: true           # Require fresh healthy WS telemetry on both legs
  telemetry_sync_interval_ms: 1000
  telemetry_ttl_ms: 20000
  order_type: "limit_ioc"
  ioc_slippage_bps: "5"
  unwind_one_leg: true
  exchanges:
    binance:
      base_network_rtt_ms: 280
      base_feed_delay_ms: 60
      order_processing_ms: 45
      fallback_jitter_ms: 40
    bybit:
      base_network_rtt_ms: 280
      base_feed_delay_ms: 60
      order_processing_ms: 60
      fallback_jitter_ms: 40

# Optional taker fee section (fractions: "0.001" = 0.1% = 10 bps)
fees:
  default_taker_fee: "0.001"
  exchanges:
    binance: "0.001"
    bybit: "0.001"

# SQLite database path (overridable via DB_PATH env var)
storage:
  db_path: "data/trades.db"

# Redis Streams configuration (url overridable via REDIS_URL env var)
redis:
  url: "redis://redis:6379/0"
  stream: "market:quotes"
```

Key parameter details:

| Parameter | YAML Type | Default | Description & Impact |
| :--- | :--- | :--- | :--- |
| `pairs` | `list[str]` | `SOL/USDT`, `LINK/USDT`, `ARB/USDT` | Pairs subscribed by `ingestor` (L2 `@depth20@100ms` / `orderbook.50` when `simulation.use_l2_orderbook` is enabled, otherwise `@bookTicker` / `orderbook.1`) and initialized in `PaperExecutor` wallets. |
| `risk.min_spread_pct` | `str` (`Decimal`) | `"0.05"` | Minimum required **net spread percentage** (`0.05` = `0.05%` = `5 bps` above combined fees). With `0.1% + 0.1% = 0.20%` taker fees, gross spread must be at least `0.25%`. |
| `risk.max_quote_age_ms` | `int` | `2000` | Maximum allowed quote age in ms. Older quotes are rejected as stale by `MarketState.is_quote_fresh()`. |
| `risk.max_trades_per_min` | `int` | `10` | Hard cap on trades in a sliding 60,000 ms window (`RiskManager`). |
| `risk.default_trade_size_usdt` | `str` (`Decimal`) | `"50.0"` | Target notional size in USDT (`trade_size_usdt / buy_price` base quantity). |
| `risk.enforce_wallet_transfer_checks` | `bool` | `true` | Blocks pairs with suspended deposits/withdrawals. In `shadow` mode, `false` allows simulation on suspended pairs; non-shadow modes always enforce checks. |
| `risk.same_quote_cooldown_ms` | `int` | `30000` | Blocks repeated fills on the same route if `buy_price` **or** `sell_price` has not changed since the last successful trade. |
| `simulation.quote_refresh_interval_ms` | `int` | `0` | Synthetic BBO refresh interval. Must be `0` in production Shadow Mode so `max_quote_age_ms` rejects frozen/lagging feeds. |
| `simulation.max_ws_rtt_ms` | `int` | `1500` | Max acceptable WebSocket/REST RTT (ms). Exceeding it triggers reconnect in `ingestor` and blocks trading in `engine`. |
| `simulation.require_healthy_feeds` | `bool` | `true` | Enforces fail-closed checks in `HybridLatencyModel`: missing/stale telemetry (`> telemetry_ttl_ms`) or `healthy=false` blocks new signals and aborts in-flight orders. |
| `fees.default_taker_fee` | `str` (`Decimal`) | `"0.001"` | Default taker fee fraction (`"0.001"` = `0.1%`) used by both `ArbitrageStrategy` and `PaperExecutor`. |
| `fees.exchanges.<name>` | `str` (`Decimal`) | *(fallback to `default_taker_fee`)* | Per-exchange taker fee override (e.g., VIP fee tiers). |

### 5.2. Calibration Tips

#### Strict Mode (Production Shadow Mode)

Used to evaluate realistic live-market profitability:

```yaml
risk:
  min_spread_pct: "0.05"          # Min +0.05% net profit after fees
  max_quote_age_ms: 2000          # Strict 2s freshness window
  max_trades_per_min: 10          # Controlled execution cadence
  default_trade_size_usdt: "50.0" # Conservative position size

fees:
  default_taker_fee: "0.001"      # Standard 0.10% spot taker fee (0.20% round-trip)
  exchanges:
    binance: "0.001"
    bybit: "0.001"
```

#### Test Mode (Verifying Pipeline & SQLite Persistence)

On liquid CEX–CEX markets, gross spreads exceeding `0.25%` occur relatively infrequently. To test the live pipeline without waiting for volatility spikes:

1. **Decision Pipeline Test with Temporary Threshold**:
   When `min_spread_pct <= 0` (e.g., `"-0.25"`), both `ArbitrageStrategy` and `RiskManager` admit signals meeting that threshold, allowing verification of SQLite writes without altering fees.
   > **Safety Note:** Whenever `min_spread_pct > 0`, `RiskManager.check()` strictly requires `spread_net_pct > 0` and `estimated_profit_usdt > 0`, preventing unprofitable trades.

2. **Forcing Virtual Orders & SQLite Writes**:
   Temporarily zero taker fees and set a tiny positive spread threshold:

```yaml
risk:
  min_spread_pct: "0.0001"        # Minimal positive spread passing RiskManager
  max_quote_age_ms: 5000          # Wider window during testing
  max_trades_per_min: 5           # Cap test writes
  default_trade_size_usdt: "50.0"

fees:
  default_taker_fee: "0.0"        # Temporarily zeroed for end-to-end test
```

Reload the engine after saving:

```bash
podman restart crypto-arb-bot_engine_1
```

After verifying rows in `data/trades.db`, **restore** the strict production settings (`min_spread_pct: "0.05"`, fees `"0.001"`) and restart `crypto-arb-bot_engine_1`.

---

## 6. Troubleshooting

### 6.1. `Skipping stale buy/sell quote` Messages

**Symptom:** Debug logs show entries such as:
```text
Skipping stale buy quote | pair=ARB/USDT | exchange=bybit | ts=...
```

**Cause:**
Exchange top-of-book streams (`@bookTicker` on Binance, `orderbook.1` on Bybit) are event-driven — updates are sent only when best bid/ask price or volume changes. On quieter pairs or during low volatility, L1 quotes on one exchange may stay unchanged longer than `2000 ms`, causing `MarketState.is_quote_fresh()` to classify them as stale (`current_time_ms - quote.timestamp_ms > max_quote_age_ms`). Host clock drift relative to exchange UTC time can also contribute.

**Resolution:**
1. Verify NTP time synchronization on the host:
   ```bash
   timedatectl status
   ```
   Confirm `System clock synchronized: yes`.
2. Tune `risk.max_quote_age_ms` in `config/config.yaml`:
   - For high-liquidity pairs (`SOL/USDT`): `1500`–`2000` ms.
   - For quieter pairs (`ARB/USDT`, `LINK/USDT`): increase to `3000`–`5000` ms and restart `engine` (`podman restart crypto-arb-bot_engine_1`). Avoid excessively large windows (`> 10000 ms`), which increase stale-price false signals.

### 6.2. `SIGTERM failed ... resorting to SIGKILL` When Stopping Ingestor

**Symptom:** Running `podman-compose --in-pod false down` or `stop` on `ingestor` waits 10 seconds, then logs a `SIGTERM` timeout warning and kills the container with `SIGKILL`.

**Cause:**
Python running directly as **PID 1** inside a container is subject to Linux PID 1 signal rules, and closing open WebSocket connections during `asyncio.TaskGroup` teardown may wait longer than Podman's default stop timeout for the WebSocket close handshake.

**Mitigation:**
1. **Enable `init: true` in `docker-compose.yml` (recommended):**
   Adding `init: true` to `ingestor` and `engine` starts `catatonit` as PID 1, reliably forwarding `SIGTERM`/`SIGINT` and reaping zombies:
   ```yaml
   services:
     ingestor:
       init: true
       # ...
     engine:
       init: true
       # ...
   ```
2. **Signal handling in `asyncio`:**
   `ingestor.py` and `engine.py` register `loop.add_signal_handler` for `SIGINT` and `SIGTERM`. Ensure `ws.close()` completes with a short timeout or pass `podman stop -t 15 crypto-arb-bot_ingestor_1` to allow extra shutdown time.

### 6.3. `data/` Volume Permission Errors in Rootless Podman

**Symptom:** `crypto-arb-bot_engine_1` exits with `PermissionError`, `sqlite3.OperationalError: attempt to write a readonly database`, or `unable to open database file` when accessing `/app/data/trades.db` (or `trades.db-wal` / `trades.db-shm`).

**Cause:**
`engine` runs as unprivileged `appuser` (`UID 10001`, `GID 10001`) with `userns_mode: "keep-id:uid=10001,gid=10001"`. If `./data` or an existing `data/trades.db` on the host is owned by a different UID inside the rootless Podman user namespace, the container process lacks write permissions.

**Resolution:**
Fix ownership inside Podman's user namespace using `podman unshare` (do not use `sudo chown`, which modifies host UIDs rather than the rootless mapping):

```bash
podman unshare chown -R 10001:10001 data
```

Also verify `docker-compose.yml` mounts the volume with the SELinux `:Z` label:

```yaml
volumes:
  - ./data:/app/data:Z
```

Then restart the engine:

```bash
podman restart crypto-arb-bot_engine_1
```

---

## 7. Developer Tools & Testing

Project dependencies are managed exclusively with **`uv`** (`uv sync`, `uv add`).

### 7.1. Running the Unit & Integration Test Suite

```bash
uv run pytest -v
```

The test suite verifies:
- core model and port contracts (`tests/test_core_contracts.py`),
- ingestor, WebSocket connectors, and Redis bootstrap (`tests/test_phase2a_ingestor.py`),
- engine integration, `MarketState`, `RiskManager`, and `SqliteRepository` (`tests/test_phase2b_engine.py`),
- bidirectional arbitrage and asymmetric fees (`tests/test_bidirectional_arbitrage.py`),
- latency, L2 depth, slippage, partial fills, and rebalancing (`tests/test_realistic_simulation.py`),
- exchange rules, suspended wallet blocking, feed health circuit breakers, L2 consistency, and liquidity consumption (`tests/test_realistic_market.py`),
- extended pair coverage and sub-cent precision (`tests/test_subcent_and_pairs.py`),
- on-demand profit reporting, pair inspection, and full reset (`tests/test_admin_and_reset.py`),
- `Decimal` arithmetic precision >= 8 decimal places (`tests/test_math.py`),
- risk thresholds, quote freshness, and rate limiting (`tests/test_risk.py`),
- virtual execution and fee accounting in `PaperExecutor` (`tests/test_paper_executor.py`),
- static code standards audit (`tests/test_code_standards.py`).

### 7.2. Verifying Absence of `float` Calls and Literals

Quick shell check (empty output means zero violations):

```bash
grep -rn "float(" src/arb_bot/core/
```

Full static audit (detecting `float(...)` calls, floating-point literals like `0.05`, and forbidden `logging` imports):

```bash
uv run pytest tests/test_code_standards.py -v
```

### 7.3. Rebuilding Container Images After Code Changes

After modifying code in `src/arb_bot/` or dependencies in `pyproject.toml` / `uv.lock`, rebuild images and recreate containers:

```bash
# Rebuild images from Containerfile
podman-compose build

# Stop old containers and start the stack with rebuilt images
podman-compose --in-pod false down
podman-compose --in-pod false up -d
```

To force a clean rebuild without layer cache:

```bash
podman-compose build --no-cache
podman-compose --in-pod false up -d
```
