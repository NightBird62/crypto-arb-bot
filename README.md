# Crypto Arb Bot (v0.1 — Shadow Mode)

An asynchronous, event-driven **CEX–CEX cryptocurrency arbitrage simulator** (Binance ↔ Bybit) built with Python 3.11+, hexagonal architecture, strict `decimal.Decimal` financial arithmetic, and realistic market microstructure simulation.

> **Shadow Mode Only (Paper Trading):** Version `0.1` operates strictly on public market data streams with zero API keys, zero order signing, and zero real-money execution. The `engine` and `redis` containers run on an isolated internal network (`internal: true`) with no internet egress.

---

## Key Features

- **Hexagonal & Event-Driven Architecture:** Clean separation between pure domain logic (`src/arb_bot/core/`), exchange/bus/storage adapters (`src/arb_bot/adapters/`), and runnable services (`src/arb_bot/services/`), decoupled via Redis Streams (`market:quotes`).
- **Strict `decimal.Decimal` Precision:** All prices, volumes, spreads, fees, and P&L use `decimal.Decimal` end-to-end (validated by Pydantic `StrictDecimal`, YAML string parsing, SQLite `TEXT` storage, and automated AST/token tests forbidding `float` in `core/`).
- **Live L2 Market Data & Feed Hygiene:** Streams live Level-2 order books from Binance (`@depth20@100ms`) and Bybit (`orderbook.50`) with crossed-book rejection, active WebSocket RTT probing, circuit-breaker reconnects, and cross-exchange quote skew filtering (`max_quote_skew_ms`).
- **Realistic Paper Execution Simulation:**
  - Depth-aware L2 VWAP evaluation and configurable L2 liquidity cushion (`min_depth_multiplier`).
  - Hybrid live + synthetic per-leg latency modeling (`HybridLatencyModel` + non-blocking `ExecutionScheduler`) that snapshots actual arrival books to reproduce spread evaporation and adverse selection.
  - `LIMIT IOC` slippage caps, live exchange filter/lot/tick quantization, simulated REST HTTP 400/429 limits, local liquidity consumption, automatic one-leg market unwind, wallet transfer/network checks, and delayed auto-rebalancing.
- **Rootless Podman Hardening:** Runs as non-root (`10001:10001`) with `cap_drop: ALL`, `no-new-privileges:true`, and network isolation between `ingestor` (public WS egress) and `engine`/`redis` (internal only).

---

## Architecture

```mermaid
flowchart LR
    BIN["Binance Spot WS\n(@depth20@100ms)"] --> ING["ingestor\n(BinanceFeed / BybitFeed)"]
    BYB["Bybit v5 Spot WS\n(orderbook.50)"] --> ING
    ING -->|"XADD market:quotes"| REDIS[("Redis Streams\n(arb_internal)")]
    REDIS -->|"XREAD"| ENG["engine\n(MarketState -> Strategy -> Risk -> PaperExecutor)"]
    ENG -->|"aiosqlite WAL"| DB[("SQLite\ndata/trades.db")]
```

| Service | Network | Responsibility |
| :--- | :--- | :--- |
| `redis` | `arb_internal` | In-memory event bus (`Redis Streams`) and live telemetry/rules cache |
| `ingestor` | `arb_internal`, `arb_egress` | Connects to public Binance & Bybit WebSockets and public REST metadata endpoints |
| `engine` | `arb_internal` | Maintains `MarketState`, evaluates spreads & risk gates, schedules simulated fills, persists trades to SQLite |

---

## Quick Start

### Option 1: Rootless Podman (Recommended)

```bash
# Build and start redis, ingestor, and engine
podman compose up -d --build

# Follow engine logs
podman compose logs -f engine

# Stop the stack gracefully
podman compose down
```

### Option 2: Local Development with `uv`

Requirements: Python `>=3.11,<3.14` and [`uv`](https://docs.astral.sh/uv/).

```bash
# Install dependencies
uv sync

# Run the test suite
uv run pytest -v
```

---

## Configuration

All runtime settings live in [`config/config.yaml`](config/config.yaml) (decimal values are quoted strings to prevent YAML `float` parsing). Key parameters include:

- `mode`: Must remain `"shadow"` (enforced at startup).
- `pairs`: 21 USDT spot pairs across majors, L1/L2, DeFi, and memecoins.
- `risk`: `min_spread_pct` (`"0.06"`), `min_profit_threshold_usdt` (`"0.005"`), `slippage_buffer_bps` (`"2"`), `inventory_skew_max_bps` (`"8"`), `max_quote_age_ms` (`2000`), `max_quote_skew_ms` (`600`), `min_depth_multiplier` (`"1.5"`), `default_trade_size_usdt` (`"25.0"`), rate limits, and cooldowns.
- `simulation`: L2 order book walking (`binance_realtime_bbo_overlay: true`), `limit_ioc` slippage (`"8"` bps), live latency mode (`latency_mode: "live"` with `RestLatencyProber`), feed health circuit breaker (`max_ws_rtt_ms: 1500`), exchange latency profiles, and wallet transfer checks.

---

## Project Structure

```text
├── config/
│   └── config.yaml           # Strategy, risk, paper wallet, and simulation settings
├── docs/
│   ├── ARCHITECTURE.md       # System architecture overview (EN)
│   ├── MANUAL.md             # Full operations & troubleshooting manual (EN)
│   ├── MARKET.md             # Market realism simulation & projections (EN)
│   └── PLAN.md               # Implementation roadmap (EN)
├── src/arb_bot/
│   ├── core/                 # Domain models, interfaces, strategy, risk, latency & fill models
│   ├── adapters/             # Binance/Bybit WS & REST, Redis Streams bus, PaperExecutor, SQLite
│   └── services/             # ingestor, engine, and admin CLI entrypoints
├── tests/                    # Unit, integration, simulation, and code-standard tests
├── Containerfile             # Rootless container image definition
├── docker-compose.yml        # Podman / Docker Compose stack with network isolation
└── pyproject.toml            # Project metadata and uv dependencies
```

---

## Documentation

- [**Market Realism & Projections**](docs/MARKET.md) — Detailed breakdown of the latency, L2 fill, one-leg unwind, and fee/rebalance simulation model (English).
- [**Operations Manual**](docs/MANUAL.md) — Container lifecycle, live monitoring, SQLite analytics queries, and troubleshooting (English).
- [**Architecture**](docs/ARCHITECTURE.md) & [**Implementation Plan**](docs/PLAN.md) — Core design notes and phase checklist (English).

---

## Disclaimer

This project is intended for **educational and research purposes only**. It simulates paper trading against public market data and does not provide financial advice or live trading functionality.
