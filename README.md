# Crypto Arb Bot (v0.1 — Shadow Mode)

Asynchronous, event-driven CEX-CEX spot arbitrage simulator (Binance <-> Bybit) written in Python 3.11+ with strict `decimal.Decimal` arithmetic, live L2 order book ingestion, and realistic execution modeling.

Version `0.1` runs exclusively in Shadow Mode (`mode: "shadow"`) on public market data with zero API keys, zero order signing, and zero live transactions.

## Architecture

```mermaid
flowchart LR
    BIN["Binance Spot WS + REST\n(@depth20@100ms + @bookTicker)"] --> ING["ingestor\n(Feeds + RestLatencyProber)"]
    BYB["Bybit v5 Spot WS + REST\n(orderbook.50)"] --> ING
    ING -->|"XADD market:quotes + HSET metadata"| REDIS[("Redis\n(arb_internal)")]
    REDIS -->|"XREADGROUP / XACK"| ENG["engine\n(Strategy -> Risk -> Scheduler -> PaperExecutor)"]
    ENG -->|"aiosqlite WAL"| DB[("SQLite\n(data/trades.db)")]
```

## Core Design Choices

- **Hexagonal Layout (`src/arb_bot/`)**: `core/` contains pure stdlib + `Decimal` domain logic (zero `float`, zero wall-clock `time`, zero logging/I/O, Pydantic restricted to `core/config.py`); `adapters/` implements Binance/Bybit WebSocket & public REST clients, `RedisBus`, `PaperExecutor`, and `SqliteRepository`; `services/` wires `ingestor`, `engine`, and the `admin` CLI.
- **Strict `Decimal` Arithmetic**: All prices, volumes, spreads, fees, and P&L use `decimal.Decimal` end-to-end (quoted YAML strings in [config/config.yaml](config/config.yaml), `loads_decimal` JSON parsing, SQLite `TEXT` columns, and AST/token checks in `tests/`).
- **Redis Streams Event Bus**: `ingestor` publishes L2 order books and quotes to `market:quotes` (`maxlen=10000`) alongside live latency telemetry, symbol trading rules, and wallet status hashes. `engine` consumes via `XREADGROUP` with per-event `XACK`, startup PEL draining, `NOGROUP` recovery, and backlog coalescing.
- **Rootless Podman & Network Isolation**: Multi-stage `Containerfile` runs as non-root `USER 10001:10001` with `read_only: true`, `cap_drop: ALL`, and `no-new-privileges:true`. `redis` and `engine` attach only to `arb_internal` (`internal: true`, zero internet egress), while `ingestor` bridges `arb_internal` and `arb_egress`.

## Quick Start

### Rootless Podman

```bash
# Build and start redis, ingestor, and engine (--in-pod false avoids keep-id UID conflict with redis)
podman-compose --in-pod false up -d --build

# Inspect container health and follow engine logs
podman ps
podman logs --tail 50 -f crypto-arb-bot_engine_1

# Stop the stack cleanly
podman-compose --in-pod false down
```

### Local Development (`uv`)

Requirements: Python `>=3.11,<3.14` and `uv`.

```bash
uv sync
uv run ruff check .
uv run mypy src
uv run pytest -v
```

Run services against a local Redis instance and use `arb_bot.services.admin` for reporting, pair inspection, or full state reset (inside Podman: `podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin ...`):

```bash
REDIS_URL=redis://localhost:6379/0 uv run python -m arb_bot.services.ingestor
REDIS_URL=redis://localhost:6379/0 uv run python -m arb_bot.services.engine

uv run python -m arb_bot.services.admin profits
uv run python -m arb_bot.services.admin trades --limit 20 --status full_arbitrage
uv run python -m arb_bot.services.admin inspect-pair SOL/USDT --watch --interval 2
uv run python -m arb_bot.services.admin reset
```

All runtime parameters live in [config/config.yaml](config/config.yaml); the realism model and unit economics are documented in [docs/MARKET.md](docs/MARKET.md).

## Sample Output

```text
=== Crypto Arb Bot — Profit Report (Shadow Mode) ===
Total trades      : 42 (successful=38, failed=4 | full_arbitrage=38, one_leg_unwound=3, one_leg_failed=0, rejected_pre_trade=1)
Gross PnL (USDT)  : 3.18420000
Total fees (USDT) : 2.10480000
Realized Arb PnL  : 1.07940000 USDT
Rebalance Fees    : 0.30000000 USDT
Net PnL (USDT)    : 0.77940000
Execution Status  :
  - full_arbitrage     : 38 (PnL: 1.19420000 USDT)
  - one_leg_unwound    : 3 (PnL: -0.11480000 USDT)
  - one_leg_failed     : 0 (PnL: 0 USDT)
  - rejected_pre_trade : 1 (PnL: 0 USDT)
Unrealized MTM PnL: 0.14250000 USDT
Net Total Equity  : 5500.92190000 USDT (Initial: 5500.00000000 USDT)
Net PnL by pair   :
  - ARB/USDT: 0.31200000 USDT
  - LINK/USDT: 0.24180000 USDT
  - SOL/USDT: 0.52560000 USDT
```

## Limitations

- **Shadow Mode Only**: Simulates execution against public L2 streams and synthetic REST faults; no private order signing, user-data WebSocket streams, or live fills are implemented.
- **Heuristic Queue Model**: `RealOrderBookFillModel` scales level-0 liquidity by L2 update rate rather than simulating true matching-engine FIFO queue priority.
- **Unhedged Spot Inventory**: Holding spot balances across 21 altcoin pairs creates directional Mark-to-Market variance that can exceed realized arbitrage P&L.
- **Bybit Public API Limits**: Bybit's public API lacks live withdrawal suspension switches and on-chain fee endpoints, so static `withdrawal_fee_overrides` and deposit-status inference are used.
