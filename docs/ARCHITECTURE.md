# System Architecture (v0.1 – Shadow Mode)

## Model
- Cross-exchange CEX–CEX spot arbitrage: Binance and Bybit (extensible via `ExchangeId` / `ExchangeFeed`).
- Configured trading pairs: 21 USDT pairs across baseline, L1/L2, DeFi/AI, and high-beta memecoins in `config/config.yaml`.
- Hexagonal Architecture (Ports and Adapters) + Event-Driven asyncio pipeline with strict `decimal.Decimal` arithmetic.

## Layers (`src/arb_bot/`)
1. `core/`: Pure stdlib + `Decimal` domain logic (zero `float`, zero wall-clock `time`, zero logging/I/O; Pydantic v2 allowed in `core/config.py`):
   - `models.py` & `interfaces.py`: Frozen invariant-checked entities (`Quote`, `OrderBookSnapshot`, `TradeSignal`, `ExecutionResult`, `ExchangeTelemetry`, `PortfolioSnapshot`, `ProfitSummary`) and abstract ports (`ExchangeFeed`, `MessageBus`, `OrderBookFillModel`, `ExecutionEngine`, `TradeRepository`).
   - `market_state.py`: Symbol -> exchange market cache, immutable `MarketSnapshot`, clock-offset timestamp normalization (`ts_ms - clock_offset_ms`), and rolling L2 update-rate tracker.
   - `strategy.py` & `risk.py` & `cooldown.py`: L2 VWAP + cushion spread detection, slippage buffer, inventory skew adjustment, rate limiting, and duplicate/failure cooldowns.
   - `latency.py`, `market_impact.py`, `exchange_rules.py`, `execution_pipeline.py`, `portfolio.py`: Hybrid live/synthetic RTT & queue-haircut fill models, tick/lot/notional & transfer rules, non-blocking `ExecutionScheduler`, and `PortfolioLedger` (virtual wallets, delayed rebalancing, Mark-to-Market valuation).
2. `adapters/`:
   - `exchanges/`: `BaseWebSocketFeed` (shared reconnect, keepalive, RTT circuit breaker, exchange-clock timestamp preservation), `BinanceFeed` (`@depth20` + optional `@bookTicker` overlay), `BybitFeed` (`orderbook.50` / `orderbook.1` / `tickers`), `PublicExchangeRestClient`, and `RestLatencyProber` (HTTP Keep-Alive RTT + clock-offset probing).
   - `bus/`: `RedisBus` backed by Redis Streams (`market:quotes`, `maxlen=10000`) and hashes for live telemetry, symbol rules, and wallet statuses (`BusError` on transport failures).
   - `execution/`: `PaperExecutor` and `SimulatedRestOrderClient` (Shadow Mode REST filters, 429 rate limits, and fault injection).
   - `storage/`: `SqliteRepository` backed by `aiosqlite` (WAL mode, `asyncio.Lock`, `RepositoryError`, `TEXT` Decimal persistence, and `PRAGMA data_version`-invalidated incremental `ProfitSummary` caching).
3. `services/`:
   - `ingestor`: Runs WS feeds, active REST RTT probing, metadata sync, and telemetry heartbeats; injects calibrated `clock_offset_ms` into feeds before publishing to Redis.
   - `engine`: Consumes market events, synchronizes telemetry/rules, schedules latency-delayed orders and deferred unwinds with bounded idle polling, persists trades & MTM snapshots, and drains in-flight trade persistence on shutdown.
   - `admin`: CLI (`profits`, `trades`, `reset`, `inspect-pair`/`monitor`) for reporting, state reset (with `SIGHUP`), and live market/wallet diagnostics.

## Containers (`docker-compose.yml`)
- `redis` + `engine` run on internal bridge network `arb_internal` (`internal: true`, zero internet egress).
- `ingestor` connects to `arb_internal` and `arb_egress` (public exchange WS/REST only).
- Rootless Podman hardening: `USER 10001:10001`, `cap_drop: ALL`, `no-new-privileges:true`.
