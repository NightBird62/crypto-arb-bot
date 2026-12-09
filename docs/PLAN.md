# Implementation Plan (v0.1)

## Phase 1: Foundation and Contracts (Architect / Infra)
- [x] Create directory layout `src/arb_bot/{core,adapters,services}` as well as `config/`, `data/`, and `tests/`.
- [x] Create `pyproject.toml`, `Containerfile`, `docker-compose.yml`, and `config/config.yaml`.
- [x] Implement and freeze `core/models.py` and `core/interfaces.py`.
- [x] Verify environment build (`uv sync`).

## Phase 2A: Ingestor and Event Bus (Backend / Network Engineer)
- [x] Implement event bus adapter `RedisBus` (`src/arb_bot/adapters/bus/redis_bus.py`) backed by `redis.asyncio` and Redis Streams (`market:quotes`, `maxlen=10000`, `approximate=True`).
- [x] Implement WebSocket connector `BinanceFeed` (`src/arb_bot/adapters/exchanges/binance.py`) for `@bookTicker` with symbol mapping, `Decimal` conversion, and exponential backoff.
- [x] Implement WebSocket connector `BybitFeed` (`src/arb_bot/adapters/exchanges/bybit.py`) for `orderbook.1` with periodic 20s ping/pong, `Decimal` conversion, and exponential backoff.
- [x] Implement `Ingestor` service (`src/arb_bot/services/ingestor.py`) using `asyncio.TaskGroup`, `SIGINT`/`SIGTERM` handling, and `loguru` logging.

## Phase 2B: Arbitrage Engine, Risk, and Paper Trading (Quant / Core Systems Engineer)
- [x] Implement market state `MarketState` (`src/arb_bot/core/market_state.py`) with `symbol -> exchange -> Quote` structure and quote freshness verification (`is_quote_fresh`).
- [x] Implement strategy `ArbitrageStrategy` (`src/arb_bot/core/strategy.py`) computing gross and net spreads for `Binance <-> Bybit` strictly using `decimal.Decimal`.
- [x] Implement risk manager `RiskManager` (`src/arb_bot/core/risk.py`) enforcing spread thresholds, position sizing (`trade_size_usdt`), and sliding-window rate limiting.
- [x] Implement async repository `SqliteRepository` (`src/arb_bot/adapters/storage/sqlite_repo.py`) backed by `aiosqlite`, storing `Decimal` values as `TEXT`.
- [x] Implement simulator `PaperExecutor` (`src/arb_bot/adapters/execution/paper_executor.py`) in Shadow Mode with virtual wallet tracking and taker fee settlement.
- [x] Implement main service `Engine` (`src/arb_bot/services/engine.py`) wiring `RedisBus` subscriptions, decision pipeline, SQLite persistence, `loguru` logging, and graceful shutdown (`SIGINT`/`SIGTERM`).

## Phase 3: QA Tests, Security Audit, and Rootless Podman Verification (QA & Security Engineer)
- [x] Implement math and `Decimal` precision tests (`tests/test_math.py`) verifying gross/net spreads, precision >= 8 decimal places, and absence of `float` in strategy outputs.
- [x] Implement risk and market-filter tests (`tests/test_risk.py`) covering quote freshness (`2500 ms` vs `150 ms` against `2000 ms` threshold), rate limiter (11th trade blocked at `10/min` limit), and minimum spread threshold (`0.04%` rejected at `0.05%` threshold).
- [x] Implement portfolio simulation tests (`tests/test_paper_executor.py`) verifying virtual execution and exact USDT balance updates after two-sided taker fees.
- [x] Implement static code standards audit (`tests/test_code_standards.py`) checking for zero `float(` calls and zero floating-point literals in `src/arb_bot/core/`.
- [x] Run full test suite `uv run pytest -v` (171/171 tests passing).
- [x] Verify and harden `Containerfile` and `docker-compose.yml` for rootless Podman (`USER 10001:10001`, `userns_mode: keep-id:uid=10001,gid=10001`, `cap_drop: ALL`, `no-new-privileges:true`, relative user-owned volumes with `:Z`).

## Phase 4: Realism Upgrades & Audit Hardening
- [x] Implement L2 order book depth simulation, hybrid/live `RestLatencyProber` + `HybridLatencyModel`, non-blocking `ExecutionScheduler`, delayed one-leg unwinds, `SimulatedRestOrderClient`, and `PortfolioLedger` MTM snapshots.
- [x] Enforce strict hexagonal boundary purity (`core/` free of `time`, `loguru`, `float`, and `getattr`/`inspect`), typed `ExecutionStatus` / `DomainError` variants, and global `mypy --strict`.
- [x] Harden timestamp normalization (single exchange-clock correction across WS feeds and `MarketState`), graceful shutdown in-flight persistence draining, bounded idle loop wakeups, `SqliteRepository` concurrency lock + `RepositoryError` + incremental `ProfitSummary` cache, and `PaperExecutor`/`PortfolioLedger` edge-case fixes.
