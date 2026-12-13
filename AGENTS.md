# Project Rules (Crypto Arb Bot)

## Security & Scope (v0.1)
- Version 0.1 runs EXCLUSIVELY in Shadow Mode (Paper Trading).
- Adding real API keys, signing orders, or dispatching live transactions is strictly prohibited.

## Code Standards
- Python 3.11+, strict static typing, full `asyncio` concurrency support.
- Use `decimal.Decimal` EXCLUSIVELY for prices, volumes, fees, spreads, and P&L (`float` is strictly prohibited).
- Blocking I/O inside the `asyncio` event loop is strictly prohibited (use `aiosqlite`, `aiohttp`, `websockets`, `redis.asyncio`).
- Logging exclusively via `loguru`.

## Tooling & Execution
- Dependencies managed exclusively via `uv` (`uv add`, `uv sync`).
- Tests executed via `uv run pytest`.
- Containers run under rootless Podman.

## Architecture Protection
- Modifying `src/arb_bot/core/models.py` or `src/arb_bot/core/interfaces.py` without explicit user permission is strictly prohibited.
- Read `docs/ARCHITECTURE.md` and `docs/PLAN.md` before starting work.
