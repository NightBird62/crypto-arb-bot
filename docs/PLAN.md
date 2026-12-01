# Plan wdrożenia (v0.1)

## Faza 1: Fundament i kontrakty (Architect / Infra)
- [x] Utworzyć strukturę katalogów src/arb_bot/{core,adapters,services} oraz config/, data/, tests/.
- [x] Utworzyć pyproject.toml, Containerfile (Dockerfile), docker-compose.yml, config/config.yaml.
- [x] Zaimplementować i zamrozić core/models.py oraz core/interfaces.py.
- [x] Zweryfikować budowanie środowiska (uv sync).

## Faza 2A: Ingestor i Szyna Zdarzeń (Backend / Network Engineer)
- [x] Zaimplementować adapter szyny zdarzeń `RedisBus` (`src/arb_bot/adapters/bus/redis_bus.py`) na bazie `redis.asyncio` i Redis Streams (`market:quotes`, `maxlen=10000`, `approximate=True`).
- [x] Zaimplementować konektor WebSocket `BinanceFeed` (`src/arb_bot/adapters/exchanges/binance.py`) dla `@bookTicker` z mapowaniem symboli, konwersją do `Decimal` i exponential backoff.
- [x] Zaimplementować konektor WebSocket `BybitFeed` (`src/arb_bot/adapters/exchanges/bybit.py`) dla `orderbook.1` z cyklicznym ping/pong co 20s, konwersją do `Decimal` i exponential backoff.
- [x] Zaimplementować usługę `Ingestor` (`src/arb_bot/services/ingestor.py`) z `asyncio.TaskGroup`, obsługą `SIGINT`/`SIGTERM` oraz logowaniem przez `loguru`.
