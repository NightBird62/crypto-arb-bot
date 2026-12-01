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

## Faza 2B: Silnik Arbitrażowy, Ryzyko i Paper Trading (Quant / Core Systems Engineer)
- [x] Zaimplementować stan rynku `MarketState` (`src/arb_bot/core/market_state.py`) ze strukturą `symbol -> exchange -> Quote` oraz weryfikacją świeżości kwotowań (`is_quote_fresh`).
- [x] Zaimplementować strategię `ArbitrageStrategy` (`src/arb_bot/core/strategy.py`) obliczającą spread brutto i netto dla relacji `Binance <-> Bybit` wyłącznie na `decimal.Decimal`.
- [x] Zaimplementować menedżer ryzyka `RiskManager` (`src/arb_bot/core/risk.py`) z kontrolą progu spreadu, wielkości pozycji (`trade_size_usdt`) i rate limiterem w przesuwnym oknie czasowym.
- [x] Zaimplementować asynchroniczne repozytorium `SqliteRepository` (`src/arb_bot/adapters/storage/sqlite_repo.py`) na bazie `aiosqlite` przechowujące wartości `Decimal` jako `TEXT`.
- [x] Zaimplementować symulator `PaperExecutor` (`src/arb_bot/adapters/execution/paper_executor.py`) w trybie Shadow Mode ze śledzeniem wirtualnego salda i rozliczaniem opłat taker.
- [x] Zaimplementować główną usługę `Engine` (`src/arb_bot/services/engine.py`) łączącą subskrypcję `RedisBus`, potok decyzyjny, zapis do SQLite, logowanie `loguru` oraz graceful shutdown (`SIGINT`/`SIGTERM`).

## Faza 3: Testy QA, Audyt Bezpieczeństwa i Weryfikacja Rootless Podmana (QA & Security Engineer)
- [x] Zaimplementować testy matematyki i precyzji `Decimal` (`tests/test_math.py`) weryfikujące spread brutto/netto, dokładność >= 8 miejsc po przecinku oraz brak typu `float` w wynikach strategii.
- [x] Zaimplementować testy ryzyka i filtracji rynku (`tests/test_risk.py`) obejmujące świeżość kwotowań (`2500 ms` vs `150 ms` przy progu `2000 ms`), rate limiter (`11.` transakcja blokowana przy limicie `10/min`) oraz próg minimalnego spreadu (`0.04%` odrzucane przy progu `0.05%`).
- [x] Zaimplementować testy symulacji portfela (`tests/test_paper_executor.py`) weryfikujące wirtualną egzekucję oraz dokładność aktualizacji salda USDT po uwzględnieniu prowizji Taker po obu stronach.
- [x] Zaimplementować audyt statyczny standardów kodu (`tests/test_code_standards.py`) sprawdzający brak wywołań `float(` oraz literałów zmiennoprzecinkowych w `src/arb_bot/core/`.
- [x] Uruchomić pełny zestaw testów `uv run pytest -v` (31/31 testów zaliczonych).
- [x] Zweryfikować i utwardzić `Containerfile` oraz `docker-compose.yml` pod kątem rootless Podmana (`USER 10001:10001`, `userns_mode: keep-id:uid=10001,gid=10001`, `cap_drop: ALL`, `no-new-privileges:true`, relatywne wolumeny w katalogu użytkownika z `:Z`).
