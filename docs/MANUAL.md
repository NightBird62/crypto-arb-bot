# Podręcznik Operacyjny — Crypto Arb Bot (v0.1 Shadow Mode)

Kompletna dokumentacja techniczna i operacyjna systemu **Crypto Arb Bot** — międzygiełdowego bota arbitrażowego CEX–CEX (Binance ↔ Bybit) działającego w trybie **Shadow Mode (Paper Trading)** na kontenerach rootless Podman.

---

## Spis treści

1. [Wprowadzenie i architektura systemu](#1-wprowadzenie-i-architektura-systemu)
2. [Cykl życia aplikacji i orkiestracja w Podmanie](#2-cykl-życia-aplikacji-i-orkiestracja-w-podmanie)
3. [Monitoring i diagnostyka na żywo](#3-monitoring-i-diagnostyka-na-żywo)
4. [Baza danych SQLite i analityka handlowa](#4-baza-danych-sqlite-i-analityka-handlowa)
5. [Przewodnik konfiguracji (`config/config.yaml`)](#5-przewodnik-konfiguracji-configconfigyaml)
6. [Rozwiązywanie problemów (Troubleshooting)](#6-rozwiązywanie-problemów-troubleshooting)
7. [Narzędzia deweloperskie i testy](#7-narzędzia-deweloperskie-i-testy)

---

## 1. Wprowadzenie i architektura systemu

### 1.1. Architektura heksagonalna i potok zdarzeniowy (Event-Driven)

System został zaprojektowany w oparciu o **architekturę heksagonalną (Porty i Adaptery)** połączoną z modelem **Event-Driven**. Logika domenowa w `src/arb_bot/core/` nie zależy od żadnych konkretnych bibliotek sieciowych ani bazodanowych — komunikuje się wyłącznie przez abstrakcyjne porty zdefiniowane w `src/arb_bot/core/interfaces.py` (`ExchangeFeed`, `MessageBus`, `ExecutionEngine`, `TradeRepository`) oraz niemutowalne modele domenowe z `src/arb_bot/core/models.py` (`Quote`, `TradeSignal`, `ExecutionResult`, `OrderBookSnapshot`).

```mermaid
flowchart LR
    subgraph Exchanges["Giełdy CEX (Publiczne WS)"]
        BIN["Binance Spot\n@bookTicker"]
        BYB["Bybit v5 Spot\norderbook.1"]
    end

    subgraph Ingestor["Serwis: ingestor"]
        BF["BinanceFeed\n(ExchangeFeed)"]
        YF["BybitFeed\n(ExchangeFeed)"]
    end

    subgraph Bus["Serwis: redis (arb_internal)"]
        RS[("Redis Streams\nmarket:quotes\nmaxlen ~10000")]
    end

    subgraph Engine["Serwis: engine (arb_internal)"]
        MS["MarketState\n(symbol -> exchange -> Quote)"]
        ST["ArbitrageStrategy\n(spread brutto/netto)"]
        RM["RiskManager\n(progi, rozmiar, rate limit)"]
        PE["PaperExecutor\n(wirtualny portfel RAM)"]
    end

    subgraph Storage["Wolumen ./data"]
        DB[("SQLite WAL\ndata/trades.db")]
    end

    BIN --> BF
    BYB --> YF
    BF -->|"XADD (JSON/str)"| RS
    YF -->|"XADD (JSON/str)"| RS
    RS -->|"XREAD"| MS
    MS --> ST
    ST -->|"TradeSignal"| RM
    RM -->|"Walidacja OK"| PE
    PE -->|"ExecutionResult"| DB
```

Przepływ danych dzieli się na pięć wyraźnie odseparowanych etapów:

1. **Ingestor (`src/arb_bot/services/ingestor.py`)**
   - Nawiązuje trwałe, asynchroniczne połączenia WebSocket do publicznych strumieni rynkowych:
     - `BinanceFeed` (`wss://stream.binance.com:9443/ws`) — strumień L2 `@depth20@100ms` (gdy `simulation.use_l2_orderbook: true`) lub `@bookTicker`.
     - `BybitFeed` (`wss://stream.bybit.com/v5/public/spot`) — temat `orderbook.50.<SYMBOL>` (L2) lub `orderbook.1.<SYMBOL>` z aplikacyjnym mechanizmem `ping`/`pong` co 10 s, twardym timeoutem odpowiedzi `pong` (5 s), walidacją początkowego `snapshot` oraz monotonicznej sekwencji `u`.
   - Oba konektory odrzucają skrzyżowane/zablokowane arkusze (`best_bid >= best_ask`), posiadają **aktywny circuit breaker WebSocket** (automatyczne zerwanie i czysty reconnect przy przekroczeniu `simulation.max_ws_rtt_ms`, timeoucie pinga lub ciszy na gnieździe), stemplują odebrane ramki lokalnym czasem odbioru **bez sztucznego odświeżania stojących kwotowań** (`quote_refresh_interval_ms: 0` domyślnie) oraz co 1 s publikują heartbeat zdrowia feedu (`healthy`, `network_rtt_ms`, `rest_rtt_ms`) do Redisa.
2. **Szyna zdarzeń (`src/arb_bot/adapters/bus/redis_bus.py`)**
   - `RedisBus` publikuje znormalizowane kwotowania (wraz ze zrzutem L2 `OrderBookSnapshot`) do strumienia Redis Streams `market:quotes` poleceniem `XADD` z przybliżonym limitem długości (`maxlen=10000`, `approximate=True`), a telemetrię zdrowia/RTT oraz reguły giełdowe i statusy portfeli utrzymuje w dedykowanych hashach Redisa.
   - Przy starcie `engine` pobiera najnowsze zdarzenia rynkowe per `(symbol, exchange)` przez `fetch_latest_market_events()` (`XREVRANGE`), zasila nimi `MarketState` i wznawia `XREAD` od ostatniego ID strumienia (`count=100`, `block=1000 ms`).
3. **Silnik decyzyjny (`src/arb_bot/services/engine.py`)**
   - **`MarketState` (`core/market_state.py`)**: przechowuje najnowsze kwotowania i arkusze L2 w strukturze `symbol -> exchange -> Quote / OrderBookSnapshot`, weryfikuje ich rzeczywistą świeżość względem zegara systemowego (`is_quote_fresh`) oraz lokalnie konsumuje przehandlowany wolumen (`consume_liquidity`) natychmiast po wirtualnej egzekucji.
   - **`ArbitrageStrategy` (`core/strategy.py`)**: dla każdej pary ocenia oba kierunki (`binance -> bybit` oraz `bybit -> binance`) z uwzględnieniem głębokości L2 (VWAP oraz cena krańcowa `worst_price`), wyznaczając:
     - spread brutto: `(bid_B - ask_A) / ask_A`,
     - spread netto: `gross_spread - (taker_fee_A + taker_fee_B)`,
     - procentowy spread netto: `net_spread * 100`.
     Jeśli wynik przekracza `min_spread_pct`, emitowany jest najlepszy `TradeSignal`.
   - **Bramki zdrowia, cooldownu i ryzyka (`HybridLatencyModel`, `TradeCooldownTracker`, `RiskManager`)**: przed wpuszczeniem sygnału oraz ponownie w chwili dotarcia zlecenia (`ExecutionScheduler`) silnik weryfikuje aktywne zdrowie WebSocketu i pułap RTT obu giełd (`require_healthy_feeds`), brak niezmienionej stojącej ceny na którejkolwiek nodze w oknie `same_quote_cooldown_ms`, status transferów portfelowych oraz limity `RiskManager` (`min_spread_pct`, `trade_size_usdt`, okno 60 s `max_trades_per_min`).
4. **Egzekucja (`src/arb_bot/adapters/execution/paper_executor.py`)**
   - `PaperExecutor` symuluje atomowy zakup na `buy_exchange` i sprzedaż na `sell_exchange` na wirtualnych portfelach utrzymywanych wyłącznie w pamięci RAM (domyślnie `1000 USDT` oraz `1000` jednostek każdego aktywa bazowego na każdą giełdę).
   - Wylicza wolumen `trade_size_usdt / buy_price` z kwantyzacją do `0.00000001` (`ROUND_DOWN`), nalicza prowizje taker po obu stronach i aktualizuje salda wirtualne.
5. **Zapis (`src/arb_bot/adapters/storage/sqlite_repo.py`)**
   - `SqliteRepository` asynchronicznie (`aiosqlite`) zapisuje każdy wynik egzekucji (`ExecutionResult`) do pliku `data/trades.db` w trybie **WAL** (`PRAGMA journal_mode=WAL`), zapewniając brak blokowania pętli `asyncio` oraz bezpieczne odczyty równoległe.
   - Podczas zamykania usługi `engine` aktywna transakcja jest chroniona przez `asyncio.shield`, co gwarantuje dokończenie zapisu w SQLite przed zamknięciem połączenia.

### 1.2. Zasady rygoru finansowego (`decimal.Decimal`)

W całym systemie obowiązuje bezwzględny zakaz używania typu binarnego zmiennoprzecinkowego (`float`) dla jakichkolwiek wartości finansowych (ceny, wolumeny, spready, prowizje, P&L). Reprezentacja IEEE 754 wprowadza błędy zaokrągleń (np. `0.1 + 0.2 != 0.3`), niedopuszczalne w rozliczeniach arbitrażowych.

Ochrona precyzji działa na wszystkich warstwach:

| Warstwa | Mechanizm ochrony precyzji |
| :--- | :--- |
| **Modele domenowe (`core/models.py`)** | Typ `StrictDecimal` z walidatorem `BeforeValidator(_reject_float_and_bool)` natychmiast odrzuca próby przekazania `float` lub `bool` błędem `ValueError`. Modele są zamrożone (`frozen=True`). |
| **Konfiguracja (`config/config.yaml`)** | Wszystkie parametry dziesiętne zapisywane są jako ciągi znaków (np. `"0.05"`, `"50.0"`), aby parser PyYAML nie konwertował ich do `float`. Funkcja `_parse_config_decimal()` w `engine.py` odrzuca wartości typu `float`. |
| **Serializacja JSON (Redis Streams)** | `RedisBus.serialize_quote()` serializuje wszystkie pola `Decimal` jawnie jako stringi (`str(quote.bid_price)` itd.), a `deserialize_quote()` odtwarza dokładne wartości przez `Quote.model_validate_json()`. |
| **Baza danych (`data/trades.db`)** | Wszystkie kolumny kwotowe i cenowe w tabeli `trades` mają typ `TEXT` (zapis przez `str(Decimal)`, odczyt przez `Decimal(str(val))`), co całkowicie eliminuje konwersję do SQLite `REAL` (`float64`). |
| **Audyt statyczny (`tests/test_code_standards.py`)** | Automatyczne testy AST oraz skaner tokenów blokują jakiekolwiek wywołania `float(...)` oraz literały zmiennoprzecinkowe w `src/arb_bot/core/`. |

### 1.3. Tryb Paper Trading (Shadow Mode)

Wersja **v0.1** działa wyłącznie w trybie **Shadow Mode**:

- **Prawdziwe dane rynkowe**: bot łączy się z produkcyjnymi, publicznymi strumieniami WebSocket giełd Binance i Bybit, przetwarzając realne kwotowania i mierząc rzeczywiste opóźnienia sieciowe oraz okazje arbitrażowe.
- **Zerowe ryzyko kapitałowe**: brak kluczy API, brak podpisywania żądań kryptograficznych (HMAC/Ed25519), brak połączeń z prywatnymi endpointami REST giełd. Wszystkie transakcje rozliczane są wyłącznie na wirtualnym kapitale w pamięci `PaperExecutor`.
- **Wielowarstwowe zabezpieczenie (Defense in Depth)**:
  - **Poziom kodu**: `engine.py` przerywa start wyjątkiem `ValueError`, jeśli pole `mode` w `config/config.yaml` ma wartość inną niż `"shadow"`.
  - **Poziom sieci kontenerowej (`docker-compose.yml`)**: kontenery `engine` oraz `redis` są podpięte wyłącznie do izolowanej sieci wewnętrznej `arb_internal` (`internal: true`), bez jakiegokolwiek routingu do internetu. Jedynym kontenerem z wyjściem zewnętrznym (`arb_egress`) jest `ingestor`, który odbiera wyłącznie publiczne strumienie rynkowe (read-only).

---

## 2. Cykl życia aplikacji i orkiestracja w Podmanie

Stos aplikacji składa się z trzech kontenerów zdefiniowanych w `docker-compose.yml`:
- `crypto-arb-bot_redis_1` — szyna zdarzeń Redis 7 (Alpine, bez zapisu na dysk: `--save "" --appendonly no`, `user: "999:999"`),
- `crypto-arb-bot_ingestor_1` — konektory WebSocket (`USER 10001:10001`),
- `crypto-arb-bot_engine_1` — silnik arbitrażowy i zapis do SQLite (`USER 10001:10001`).

Wszystkie kontenery są utwardzone dla **rootless Podmana**: `cap_drop: ALL`, `security_opt: [no-new-privileges:true]`, relatywne wolumeny z etykietą SELinux (`:ro,Z` dla konfiguracji oraz `:Z` dla katalogu danych).

### 2.1. Uruchomienie stosu

```bash
podman-compose --in-pod false up -d
```

> **Dlaczego flaga `--in-pod false` jest krytyczna w rootless Podmanie?**
> Domyślnie `podman-compose` może próbować umieścić wszystkie serwisy projektu w jednym współdzielonym Podzie. W Podmanie przestrzeń nazw użytkowników (`userns`) jest współdzielona na poziomie całego Poda, co powoduje konflikt, gdy kontenery aplikacyjne (`ingestor`, `engine`) wymagają `userns_mode: "keep-id:uid=10001,gid=10001"`, podczas gdy kontener `redis` używa standardowego mapowania `user: "999:999"`. Przekazanie `--in-pod false` wymusza uruchomienie każdego serwisu jako odrębnego kontenera w sieciach Compose bez współdzielonego Poda, eliminując konflikty przestrzeni użytkowników `keep-id`.

### 2.2. Weryfikacja statusu kontenerów

```bash
podman ps
```

Przykładowe sprawdzenie wszystkich kontenerów (również zatrzymanych):

```bash
podman ps -a
```

W poprawnie działającym systemie wszystkie trzy kontenery mają status `Up`, a `crypto-arb-bot_redis_1` raportuje `(healthy)` (healthcheck `redis-cli ping` co 5 s). Serwisy `ingestor` i `engine` startują dopiero po spełnieniu warunku `service_healthy` dla Redisa.

### 2.3. Chwilowe pauzowanie i wznawianie (`stop` / `start`)

Aby tymczasowo zatrzymać przetwarzanie bez usuwania kontenerów i sieci:

```bash
podman-compose --in-pod false stop
```

Wznowienie wcześniej zatrzymanych kontenerów:

```bash
podman-compose --in-pod false start
```

### 2.4. Bezpieczne zatrzymanie i usunięcie kontenerów (`down`)

Aby zamknąć aplikację oraz usunąć kontenery i sieci Compose (pliki `config/config.yaml` oraz `data/trades.db` na hoście pozostają nienaruszone):

```bash
podman-compose --in-pod false down
```

### 2.5. Szybkie przeładowanie po zmianie konfiguracji (`restart`)

Plik `config/config.yaml` jest zamontowany jako wolumen tylko do odczytu (`./config:/app/config:ro,Z`) i wczytywany podczas startu procesu.

- Po zmianie parametrów ryzyka (`risk.*`) lub prowizji (`fees.*`) wystarczy zrestartować sam silnik:

```bash
podman restart crypto-arb-bot_engine_1
```

- Po zmianie listy par (`pairs`) lub giełd (`exchanges`) należy zrestartować oba serwisy aplikacyjne:

```bash
podman restart crypto-arb-bot_ingestor_1 crypto-arb-bot_engine_1
```

---

## 3. Monitoring i diagnostyka na żywo

### 3.1. Podgląd logów aplikacji (`loguru`)

Logi strumieniowane są na `stdout`/`stderr` bez buforowania (`PYTHONUNBUFFERED=1`). Do ich podglądu na żywo używaj flagi `--tail`:

```bash
# Logi silnika decyzyjnego (sygnały, decyzje RiskManager, egzekucje PaperExecutor)
podman logs --tail 50 -f crypto-arb-bot_engine_1

# Logi ingestora (połączenia WebSocket, subskrypcje, reconnecty)
podman logs --tail 50 -f crypto-arb-bot_ingestor_1
```

> **Uwaga — różnica między Podmanem a Dockerem (`--tail` vs `-n`)!**
> W Dockerze skrót `-n 50` jest aliasem dla `--tail 50`. W Podmanie flaga `-n` oznacza **`--names`** (wyświetlanie nazwy kontenera zamiast jego ID), **nie** liczbę ostatnich linii. Użycie `podman logs -n 50` zakończy się błędem lub nieoczekiwanym zachowaniem — w Podmanie zawsze używaj pełnej flagi `--tail <liczba>`.

Najważniejsze zdarzenia w logach `engine`:
- `Bootstrapped MarketState with ... fresh quotes from Redis` — zasilenie stanu rynku najnowszymi kwotowaniami przy starcie.
- `Engine started (Shadow Mode) | ...` — potwierdzenie aktywnej konfiguracji po starcie.
- `TradeSignal detected | pair=... | route=... | spread_net_pct=...%` — wykrycie okazji przez `ArbitrageStrategy`.
- `TradeSignal blocked (exchange feed unhealthy/stale)` / `In-flight TradeSignal aborted (...)` — zadziałanie circuit breakera zdrowia WebSocketu, limitu RTT lub odrzucenie przeterminowanego kwotowania w momencie dotarcia zlecenia.
- `Signal rejected (...)` — odrzucenie sygnału przez `RiskManager` (np. przekroczony rate limit lub zbyt niski spread).
- `Paper trade executed & saved | id=... | net_pnl_usdt=...` oraz `Cumulative net profit | total_net_pnl_usdt=...` — pomyślna wirtualna egzekucja, zapis do SQLite i aktualizacja licznika zysku.

### 3.2. Inspekcja szyny zdarzeń Redis Streams

#### Weryfikacja zapełnienia i przepustowości bufora (`XLEN`)

```bash
podman exec -it crypto-arb-bot_redis_1 redis-cli XLEN market:quotes
```

Strumień `market:quotes` jest automatycznie przycinany przez `RedisBus` z parametrem `maxlen=10000` (`approximate=True`). W pracującym systemie:
- wartość rosnąca od `0` w stronę `~10000` potwierdza aktywny napływ kwotowań z `ingestor`,
- wartość `0` oznacza brak publikacji z `ingestor` (sprawdź logi `crypto-arb-bot_ingestor_1` oraz łączność sieciową).

#### Podgląd ostatniego odebranego kwotowania (`XREVRANGE`)

```bash
podman exec -it crypto-arb-bot_redis_1 redis-cli XREVRANGE market:quotes + - COUNT 1
```

Przykładowa odpowiedź zawiera ID wpisu Redis (w formacie `<timestamp_ms>-<seq>`) oraz pole `quote` ze zserializowanym obiektem JSON, w którym wszystkie ceny i wolumeny są ciągami znaków:

```text
1) 1) "1764602100123-0"
   2) 1) "quote"
      2) "{\"exchange\": \"binance\", \"symbol\": \"SOL/USDT\", \"bid_price\": \"142.51000000\", \"bid_volume\": \"18.40000000\", \"ask_price\": \"142.52000000\", \"ask_volume\": \"12.10000000\", \"timestamp_ms\": 1764602100118}"
```

Porównanie `timestamp_ms` wewnątrz JSON z bieżącym czasem uniksowym w milisekundach pozwala natychmiast ocenić opóźnienie ingestora.

#### Dodatkowa diagnostyka strumienia

```bash
# Szczegółowe metadane strumienia (pierwszy/ostatni wpis, liczba wpisów)
podman exec -it crypto-arb-bot_redis_1 redis-cli XINFO STREAM market:quotes

# Szybki test dostępności Redisa
podman exec -it crypto-arb-bot_redis_1 redis-cli PING
```

### 3.3. Inspektor rynku i portfeli na żywo (`inspect-pair` / `monitor`)

Moduł `arb_bot.services.admin` udostępnia nieblokujący inspektor CLI, który pozwala podejrzeć aktualne kwotowania, spready brutto/netto (`decimal.Decimal`) oraz status wpłat/wypłat dla wybranej pary bez zatrzymywania ani blokowania pracy silnika.

#### Uruchomienie w uruchomionym stosie Podmana (odczyt z Redis)

```bash
podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin inspect-pair RUNE/USDT
podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin inspect-pair SOL/USDT --watch --interval 2
```

#### Uruchomienie bezpośrednio z hosta (publiczne REST API giełd)

```bash
uv run python -m arb_bot.services.admin inspect-pair RUNE/USDT --live-rest
uv run python -m arb_bot.services.admin monitor SOL/USDT --live-rest --watch
```

Dostępne opcje komendy `inspect-pair` (alias `monitor`):
- `--live-rest` — wymusza bezpośrednie zapytanie publicznych endpointów REST (`PublicExchangeRestClient`) zamiast odczytu cache z Redisa (automatyczny fallback działa też wtedy, gdy Redis nie jest dostępny z hosta).
- `--watch` / `--interval <sekundy>` — cykliczne odświeżanie widoku w terminalu (domyślnie co `2 s`).
- `--redis-url <url>` — nadpisanie adresu Redis z `config/config.yaml`.

Inspektor prezentuje trzy tabele:
1. **Market Quotes (Top of Book)** — `Bid (Sell)`, `Ask (Buy)`, timestamp oraz wiek kwotowania w `ms` dla Binance i Bybit.
2. **Arbitrage Spreads (Decimal)** — wyliczony w `decimal.Decimal` spread brutto, suma prowizji taker oraz spread netto dla obu tras (`binance->bybit` i `bybit->binance`).
3. **Wallet & Transfer Status** — status `Deposit` i `Withdraw` (`Aktywne` / `Zawieszone`) dla aktywa bazowego, czas ostatniej weryfikacji oraz dokładne źródło danych (`RedisBus` / `PublicExchangeRestClient` i odpytywany endpoint REST).

---

## 4. Baza danych SQLite i analityka handlowa

### 4.1. Schemat tabeli `trades` (`data/trades.db`)

Wszystkie symulowane transakcje trafiają do bazy SQLite `data/trades.db` działającej w trybie **WAL** (`Write-Ahead Logging`), dzięki czemu zapytania analityczne `SELECT` mogą być wykonywane równolegle z pracą kontenera `engine`.

Definicja tabeli z `src/arb_bot/adapters/storage/sqlite_repo.py`:

```sql
CREATE TABLE IF NOT EXISTS trades (
    id TEXT PRIMARY KEY,           -- Format: <PAIR>:<UUID>, np. SOL/USDT:9f3c...
    timestamp_ms INTEGER NOT NULL, -- Czas wykonania w milisekundach (Unix epoch)
    pair TEXT NOT NULL,            -- Para handlowa, np. SOL/USDT
    buy_exchange TEXT NOT NULL,    -- Giełda zakupu, np. binance
    sell_exchange TEXT NOT NULL,   -- Giełda sprzedaży, np. bybit
    buy_price TEXT NOT NULL,       -- Cena zakupu (Decimal jako TEXT)
    sell_price TEXT NOT NULL,      -- Cena sprzedaży (Decimal jako TEXT)
    volume TEXT NOT NULL,          -- Wolumen aktywa bazowego (Decimal jako TEXT)
    net_pnl_usdt TEXT NOT NULL,    -- Zysk/strata netto po prowizjach (Decimal jako TEXT)
    fees_total_usdt TEXT NOT NULL, -- Łączne prowizje taker obu stron (Decimal jako TEXT)
    success INTEGER NOT NULL,      -- 1 = sukces, 0 = niepowodzenie (np. brak salda)
    error_message TEXT             -- Opcjonalny komunikat błędu przy success = 0
);
```

> **Dlaczego kolumny finansowe mają typ `TEXT`?**
> SQLite nie posiada natywnego typu `DECIMAL` o stałej precyzji — typ `REAL` to 64-bitowy binarny `float`. Zapisywanie wartości jako `TEXT` gwarantuje bezstratny zapis i odczyt dokładnych liczb `decimal.Decimal`. Z tego samego powodu **nie należy** używać funkcji SQL `SUM(net_pnl_usdt)` do precyzyjnych raportów finansowych (SQLite dokonałoby niejawnej konwersji do `REAL`) — do agregacji kwot używaj skryptu Pythona z `Decimal` (sekcja 4.3).

### 4.2. Gotowe zapytania `sqlite3`

#### Łączna liczba zapisanych zleceń (z podziałem na status)

```bash
sqlite3 data/trades.db "SELECT COUNT(*) AS total, SUM(CASE WHEN success = 1 THEN 1 ELSE 0 END) AS succeeded, SUM(CASE WHEN success = 0 THEN 1 ELSE 0 END) AS failed FROM trades;"
```

#### Statystyka zleceń per para i kierunek arbitrażu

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

#### Wyłącznie udane transakcje (`WHERE success = 1`)

Kolumna `success` w tabeli `trades` oznacza, czy próba egzekucji zakończyła się powodzeniem (`1` = udana, `0` = nieudana, powód w kolumnie `error_message`). Aby wyświetlić **wyłącznie** udane transakcje:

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

#### Historia ostatnich 20 prób egzekucji z czytelnym statusem (`UDANA` / `NIEUDANA`)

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
    CASE WHEN success = 1 THEN 'UDANA' ELSE 'NIEUDANA' END AS status,
    error_message
FROM trades
ORDER BY timestamp_ms DESC, rowid DESC
LIMIT 20;
"
```

*(Aby wyświetlić czas w strefie UTC zamiast lokalnej, usuń argument `'localtime'` z funkcji `datetime(...)`.)*

### 4.3. Precyzyjna agregacja PnL netto i prowizji w Pythonie (`Decimal`)

Poniższy jednolinijkowy skrypt uruchamiany przez `uv` wczytuje zrealizowane transakcje (`success = 1`) i sumuje `net_pnl_usdt` oraz `fees_total_usdt` z zachowaniem pełnej arytmetyki `decimal.Decimal`:

```bash
uv run python -c "import sqlite3; from decimal import Decimal; conn = sqlite3.connect('data/trades.db'); rows = conn.execute('SELECT net_pnl_usdt, fees_total_usdt FROM trades WHERE success = 1').fetchall(); pnl = sum((Decimal(r[0]) for r in rows), Decimal('0')); fees = sum((Decimal(r[1]) for r in rows), Decimal('0')); print(f'Trades: {len(rows)} | Net PnL: {pnl:.8f} USDT | Total Fees: {fees:.8f} USDT')"
```

Przykładowy wynik:

```text
Trades: 14 | Net PnL: 0.42815023 USDT | Total Fees: 1.40085630 USDT
```

### 4.4. Raport zysków na żądanie i pełny reset programu (`arb_bot.services.admin`)

Moduł `src/arb_bot/services/admin.py` udostępnia funkcje Pythonowe (`calculate_profits()`, `print_profits()`, `reset_program()`) oraz interfejs CLI do podglądu skumulowanych zysków na żądanie i pełnego czyszczenia stanu programu.

#### Wypisywanie zysków na żądanie (`profits`)

W uruchomionym środowisku Podmana:

```bash
podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin profits
```

Lokalnie (bezpośrednio przez `uv`):

```bash
uv run python -m arb_bot.services.admin profits
```

Przykładowy wydruk (wartości liczone wyłącznie w `decimal.Decimal` na podstawie tabeli `trades`):

```text
=== Crypto Arb Bot — Profit Report (Shadow Mode) ===
Total trades      : 10 (successful=10, failed=0)
Gross PnL (USDT)  : 3.9948453607800000000
Total fees (USDT) : 1.0039948453495800000
Net PnL (USDT)    : 2.9908505154304200000
Net PnL by pair   :
  - RUNE/USDT: 2.9908505154304200000 USDT
```

Dodatkowo można wymusić wypisanie bieżącego licznika zysku bezpośrednio w logach działającego silnika sygnałem `SIGUSR1`:

```bash
podman kill --signal USR1 crypto-arb-bot_engine_1
```

#### Pełny reset całego programu (`reset`)

W uruchomionym środowisku Podmana:

```bash
podman exec crypto-arb-bot_engine_1 python -m arb_bot.services.admin reset
```

Polecenie wykonuje pełny, atomowy reset:
1. Usuwa wszystkie rekordy z tabeli `trades` w `data/trades.db` i wykonuje `PRAGMA wal_checkpoint(TRUNCATE);` (zerując trwały licznik zysków).
2. Usuwa bufor strumienia `market:quotes` w Redisie (`RedisBus.clear_stream()`).
3. Wysyła sygnał `SIGHUP` do działającego procesu `Engine` (PID 1), co bez restartu kontenera zeruje `cumulative_net_pnl_usdt`, czyści `MarketState` i okno rate limitera `RiskManager` oraz przywraca początkowe wirtualne salda w `PaperExecutor`.

Przykładowy wynik:

```text
=== Crypto Arb Bot — Full Reset Complete ===
Database          : data/trades.db
Deleted trades    : 190
Profit counter    : 0 USDT
Redis stream wiped: True
Engine RAM reset  : True
```

*(Przy uruchamianiu lokalnie bez działającego Redisa dodaj flagę `--no-redis`: `uv run python -m arb_bot.services.admin reset --no-redis`. Aby zresetować sam stan w pamięci działającego silnika bez czyszczenia bazy, można wysłać `podman kill --signal HUP crypto-arb-bot_engine_1` lub zrestartować kontener `podman restart crypto-arb-bot_engine_1`.)*

---

## 5. Przewodnik konfiguracji (`config/config.yaml`)

Plik `config/config.yaml` steruje zarówno usługą `ingestor`, jak i `engine`.

> **Zasada formatowania YAML:** Wszystkie wartości dziesiętne (`min_spread_pct`, `default_trade_size_usdt`, prowizje `fees.*`) **muszą być ujęte w cudzysłowy** (np. `"0.05"`). Zapisanie liczby bez cudzysłowu sprawi, że PyYAML zinterpretuje ją jako `float`, co zostanie celowo zablokowane przez `_parse_config_decimal()` przy starcie silnika.

### 5.1. Pełna referencja parametrów

```yaml
# Tryb działania - w v0.1 dozwolona jest wyłącznie wartość "shadow"
mode: "shadow"

# Lista aktywnych giełd (minimum 2 dla strategii arbitrażowej)
exchanges:
  - "binance"
  - "bybit"

# Monitorowane pary w znormalizowanym formacie BASE/QUOTE
pairs:
  - "SOL/USDT"
  - "LINK/USDT"
  - "ARB/USDT"
  - "RUNE/USDT"
  - "ZEN/USDT"
  - "UNI/USDT"
  - "RENDER/USDT"

# Parametry strategii i zarządzania ryzykiem
risk:
  min_spread_pct: "0.05"          # Minimalny spread NETTO w % (po prowizjach obu stron)
  max_quote_age_ms: 2000          # Maksymalny wiek kwotowania w ms względem zegara hosta
  max_trades_per_min: 10          # Limit transakcji w przesuwnym oknie 60 sekund
  default_trade_size_usdt: "25.0" # Nominalna wartość pojedynczej transakcji w USDT
  pair_cooldown_ms: 5000          # Minimalny odstęp między transakcjami na tej samej parze
  same_quote_cooldown_ms: 30000   # Blokada powtórzeń na tej samej trasie, gdy cena kupna LUB sprzedaży stoi w miejscu
  failure_cooldown_ms: 30000      # Cooldown trasy po nieudanej próbie egzekucji / blokadzie feedu
  enforce_wallet_transfer_checks: true  # Blokuje handel na parach z zawieszonymi wpłatami/wypłatami

# Parametry realizmu rynkowego i circuit breakera symulacji
simulation:
  enabled: true
  use_l2_orderbook: true          # Subskrypcja L2 (@depth20@100ms / orderbook.50) i wycena po głębokości księgi
  quote_refresh_interval_ms: 0    # 0 = zakaz sztucznego odświeżania timestampów stojących kwotowań
  max_ws_rtt_ms: 1500             # Pułap RTT (ms) wyzwalający circuit breaker WebSocket i blokadę giełdy
  require_healthy_feeds: true     # Wymaga świeżej, zdrowej telemetrii WS dla obu giełd przed egzekucją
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

# Opcjonalna sekcja prowizji taker (ułamki dziesiętne: "0.001" = 0.1% = 10 bps)
# Jeśli pominięta, silnik używa domyślnie default_taker_fee: "0.001" dla każdej giełdy.
fees:
  default_taker_fee: "0.001"
  exchanges:
    binance: "0.001"
    bybit: "0.001"

# Ścieżka pliku bazy SQLite (można nadpisać zmienną środowiskową DB_PATH)
storage:
  db_path: "data/trades.db"

# Konfiguracja szyny Redis Streams (url można nadpisać zmienną REDIS_URL)
redis:
  url: "redis://redis:6379/0"
  stream: "market:quotes"
```

Szczegółowy opis kluczowych parametrów:

| Parametr | Typ w YAML | Domyślnie | Opis i wpływ na działanie systemu |
| :--- | :--- | :--- | :--- |
| `pairs` | `list[str]` | `SOL/USDT`, `LINK/USDT`, `ARB/USDT` | Lista par subskrybowanych przez `ingestor` (L2 `@depth20@100ms` / `orderbook.50` przy włączonym `simulation.use_l2_orderbook`, w przeciwnym razie `@bookTicker` / `orderbook.1`) i inicjalizowanych w portfelach `PaperExecutor`. |
| `risk.min_spread_pct` | `str` (`Decimal`) | `"0.05"` | Minimalny wymagany **spread netto w procentach** (`0.05` oznacza `0.05%`, czyli `5 bps` ponad sumę prowizji obu giełd). Przy domyślnych prowizjach `0.1% + 0.1% = 0.20%` oznacza to wymagany spread brutto co najmniej `0.25%`. |
| `risk.max_quote_age_ms` | `int` | `2000` | Maksymalny dopuszczalny wiek kwotowania w milisekundach. Starsze kwotowania są odrzucane przez `MarketState.is_quote_fresh()` jako nieaktualne (*stale*). |
| `risk.max_trades_per_min` | `int` | `10` | Twardy limit liczby przepuszczonych transakcji w przesuwnym oknie 60 000 ms (`RiskManager`). Chroni przed nadmiernym obrotem przy gwałtownej zmienności. |
| `risk.default_trade_size_usdt` | `str` (`Decimal`) | `"50.0"` | Wielkość pojedynczego zlecenia w USDT. `PaperExecutor` wylicza z niej wolumen aktywa bazowego (`trade_size_usdt / buy_price`). |
| `risk.enforce_wallet_transfer_checks` | `bool` | `true` | Określa, czy sygnały mają być blokowane przy zawieszonych wpłatach/wypłatach (`TradeSignal blocked (wallet transfers suspended)`). W trybie `shadow` ustawienie `false` umożliwia symulację na parach z zablokowanymi transferami (np. `RUNE/USDT`); poza trybem `shadow` kontrola jest zawsze wymuszana. |
| `risk.same_quote_cooldown_ms` | `int` | `30000` | Blokuje powtórne uderzenie tej samej trasy, jeśli cena `buy_price` **lub** `sell_price` nie zmieniła się od poprzedniej udanej transakcji (zapobiega wielokrotnemu handlowaniu przeciwko tej samej stojącej ofercie w Shadow Mode). |
| `simulation.quote_refresh_interval_ms` | `int` | `0` | Interwał sztucznego odświeżania stojących BBO. W trybie produkcyjnym musi wynosić `0`, aby `max_quote_age_ms` odrzucał zamrożone/opóźnione strumienie. |
| `simulation.max_ws_rtt_ms` | `int` | `1500` | Maksymalne dopuszczalne RTT (w ms) dla WebSocketu i REST. Przekroczenie progu wyzwala reconnect w `ingestorze` oraz blokadę giełdy w `engine`. |
| `simulation.require_healthy_feeds` | `bool` | `true` | Wymusza fail-closed w `HybridLatencyModel`: brak świeżej telemetrii zdrowia WS (starszej niż `telemetry_ttl_ms`) lub flaga `healthy=false` blokuje nowe sygnały i przerywa zlecenia in-flight. |
| `fees.default_taker_fee` | `str` (`Decimal`) | `"0.001"` | Domyślna stawka prowizji taker jako ułamek (`"0.001"` = `0.1%`). Wykorzystywana zarówno w kalkulacji spreadu netto (`ArbitrageStrategy`), jak i w rozliczeniu portfela (`PaperExecutor`). |
| `fees.exchanges.<name>` | `str` (`Decimal`) | *(brak — fallback do `default_taker_fee`)* | Nadpisanie stawki taker dla konkretnej giełdy (np. niższy tier VIP na Binance lub Bybit). |

### 5.2. Wskazówki kalibracyjne

#### Tryb rygorystyczny (produkcyjny Shadow Mode)

Stosowany do wiarygodnej oceny realnej rentowności strategii na żywym rynku:

```yaml
risk:
  min_spread_pct: "0.05"          # Zysk netto min. +0.05% po opłatach (rozważ "0.10" na bufor poślizgu)
  max_quote_age_ms: 2000          # Rygorystyczne okno świeżości danych (2 s)
  max_trades_per_min: 10          # Kontrolowana częstotliwość egzekucji
  default_trade_size_usdt: "50.0" # Konserwatywny rozmiar pozycji

fees:
  default_taker_fee: "0.001"      # Standardowe 0.10% taker na giełdach spot (0.20% round-trip)
  exchanges:
    binance: "0.001"
    bybit: "0.001"
```

#### Tryb testowy (weryfikacja potoku decyzyjnego i zapisu w SQLite)

Na płynnych rynkach CEX–CEX realny spread netto przekraczający `0.25%` brutto pojawia się stosunkowo rzadko (zwykle podczas skoków zmienności). Aby szybko przetestować działanie potoku na żywych danych bez czekania na anomalię rynkową:

1. **Test potoku decyzyjnego z tymczasowym progiem testowym**:
   Gdy `min_spread_pct` jest ustawione jako wartość `<= 0` (np. `"-0.25"`), zarówno `ArbitrageStrategy`, jak i `RiskManager` przepuszczają sygnały spełniające skonfigurowany próg, co pozwala wymusić zapisy w `data/trades.db` bez zmiany prowizji.
   > **Uwaga bezpieczeństwa:** Gdy `min_spread_pct > 0` (np. `"0.001"` lub `"0.05"`), `RiskManager.validate()` ściśle wymusza `spread_net_pct > 0` oraz `estimated_profit_usdt > 0`, gwarantując brak stratnych transakcji.

2. **Wymuszenie wirtualnych zleceń i weryfikacja zapisu w `data/trades.db`**:
   Aby sygnały przeszły również przez bezpiecznik `RiskManager` i zapisały wiersze w SQLite bez modyfikowania kodu źródłowego, tymczasowo wyzeruj prowizje taker i ustaw minimalny dodatni próg spreadu:

```yaml
risk:
  min_spread_pct: "0.0001"        # Minimalny dodatni spread (0.0001%) przechodzący RiskManager
  max_quote_age_ms: 5000          # Szersze okno na czas testu
  max_trades_per_min: 5           # Ograniczenie liczby testowych wpisów w bazie
  default_trade_size_usdt: "50.0"

fees:
  default_taker_fee: "0.0"        # Tymczasowe wyzerowanie opłat na czas testu end-to-end
```

Po zapisaniu zmian przeładuj silnik:

```bash
podman restart crypto-arb-bot_engine_1
```

Po potwierdzeniu wpisów w `data/trades.db` **bezwzględnie przywróć** wartości rygorystyczne (`min_spread_pct: "0.05"`, prowizje `"0.001"`) i ponownie uruchom `podman restart crypto-arb-bot_engine_1`.

---

## 6. Rozwiązywanie problemów (Troubleshooting)

### 6.1. Komunikaty `Skipping stale buy/sell quote`

**Objaw:** W logach debugowych silnika pojawiają się wpisy:
```text
Skipping stale buy quote | pair=ARB/USDT | exchange=bybit | ts=...
```

**Przyczyna:**
Giełdowe strumienie top-of-book (`@bookTicker` na Binance, `orderbook.1` na Bybit) działają zdarzeniowo — wysyłają komunikat dopiero wtedy, gdy zmieni się najlepsza cena bid/ask lub jej wolumen. Na mniej płynnych parach (np. `ARB/USDT`) lub w okresach niskiej zmienności arkusz L1 na jednej z giełd może pozostać niezmieniony dłużej niż `2000 ms`. Wówczas `MarketState.is_quote_fresh()` uznaje ostatnie znane kwotowanie za przestarzałe (`current_time_ms - quote.timestamp_ms > max_quote_age_ms`). Dodatkową przyczyną bywa rozjazd zegara systemowego hosta względem czasu UTC giełd.

**Rozwiązanie:**
1. Sprawdź synchronizację czasu NTP na hoście:
   ```bash
   timedatectl status
   ```
   Upewnij się, że `System clock synchronized: yes`.
2. Skalibruj `risk.max_quote_age_ms` w `config/config.yaml`:
   - Dla par o wysokiej płynności (`SOL/USDT`): `1500`–`2000` ms.
   - Dla par o mniejszej aktywności L1 (`ARB/USDT`, `LINK/USDT`): zwiększ próg do `3000`–`5000` ms i przeładuj silnik (`podman restart crypto-arb-bot_engine_1`). Pamiętaj, że zbyt wysokie okno (np. `> 10000 ms`) zwiększa ryzyko fałszywych sygnałów opartych na nieaktualnej cenie.

### 6.2. Ostrzeżenie `SIGTERM failed ... resorting to SIGKILL` przy zamykaniu ingestora

**Objaw:** Podczas wykonywania `podman-compose --in-pod false down` lub `stop` dla kontenera `ingestor` Podman czeka 10 sekund, po czym wyświetla ostrzeżenie o nieudanym `SIGTERM` i zabija proces sygnałem `SIGKILL`.

**Przyczyna:**
Proces Pythona uruchomiony bezpośrednio jako **PID 1** wewnątrz kontenera podlega specjalnej semantyce sygnałów jądra Linux (PID 1 ignoruje sygnały bez jawnie zarejestrowanego handlera, a dodatkowo podczas zamykania `asyncio.TaskGroup` otwarte połączenie WebSocket może oczekiwać na zakończenie ramki zamykającej `close handshake` dłużej niż timeout Podmana).

**Metody zapobiegania:**
1. **Dodanie procesu `init` w `docker-compose.yml` (zalecane):**
   Dodaj `init: true` w definicji serwisów `ingestor` oraz `engine`. Podman uruchomi wówczas lekki proces init (`catatonit`) jako PID 1, który niezawodnie przekazuje sygnały `SIGTERM`/`SIGINT` do procesu Pythona i sprząta procesy zombie:
   ```yaml
   services:
     ingestor:
       init: true
       # ...
     engine:
       init: true
       # ...
   ```
2. **Obsługa sygnałów w pętli `asyncio`:**
   Usługi `ingestor.py` i `engine.py` rejestrują handlery `loop.add_signal_handler(sig, _handle_shutdown, sig)` dla `SIGINT` i `SIGTERM`. Jeśli zamykanie gniazda WebSocket w `feed.disconnect()` blokuje się po stronie zdalnego serwera, upewnij się, że operacja `ws.close()` jest wykonywana z krótkim limitem czasu (np. `asyncio.wait_for(..., timeout=2.0)`) lub użyj `podman stop -t 15 crypto-arb-bot_ingestor_1`, aby dać pętli zdarzeń więcej czasu na czyste zamknięcie.

### 6.3. Problem z uprawnieniami wolumenu `data/` w rootless Podmanie

**Objaw:** Kontener `crypto-arb-bot_engine_1` przerywa pracę z błędem `PermissionError`, `sqlite3.OperationalError: attempt to write a readonly database` lub `unable to open database file` przy próbie zapisu do `/app/data/trades.db` (albo plików `trades.db-wal` / `trades.db-shm`).

**Przyczyna:**
Kontener `engine` uruchamia się jako nieuprzywilejowany użytkownik `appuser` (`UID 10001`, `GID 10001`) z mapowaniem `userns_mode: "keep-id:uid=10001,gid=10001"`. Jeśli katalog `./data` lub istniejący plik `data/trades.db` na hoście należy do innego UID w przestrzeni nazw użytkownika rootless Podmana (np. utworzony wcześniej z innym mapowaniem lub przez innego użytkownika), proces wewnątrz kontenera nie ma praw zapisu.

**Rozwiązanie:**
Nadaj właściwe uprawnienia wewnątrz przestrzeni nazw użytkownika Podmana za pomocą `podman unshare` (nie używaj zwykłego `sudo chown`, które zmienia właściciela w głównej przestrzeni nazw hosta zamiast w mapowaniu rootless):

```bash
podman unshare chown -R 10001:10001 data
```

Dodatkowo upewnij się, że w `docker-compose.yml` montowanie wolumenu zachowuje flagę SELinux `:Z`:

```yaml
volumes:
  - ./data:/app/data:Z
```

Po korekcie uprawnień zrestartuj silnik:

```bash
podman restart crypto-arb-bot_engine_1
```

---

## 7. Narzędzia deweloperskie i testy

Zależności projektu zarządzane są wyłącznie przez **`uv`** (`uv sync`, `uv add`).

### 7.1. Uruchamianie zestawu testów jednostkowych i integracyjnych

```bash
uv run pytest -v
```

Zestaw testów (75 testów) weryfikuje:
- kontrakty modeli i portów (`tests/test_core_contracts.py`),
- logikę ingestora, konektorów WebSocket i bootstrapu Redisa (`tests/test_phase2a_ingestor.py`),
- integrację silnika, `MarketState`, `RiskManager` i `SqliteRepository` (`tests/test_phase2b_engine.py`),
- dwukierunkowy arbitraż i asymetryczne prowizje (`tests/test_bidirectional_arbitrage.py`),
- symulację opóźnień, głębokości L2, poślizgu, częściowych wykonań i rebalansingu (`tests/test_realistic_simulation.py`),
- reguły giełdowe, blokadę zawieszonych portfeli, circuit breaker zdrowia feedu, spójność L2 i konsumpcję płynności (`tests/test_realistic_market.py`),
- kompatybilność rozszerzonej listy par i precyzję sub-centową (`tests/test_subcent_and_pairs.py`),
- raportowanie zysków na żądanie i pełny reset programu (`tests/test_admin_and_reset.py`),
- arytmetykę `Decimal` z precyzją ≥ 8 miejsc po przecinku (`tests/test_math.py`),
- progi ryzyka, świeżość kwotowań i rate limiter (`tests/test_risk.py`),
- wirtualną egzekucję i rozliczanie prowizji w `PaperExecutor` (`tests/test_paper_executor.py`),
- statyczny audyt standardów kodu (`tests/test_code_standards.py`).

### 7.2. Weryfikacja braku zmiennych i wywołań `float`

Szybka weryfikacja z poziomu powłoki (brak wyniku oznacza brak naruszeń):

```bash
grep -rn "float(" src/arb_bot/core/
```

Pełny audyt statyczny (wykrywający zarówno wywołania `float(...)`, jak i literały zmiennoprzecinkowe typu `0.05` oraz niedozwolone importy standardowego modułu `logging` zamiast `loguru`):

```bash
uv run pytest tests/test_code_standards.py -v
```

### 7.3. Przebudowa obrazów kontenerowych po zmianach w kodzie

Po każdej modyfikacji kodu w `src/arb_bot/` lub zależności w `pyproject.toml` / `uv.lock` przebuduj obrazy i odtwórz kontenery:

```bash
# Przebudowa obrazów na podstawie Containerfile
podman-compose build

# Zatrzymanie starych kontenerów i uruchomienie stosu z nowymi obrazami
podman-compose --in-pod false down
podman-compose --in-pod false up -d
```

W razie potrzeby wymuszenia czystej przebudowy bez warstwy cache:

```bash
podman-compose build --no-cache
podman-compose --in-pod false up -d
```
