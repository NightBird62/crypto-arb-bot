# Architektura systemu (v0.1 – Shadow Mode)

## Model
- Arbitraż międzygiełdowy CEX-CEX: Binance i Bybit.
- Pary startowe: SOL/USDT, LINK/USDT, ARB/USDT.
- Architektura heksagonalna (Porty i Adaptery) + Event-Driven.

## Serwisy
1. redis: Szyna zdarzeń (Redis Streams, strumień market:quotes).
2. ingestor: WebSocket do giełd, normalizacja danych do Quote i publikacja na Redis.
3. engine: Konsumpcja Quote, utrzymanie MarketState, sprawdzanie RiskManager, wirtualna egzekucja przez PaperExecutor i zapis w SQLite.
