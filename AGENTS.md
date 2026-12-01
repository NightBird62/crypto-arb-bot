# Zasady projektu (Crypto Arb Bot)

## Bezpieczeństwo i zakres (v0.1)
- Wersja 1 działa WYŁĄCZNIE w trybie Shadow Mode (Paper Trading).
- Zakaz dodawania prawdziwych kluczy API, podpisywania zleceń i wysyłania realnych transakcji.

## Standardy kodu
- Python 3.11+, typowanie statyczne, pełne wsparcie dla asyncio.
- Do cen, wolumenów, prowizji i P&L używaj WYŁĄCZNIE decimal.Decimal (zakaz float).
- Zakaz blokującego I/O wewnątrz pętli asyncio (używaj aiosqlite, aiohttp, websockets).
- Logowanie wyłącznie przez loguru.

## Narzędzia i uruchamianie
- Zależności zarządzane wyłącznie przez uv (uv add, uv sync).
- Testy uruchamiane przez uv run pytest.
- Kontenery działają pod rootless Podmanem.

## Ochrona architektury
- Zakaz modyfikowania src/arb_bot/core/models.py oraz src/arb_bot/core/interfaces.py bez wyraźnej zgody użytkownika.
- Przeczytaj docs/ARCHITECTURE.md i docs/PLAN.md przed rozpoczęciem pracy.
