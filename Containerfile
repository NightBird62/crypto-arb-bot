# syntax=docker/dockerfile:1
FROM docker.io/library/python:3.13-slim-bookworm AS builder

COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --no-dev

COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

FROM docker.io/library/python:3.13-slim-bookworm AS runtime

LABEL org.opencontainers.image.title="crypto-arb-bot" \
      org.opencontainers.image.description="CEX-CEX Crypto Arbitrage Bot (v0.1 Shadow Mode / Paper Trading)" \
      org.opencontainers.image.version="0.1.0"

RUN groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid appgroup --create-home --shell /usr/sbin/nologin appuser \
    && mkdir -p /app/data /app/config \
    && chown -R appuser:appgroup /app

WORKDIR /app

COPY --from=builder --chown=appuser:appgroup /app/.venv /app/.venv
COPY --chown=appuser:appgroup config ./config

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

USER 10001:10001

CMD ["python", "-m", "arb_bot.services.engine"]
