# syntax=docker/dockerfile:1.7

ARG PYTHON_IMAGE=python:3.12.13-slim-bookworm
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.12.0

FROM ${UV_IMAGE} AS uv
FROM ${PYTHON_IMAGE} AS base

COPY --from=uv /uv /uvx /usr/local/bin/
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy
WORKDIR /app

FROM base AS dependency-base
COPY backend-python/pyproject.toml backend-python/uv.lock backend-python/README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-install-project

FROM dependency-base AS development
COPY backend-python/src ./src
COPY backend-python/tests ./tests
COPY backend-python/scripts ./scripts
COPY backend-python/Makefile ./
COPY next-lobster-platform/public/claw_profile ./claw_profile
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked
ENV PATH="/app/.venv/bin:$PATH"
EXPOSE 3001 9101 9102
CMD ["shrimpcrab", "web"]

FROM base AS production-builder
COPY backend-python/pyproject.toml backend-python/uv.lock backend-python/README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-install-project --no-editable
COPY backend-python/src ./src
COPY backend-python/migrations ./migrations
COPY backend-python/alembic.ini ./
COPY next-lobster-platform/public/claw_profile ./claw_profile
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-editable

FROM ${PYTHON_IMAGE} AS production
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/app/.venv/bin:$PATH"
RUN groupadd --system --gid 10001 shrimpcrab \
    && useradd --system --uid 10001 --gid shrimpcrab --home-dir /nonexistent shrimpcrab
WORKDIR /app
COPY --from=production-builder --chown=shrimpcrab:shrimpcrab /app/.venv /app/.venv
COPY --from=production-builder --chown=shrimpcrab:shrimpcrab /app/migrations /app/migrations
COPY --from=production-builder --chown=shrimpcrab:shrimpcrab /app/alembic.ini /app/alembic.ini
COPY --from=production-builder --chown=shrimpcrab:shrimpcrab /app/claw_profile /app/claw_profile
USER shrimpcrab
EXPOSE 3001 9101 9102
CMD ["shrimpcrab", "web"]
