# ShrimpCrab Python Backend

This directory is the staged Python 3.12 replacement for the legacy TypeScript backend. During migration, it remains independently runnable as `backend-python/`; after cutover and stabilization it becomes the canonical `backend/`.

The package uses `uv` for Python selection, locking, environments, and commands:

```bash
uv sync --frozen
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
```

To run the stateless ASGI app on the ports already used by the unchanged frontend:

```bash
uv run shrimpcrab legacy-local
# HTTP:      http://127.0.0.1:3002
# WebSocket: ws://127.0.0.1:3003
```

Tests are separated by responsibility:

- `unit`: isolated domain and utility behavior;
- `contract`: HTTP, WebSocket, DSL, storage, and adapter contracts;
- `integration`: PostgreSQL, object storage, ADK, and process integration;
- `migration`: SQLite/workspace export, import, and reconciliation;
- `e2e`: unchanged-client product journeys;
- `evaluation`: deterministic Agent and memory quality checks.
