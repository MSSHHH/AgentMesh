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

## Feishu Workflow Gateway

The workflow worker runs a Feishu WebSocket channel by default. It accepts
`im.message.receive_v1` events for an Agent or Team integration, normalizes the
message, deduplicates it with the Feishu event id, and converts it into a
durable `workflow.execute` job. The worker posts an acknowledgement and the
terminal result back to the original Feishu message; `批准`/`拒绝` can resume
a pending approval. WebSocket reconnects are managed by the channel gateway;
the HTTP callback remains available as a fallback and for challenge tests.

For deployment, configure the app ID and app secret in the Agent/Team Feishu
card, enable the bot and subscribe the Feishu app to
`im.message.receive_v1`. WebSocket mode does not require a public HTTPS
callback URL. Set `SHRIMPCRAB_FEISHU__WEBSOCKET_ENABLED=false` only when you
want to operate the legacy HTTP callback path. The existing `webhook_secret`
field is treated as Feishu's Encrypt Key by the WebSocket channel.
