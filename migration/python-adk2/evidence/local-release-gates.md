# Python ADK 2.0 Local Release-Gate Evidence

Generated on 2026-07-31 in the local Docker Compose rehearsal environment.
This evidence proves local release-candidate behavior; it does not substitute for
the production write freeze, production-shaped load test, manual authority
decision, or 72-hour stabilization window.

## Passed evidence

| Area | Result | Evidence or command |
|---|---:|---|
| Legacy HTTP contracts | 26/26 scenarios; 110/110 routes | `http-differential-python.json` |
| WebSocket contracts | 13/13 captured; 3/3 extended lifecycle | `websocket-differential-python.json` |
| Tenant authorization | 9/9 live resource families | `authorization-matrix.json` plus repository, object, job, memory, and WebSocket isolation tests |
| Python logical suite | 444 passed | `pytest --run-integration --no-cov -q` |
| PostgreSQL migrations/query plans | passed | `tests/integration/test_postgres.py` |
| Ruff | passed | `ruff check src tests scripts` |
| mypy strict | passed | `mypy src scripts` |
| Next.js production build | passed | `npm run build` |
| Next.js static/mobile render smoke | passed | mobile, home/projects, desktop-upload suites |
| Electron smoke | passed | scanner, local projects, renderer UI |
| Legacy CLI adapter health smoke | passed | `npm run smoke:cli-health` |
| OpenSpec | strict validation passed | `openspec validate migrate-backend-to-python-adk2 --strict` |

The Compose rehearsal also verified PostgreSQL/pgvector and MinIO health,
one-shot Alembic migration, web and workflow-worker readiness, legacy HTTP and
WebSocket gateway ports, and repeated web-container replacement without loss of
durable PostgreSQL state.

## Open release blockers

1. Coverage policy remains red: the complete 444-test run reports **76.71%**
   against the declared 90% threshold. The threshold was not lowered.
2. `local-performance.json` records excellent absolute local latency and zero
   errors, but four relative HTTP comparisons fail because the empty SQLite
   baseline is roughly 1 ms. A production-shaped fixed dataset and workload are
   still required before changing or accepting that policy.
3. Production-only gates remain unexecuted: write freeze, immutable production
   backup, final import/reconciliation, manual authority decision, 72-hour
   stabilization, and legacy retirement.
4. The legacy TypeScript backend and all existing data remain intact. No
   deletion or canonical-path replacement was performed.
