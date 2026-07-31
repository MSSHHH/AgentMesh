## Why

The current TypeScript backend combines product APIs, WebSocket delivery, filesystem management, external Agent CLI processes, and a custom in-memory workflow executor, making durable execution, restart recovery, cancellation, and multi-user isolation difficult to evolve safely. Migrating the backend to Python now allows the platform to consolidate with the existing Python Project Memory implementation and adopt ADK 2.0's graph workflow runtime while preserving the current frontend product contract.

## What Changes

- Replace the Express/TypeScript backend with a Python backend that preserves the frontend-facing HTTP routes, JSON payloads, JWT behavior, error semantics, and WebSocket messages.
- Replace the custom workflow scheduler with an ADK 2.0-backed runtime compiled from the existing framework-independent Workflow DSL.
- Add durable workflow execution state, node activation history, ordered events, checkpoints, interrupts, retries, cancellation, and restart recovery.
- Replace ad-hoc Agent CLI process handling with a Python process runtime that provides streaming output, timeout enforcement, process-tree cancellation, workspace isolation, and idempotent side-effect execution.
- Replace SQLite and terminal workflow JSON files with PostgreSQL-backed product, workflow-runtime, and memory persistence, including a verified migration path for existing data.
- Introduce durable workspace and artifact storage with tenant-scoped references and ephemeral worker execution directories instead of treating a single server directory as the durable source of truth.
- Integrate the existing Python Project Memory implementation into the unified Python backend package while retaining an independently runnable memory worker.
- Keep the Next.js/TypeScript frontend, React Flow editor, Workflow DSL product contract, and Electron desktop shell; generated/shared schemas will prevent contract drift across Python and TypeScript.
- **BREAKING**: Backend deployment, process management, database provisioning, migrations, environment variables, and operational runbooks change from Node.js/SQLite to Python/PostgreSQL with separate API and worker process roles.
- **BREAKING**: The legacy TypeScript backend, SQLite runtime, and disk-only workflow execution records are removed only after compatibility, migration, and rollback gates pass.

## Capabilities

### New Capabilities

- `backend-api-compatibility`: Defines compatibility requirements for replacing the backend without requiring frontend changes, including HTTP, authentication, uploads, downloads, errors, chat WebSocket, and workflow WebSocket contracts.
- `workflow-runtime`: Defines Workflow DSL validation and compilation, graph execution, branching, fan-out/fan-in, loops, node activation history, events, retry, cancellation, interrupt/resume, recovery, and execution limits.
- `agent-process-runtime`: Defines safe execution of Codex, Claude Code, OpenCode, OpenClaw, Hermes, Coze, and other external Agent runtimes with streaming, isolation, timeout, cancellation, and idempotency guarantees.
- `durable-platform-persistence`: Defines PostgreSQL persistence, tenant isolation, transactional job leasing, schema migration, and verified SQLite data migration requirements.
- `workspace-artifact-storage`: Defines durable project snapshots, artifact references, upload/download authorization, ephemeral execution workspaces, path safety, and storage-provider portability.
- `project-memory-integration`: Defines when project memory is retrieved, injected, extracted, curated, and isolated within workflow and project lifecycles while reusing the existing Python memory implementation.

### Modified Capabilities

None. The repository does not yet contain baseline OpenSpec capability specifications; the capabilities above establish the behavioral contracts for this migration.

## Impact

- Affected backend areas include all current routes and services under `backend/src`, database schema and migrations, workflow execution, WebSocket delivery, Agent CLI adapters, workspace handling, uploads, integrations, deployment configuration, smoke tests, and operational documentation.
- A new Python package and process entry points will serve the API, workflow worker, and memory worker from shared contracts and persistence modules.
- PostgreSQL with pgvector becomes required durable infrastructure; production workspace and artifact data require an object-storage-compatible provider, while local development may use a filesystem provider.
- ADK 2.0 is isolated behind a Workflow DSL compiler and runtime adapter so ADK types and event payloads do not become frontend or product persistence contracts.
- Existing SQLite data and disk-backed workflow records require export, transformation, reconciliation, cutover, and rollback procedures before the TypeScript backend is retired.
- Contract, migration, integration, failure-recovery, cross-platform subprocess, end-to-end, and Agent evaluation coverage become release gates for the cutover.
