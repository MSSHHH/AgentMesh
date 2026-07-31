# Python ADK 2.0 Backend Architecture

The migration separates product contracts from runtime libraries:

```text
Next.js / Electron
        |
  HTTP + WebSocket compatibility
        |
  Stateless FastAPI web role
        |
        +-- PostgreSQL control plane
        +-- immutable object/snapshot store
        +-- durable workflow + memory job queues
                    |
          +---------+----------+
          |                    |
 workflow-worker         memory-worker
          |                    |
 DSL -> neutral IR       Project Memory pipeline
          |                    |
 Google ADK adapter      pgvector + evidence/versioning
          |
 Agent process harness
 (Codex/Claude/OpenCode/OpenClaw/Hermes/Coze)
```

The Workflow DSL remains the public, versioned product contract. It is
validated and normalized into a project-owned intermediate graph. The Google
ADK adapter is an execution backend, so frontend types, persistence, migration,
and API responses do not depend on ADK classes.

Workflow state, activations, attempts, checkpoints, interrupts, events, replay
cursors, chat sessions, tea-party sessions, and job leases live in PostgreSQL.
Worker processes can therefore restart without making a web process the owner
of long-running work.

Agent workspaces are immutable snapshots stored through an object-store
contract. Workers hydrate private runtime directories, run argv-based
subprocesses with environment allowlists and process-tree cancellation, collect
artifacts, then retain diagnostic workspaces instead of deleting user data.

Project Memory is asynchronous. Chat and Workflow activations retrieve ranked,
token-bounded evidence through a tenant-scoped gateway and delimit it as
untrusted data. Completion commits first, then publishes durable curation work.
The memory worker preserves source hashes, provenance, supersession,
confidence, embedding generations, and project-deletion fences.

The legacy TypeScript backend remains available only as a rollback authority
until production stabilization is accepted. Its removal is intentionally not
part of the reversible implementation step.
