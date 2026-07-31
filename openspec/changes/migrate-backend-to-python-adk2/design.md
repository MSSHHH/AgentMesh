## Context

See [proposal.md](./proposal.md) for motivation and the capability specs under [`specs/`](./specs/) for behavioral requirements.

The current backend is an Express/TypeScript application of roughly 20,000 lines. It owns twelve route groups, two WebSocket channels, eighteen SQLite tables, filesystem-backed workspaces, heterogeneous Agent CLI invocation, and a custom workflow executor. Workflow state is primarily in memory while terminal execution data is written to JSON files. Cancellation changes execution state but cannot consistently terminate all descendant processes, and repeated graph nodes overwrite earlier node output.

The existing frontend is a Next.js/TypeScript client with a React Flow Workflow DSL editor. It depends directly on current HTTP paths, JSON shapes, JWT behavior, a chat WebSocket protocol, and a `workflow_event` envelope. Those are migration contracts, not implementation details.

The Project Memory implementation already exists as a Python 3.12 service using FastAPI, PostgreSQL, pgvector, LangMem, pytest, and Testcontainers. It should be reused rather than translated or independently redesigned.

ADK 2.0 is a young dependency. Its graph runtime is useful, but product contracts and durable product records cannot depend directly on ADK classes, serialized state, or event payloads.

External coding Agents require a real local working directory and operating-system processes. Durable object storage can replace permanent server workspaces, but it cannot eliminate temporary worker disk.

## Goals / Non-Goals

**Goals:**

- Reach one Python backend codebase with independently runnable web, workflow-worker, and memory-worker roles.
- Preserve the existing frontend, desktop shell, Workflow DSL `1.0`, HTTP API, JWT, and WebSocket contracts through cutover.
- Compile the product Workflow DSL into ADK 2.0 graphs behind an anti-corruption layer.
- Make workflow progress, events, interrupts, jobs, artifacts, and memory durable across process restarts.
- Move authoritative structured data to PostgreSQL and durable file content to an object-storage abstraction.
- Make Agent process execution cancellable, bounded, isolated, observable, and idempotent.
- Provide a staged, testable migration with an explicit acceptance boundary and rollback before writes reopen.

**Non-Goals:**

- Rewriting the Next.js frontend, React Flow editor, or Electron desktop shell in Python.
- Introducing Workflow DSL `2.0` or changing the visual editor during backend migration.
- Replacing Codex, Claude Code, OpenCode, OpenClaw, Hermes, or Coze with native ADK LLM agents.
- Making ADK events, sessions, or nodes public API or frontend types.
- Building active-active multi-region scheduling or a general-purpose workflow engine beyond product DSL requirements.
- Replacing LangMem or redesigning the Project Memory extraction and retrieval algorithms.
- Requiring Vertex AI, Google Cloud, Kubernetes, or a specific object-storage vendor.

## Decisions

### 1. Use a modular Python backend with separate process roles

The migration will create a Python 3.12 package under `backend-python/` while the legacy `backend/` remains available for differential testing. After cutover, the legacy backend is removed and the Python directory becomes the canonical `backend/`.

```text
backend-python/
├── pyproject.toml
├── uv.lock
├── alembic.ini
├── migrations/
├── src/shrimpcrab/
│   ├── contracts/
│   ├── api/
│   ├── domains/
│   │   ├── auth/
│   │   ├── agents/
│   │   ├── projects/
│   │   ├── conversations/
│   │   ├── market/
│   │   ├── social/
│   │   ├── providers/
│   │   └── integrations/
│   ├── workflow/
│   ├── harness/
│   ├── storage/
│   ├── memory/
│   ├── persistence/
│   └── observability/
└── tests/
    ├── contract/
    ├── unit/
    ├── integration/
    ├── migration/
    ├── e2e/
    └── eval/
```

Logical roles:

```text
shrimpcrab web
  ├── HTTP API
  └── chat/workflow WebSocket endpoints

shrimpcrab workflow-worker
  ├── workflow jobs
  ├── chat Agent jobs
  └── external process supervision

shrimpcrab memory-worker
  └── extraction, curation, indexing, deletion, and reindex jobs
```

The web role is stateless apart from connection-local buffers. Local development may run the same ASGI application on the legacy HTTP and WebSocket ports; production terminates both behind one reverse proxy. Authoritative chat and workflow progress is stored durably, so WebSocket delivery does not depend on a particular web process.

**Why:** A shared package prevents contract, authorization, and persistence duplication while separate roles isolate long-running subprocess and memory workloads from request handling.

**Alternatives considered:**

- Keep a TypeScript control plane and add Python sidecars: lower initial effort but creates a permanent dual-language backend and duplicate contracts.
- Split each domain into a microservice: increases deployment and consistency complexity without current scale or team pressure.
- Big-bang replacement in the existing `backend/` directory: makes differential testing and rollback unnecessarily difficult.

### 2. Keep product contracts framework-independent

Pydantic models are the canonical backend representation for HTTP payloads, WebSocket envelopes, and Workflow DSL. JSON Schema/OpenAPI artifacts generated from those models are checked into or generated during CI, and TypeScript compatibility tests validate the existing frontend types against them.

```text
Frontend Workflow DSL / API calls
                │
                ▼
       Pydantic product contracts
                │
        ┌───────┴────────┐
        ▼                ▼
  HTTP / WebSocket   DSL compiler
                         │
                         ▼
                  ADK runtime adapter
```

The compiler and event projector form an anti-corruption layer:

- Product DSL nodes and edges compile to internal ADK nodes and edges.
- ADK state remains internal.
- ADK events are projected into stable product events.
- Product execution records remain queryable without reconstructing ADK internals.

**Why:** ADK can be upgraded or replaced without changing the visual editor, frontend types, or persisted product model.

**Alternatives considered:**

- Store and expose ADK objects directly: less adapter code but creates vendor lock-in and unstable public contracts.
- Make TypeScript types canonical: forces the Python backend to depend on frontend source layout and weakens runtime validation.

### 3. Compile Workflow DSL `1.0` into ADK 2.0

Compilation is deterministic and side-effect free:

```text
raw DSL
  │
  ├── schema validation
  ├── graph validation
  │    ├── required start/end
  │    ├── stable unique IDs
  │    ├── edge validity
  │    ├── reachability
  │    ├── cycle limits
  │    └── join analysis
  ▼
normalized intermediate graph
  │
  ├── insert explicit join/barrier nodes where required
  ├── attach execution limits
  ├── bind product Agent references
  └── bind condition routers
  ▼
ADK graph
```

Mapping:

| Product DSL | Internal runtime |
|---|---|
| `start` | graph start |
| `agent` | custom/function node calling the Agent Harness |
| `condition` | deterministic router node |
| `end` | finalizer/end node |
| normal edge | graph edge |
| `yes`/`no` edge | conditional route |
| multiple outgoing edges | fan-out |
| multiple required incoming edges | explicit join/barrier |
| back edge | bounded loop |

Product Agent nodes do not become native ADK `LlmAgent` instances. They invoke external Agent harnesses. Native ADK LLM nodes may be added later only for directly hosted model steps.

Conditions no longer inspect Chinese or English failure keywords. A node result uses a structured envelope:

```json
{
  "text": "...",
  "route": "yes",
  "artifacts": [],
  "metrics": {}
}
```

A condition first consumes a validated `route` from the upstream result. If the workflow requires semantic classification and no route is present, an internal single-turn router produces a schema-constrained `yes` or `no` result from the condition definition and bounded upstream context. Invalid routing follows an explicitly compiled safe default or fails visibly.

**Why:** This preserves DSL `1.0` while eliminating heuristic routing and making joins and loops explicit.

**Alternatives considered:**

- Replace the DSL with ADK source/configuration: breaks the product editor and stored team templates.
- Preserve keyword routing indefinitely: compatible with current implementation but nondeterministic across languages and prompts.
- Use an LLM to choose every next node: wastes tokens and reintroduces probabilistic orchestration.

### 4. Separate product execution data from ADK session data

ADK Session/Event state is runtime implementation data. Product execution tables are the control-plane source of truth:

```text
workflow_execution
├── workflow_definition_snapshot
├── node_activation
│   └── node_attempt
├── workflow_event
├── checkpoint
├── interrupt
├── pending_message
├── artifact_reference
└── execution_job
```

Important identities:

```text
execution_id
  └── activation_id       # one visit to a graph node
        └── attempt       # retry of that activation
```

The idempotency identity for external work is:

```text
execution_id + node_id + activation_id + attempt + operation
```

Each execution owns a sequence counter. Persisting a state transition increments the counter and inserts the corresponding product event in the same transaction.

ADK checkpoints reference product execution and activation IDs. Large state and binary values are never placed in ADK session state; they use artifact references.

**Why:** A node can execute repeatedly in a loop, retries are distinct from loop activations, and product history must survive ADK upgrades.

**Alternatives considered:**

- Use only ADK sessions: insufficient for ACLs, product queries, compatibility, audit, and version-independent history.
- Keep one row per node: overwrites repeated activations and cannot explain retries.

### 5. Use PostgreSQL as the durable coordination boundary

PostgreSQL stores control-plane data, workflow runtime data, job leases, outbox events, and Project Memory/pgvector data. Logical database schemas separate ownership:

```text
control_plane.*
workflow_runtime.*
project_memory.*
```

SQLAlchemy 2 models and Alembic migrations manage platform schemas. Existing Project Memory migrations are incorporated without rewriting their history.

Jobs use an at-least-once lease model:

```text
queued job
   │ SELECT ... FOR UPDATE SKIP LOCKED
   ▼
leased(job, owner, expires_at)
   │
   ├── heartbeat extends lease
   ├── completion commits result
   └── expired lease becomes recoverable
```

The system does not claim exactly-once execution. It combines at-least-once delivery with activation identities, idempotency records, and side-effect reconciliation.

State transitions and their outbox/event records commit atomically. PostgreSQL notification may wake web or worker processes, but notification is never the durable source; consumers always replay from tables.

**Why:** This avoids adding Redis/Celery solely for queues, supports transactional publication, and reuses the database already required by Project Memory.

**Alternatives considered:**

- Redis plus Celery: mature queueing but adds another state system and cannot atomically commit product rows and queue publication without an outbox anyway.
- In-memory asyncio queues: fast but lose work and cannot coordinate multiple workers.
- Temporal: powerful durability but overlaps ADK orchestration and adds a second workflow programming model.

### 6. Project stable events through an ordered outbox

Runtime callbacks write product state and an ordered `workflow_event` in one database transaction. A projector converts internal runtime events into existing `WorkflowEventDelta` payloads and publishes them to connected clients.

```text
ADK/node event
      │
      ▼
runtime adapter
      │ transaction
      ├── update execution/activation
      └── insert workflow_event(seq=N)
                    │
                    ▼
             WebSocket projector
                    │
          ┌─────────┴─────────┐
          ▼                   ▼
      live delivery       replay after cursor
```

Clients without cursor support continue to receive live events and poll execution state as they do now. Cursor-based replay is added compatibly; event IDs and sequences let clients deduplicate duplicate delivery.

Chat output follows the same durable-event pattern, preventing a web process restart from losing already committed Agent output.

**Why:** Database replay makes WebSocket delivery horizontally scalable and restart safe.

**Alternatives considered:**

- Broadcast only from in-memory event emitters: current behavior is fast but loses events on disconnect and binds clients to a process.
- Expose raw ADK events: breaks compatibility and leaks internal state.

### 7. Centralize external process execution in a Process Supervisor

Agent adapters only construct validated invocation specifications. A shared Process Supervisor owns lifecycle:

```text
Agent adapter
   └── InvocationSpec
       ├── executable + argv (never shell string)
       ├── cwd
       ├── allowlisted environment
       ├── timeout/output limits
       ├── invocation identity
       └── redaction set
              │
              ▼
        Process Supervisor
       ├── process group/job object
       ├── async stdout/stderr drains
       ├── heartbeat
       ├── graceful termination
       ├── forced tree termination
       └── structured result
```

Unix launches a new process session and terminates the process group. Windows uses process-group/job-object behavior where available and a validated `taskkill /T /F` fallback. Cancellation is two-phase: graceful signal, bounded grace period, then forced tree termination.

Invocation output is streamed through bounded buffers. Full output beyond database limits is stored as an artifact. Secrets are injected from an allowlist and redacted before event persistence, logging, and artifact creation.

Adapters preserve runtime-specific behavior for Codex, Claude Code, OpenCode, OpenClaw, Hermes, and Coze behind one contract. Health checks and fallback handoffs remain explicit.

**Why:** Subprocess correctness is the highest operational risk and must not be reimplemented per adapter or workflow node.

**Alternatives considered:**

- Invoke CLIs directly inside ADK nodes: duplicates cancellation, logging, and security logic.
- Shell command strings: easier to construct but introduce quoting and injection risks.
- Run Agent processes in the API process: long work and child trees threaten request availability.

### 8. Use durable object storage plus ephemeral execution workspaces

`ArtifactStore` and `WorkspaceStore` define content operations. Implementations:

- `LocalStore` for development and single-machine tests.
- `S3CompatibleStore` for production, covering S3, MinIO, or compatible providers.

Project and run content use immutable snapshot manifests:

```text
Project snapshot manifest
├── snapshot_id
├── parent_snapshot_id
├── path → content hash/object key
├── created_by
└── created_at
```

Worker flow:

```text
lease activation
      │
      ▼
create private temp directory
      │
hydrate immutable input snapshot
      │
run Agent process locally
      │
scan allowed changes and artifacts
      │
upload content by hash
      │
commit manifest + artifact references
      │
cleanup temp directory
```

Object keys are generated server-side and tenant scoped. User paths remain normalized relative paths. Archive extraction rejects traversal, unsafe drive paths, escaping symlinks, and special files.

Marketplace sources remain immutable. Agent solo, project, and workflow-run snapshots have separate identities and cannot be mutated by aliasing the same directory.

**Why:** External CLIs retain normal filesystem semantics while durable content is independent of one worker.

**Alternatives considered:**

- Permanent shared network filesystem: simple POSIX behavior but weak portability and still couples data to mounted infrastructure.
- Store file blobs in PostgreSQL: transactional but poor for large archives, media, and workspace snapshots.
- Object storage without materialization: incompatible with coding CLIs that require real directories and Git operations.

### 9. Integrate Project Memory as a module and worker, not a remote microservice

The existing memory code is moved into the unified package behind a stable `MemoryGateway`. API and workflow code enqueue jobs or call bounded retrieval through the gateway; curation and indexing remain in the memory-worker role.

```text
before eligible Agent activation
  → scoped retrieval
  → rank/fuse/pack to token budget
  → inject delimited untrusted context

after eligible durable outcome
  → enqueue evidence references
  → extract
  → curate/version
  → embed/index
```

Memory stores evidence references rather than duplicating large artifacts. Retrieval always includes tenant and project scope. Project deletion first revokes retrieval, then schedules durable cleanup of memory rows, embeddings, evidence links, and pending jobs.

Memory retrieval failure degrades according to node policy and never falls back to unscoped results. Retrieved memory is delimited as untrusted evidence and cannot alter graph routing, authorization, or system instructions.

**Why:** One package removes HTTP contract duplication while separate worker execution preserves workload isolation and reuse of the existing tested implementation.

**Alternatives considered:**

- Keep a separately deployed memory HTTP service permanently: supports independent ownership but adds network failure and duplicate auth/contracts without a separate team.
- Fold curation into workflow completion transactions: increases latency and couples primary completion to LLM/embedding availability.

### 10. Enforce tenant scope in repositories and storage keys

Authentication resolves a `Principal` containing user/tenant identity and system capabilities. Domain services pass that principal to tenant-scoped repositories; repositories do not expose unscoped private-data methods to request code.

Provider credentials are encrypted at rest with an environment-managed master key or external secret manager and decrypted only for a specific authorized invocation. Logs and public errors use structured redaction.

Filesystem and object access validates both logical ownership and resolved path containment. Authorization occurs before signed URL generation or object reads.

**Why:** Route-only authorization is easy to omit during a large migration; persistence and storage boundaries provide defense in depth.

**Alternatives considered:**

- Copy route-level checks from Express: preserves behavior but repeats the current risk across every handler.
- Database row-level security in the first migration: strong isolation but materially complicates background system principals and migration debugging. Repository enforcement is required initially; RLS can be added later without changing contracts.

### 11. Preserve API behavior with differential contract tests

Before porting, the legacy backend is exercised to capture normalized fixtures for every route and WebSocket message family:

```text
same request fixture
   ├── legacy TypeScript backend → normalized result A
   └── Python backend            → normalized result B
                                      │
                                      ▼
                            semantic compatibility diff
```

Normalization excludes intentionally nondeterministic values such as generated IDs and timestamps while verifying their format and relationships. Side effects are asserted against isolated databases and storage, not ignored.

The current frontend runs unchanged against the Python backend in end-to-end tests. Critical runtime tests use real PostgreSQL and object-storage-compatible test services. Agent adapters use deterministic fixture executables for lifecycle tests plus opt-in installed-CLI smoke tests.

ADK is pinned to an exact tested release. A runtime conformance suite covers compilation, branching, joins, loops, recovery, interrupt/resume, and event projection so dependency upgrades cannot silently alter product semantics.

**Why:** The legacy implementation contains implicit behavior that source translation alone will miss.

**Alternatives considered:**

- Rely only on rewritten unit tests: risks encoding new behavior instead of detecting compatibility drift.
- Manually test the frontend after completion: too late and not repeatable.

### 12. Use a write-frozen acceptance boundary instead of long-term dual write

Implementation proceeds incrementally, but final stateful cutover uses a maintenance window:

```text
build and test Python backend
        │
shadow safe reads / differential tests
        │
freeze user writes
        │
final SQLite export
        │
PostgreSQL import + reconciliation
        │
start Python roles
        │
acceptance tests with isolated test tenant
        ├── fail → restore legacy routing, unfreeze legacy writes
        └── pass → declare acceptance, open Python writes
```

The acceptance boundary occurs before normal writes reopen. Until acceptance, rollback does not require reverse replication because no user mutation is accepted by the new system. After acceptance, PostgreSQL and object storage are authoritative; rollback means deploying the previous Python release, not returning to SQLite.

**Why:** Dual writing SQLite and PostgreSQL would introduce distributed consistency work solely for migration and make failure semantics harder to prove.

**Alternatives considered:**

- Big-bang cutover without shadow comparison: shortest process but highest compatibility risk.
- Long-running dual write: supports live rollback but requires conflict handling and exactly the consistency machinery this change is trying to simplify.
- Route individual mutable domains independently: cross-domain foreign keys, auth, files, and conversations make mixed authoritative stores unsafe.

## Risks / Trade-offs

- **[ADK 2.0 changes behavior or API]** → Pin an exact release, isolate it behind compiler/runtime adapters, and require runtime conformance tests before upgrades.
- **[Full backend migration has a large blast radius]** → Keep the legacy backend runnable, port vertical slices, run differential contracts continuously, and cut over only after full acceptance gates pass.
- **[Implicit legacy behavior is missed]** → Capture route, WebSocket, database, and filesystem fixtures before implementation; treat unexplained diffs as failures.
- **[At-least-once recovery repeats an external side effect]** → Use activation identities, idempotency records, reconciliation hooks, and explicit non-retryable classifications.
- **[A process survives cancellation]** → Track OS process groups, apply graceful and forced tree termination, and mark unresolved processes orphaned instead of falsely reporting clean cancellation.
- **[WebSocket replay increases database load]** → Index events by execution and sequence, page replay, bound retention, and use notifications only as wake-up hints.
- **[Object storage increases local and deployment complexity]** → Ship a behavior-compatible local provider and S3-compatible production provider with the same contract suite.
- **[Large workspace hydration increases latency]** → Use immutable content-addressed manifests, reuse cached blobs safely, and transfer only missing content.
- **[SQLite values do not map cleanly to PostgreSQL]** → Make transformations explicit, retain raw export snapshots, and block cutover on reconciliation discrepancies.
- **[Provider credentials leak through Agent output]** → Minimize injected secrets, encrypt at rest, redact before persistence, and test echo and crash paths.
- **[Memory becomes a hidden availability dependency]** → Keep extraction asynchronous and make retrieval degradation explicit and tenant safe.
- **[Maintenance window is operationally inconvenient]** → Keep the write freeze short by rehearsing export/import and reconciliation against production-sized snapshots.
- **[Running legacy and Python backends during development costs more]** → Accept temporary duplication to make the final single-backend state safer and reversible.

## Migration Plan

### Phase 0: Freeze and capture contracts

1. Inventory all HTTP routes, status codes, JSON shapes, authentication rules, upload/download behavior, WebSocket messages, and runtime environment variables.
2. Capture golden request/response and WebSocket fixtures from the legacy backend.
3. Export Workflow DSL `1.0` as a canonical schema and collect representative linear, parallel, conditional, cyclic, project-handoff, and fallback workflows.
4. Capture representative SQLite and workspace fixtures, including Windows/WSL path cases.
5. Define cutover acceptance metrics and the exact rollback boundary.

### Phase 1: Establish the Python foundation

1. Create the Python package, locked dependencies, formatting, type checking, testing, and container entry points.
2. Add PostgreSQL schemas, migration tooling, tenant-scoped repositories, configuration, structured logging, tracing, and health/readiness checks.
3. Add local and S3-compatible storage implementations with shared contract tests.
4. Add the compatibility ASGI shell and verify existing frontend connection behavior.
5. Pin ADK 2.0 and run a focused spike proving compile, join, loop, event, cancellation boundary, interrupt, and resume behavior.

### Phase 2: Build one complete workflow vertical slice

1. Implement Workflow DSL validation and normalized intermediate graph.
2. Implement the ADK compiler, runtime adapter, product execution model, event outbox, and worker lease.
3. Implement the Process Supervisor and one deterministic fixture Agent adapter.
4. Execute one workflow through HTTP, worker, artifact storage, WebSocket, polling, cancellation, restart, and replay.
5. Make this slice pass contract, integration, and failure-injection tests before expanding.

### Phase 3: Port Agent runtimes and chat

1. Port Codex, Claude Code, OpenCode, OpenClaw, Hermes, and Coze adapters behind the common harness.
2. Port runtime health checks, provider environment construction, cross-platform path handling, output streaming, fallback handoff, and process-tree termination.
3. Move chat invocations to durable worker jobs and project compatible chat events through WebSocket.
4. Run fixture-process tests on all platforms and opt-in real CLI smoke tests where installed.

### Phase 4: Port the control plane

1. Port auth, users, agents, providers, projects, conversations, teams/architectures, deliverables, market, social, uploads, integrations, and runtime health as domain slices.
2. For each slice, pass differential HTTP tests and unchanged-frontend end-to-end flows before considering it complete.
3. Preserve stable IDs and credential continuity.
4. Remove any temporary compatibility shim only when no captured contract depends on it.

### Phase 5: Integrate workspace storage and Project Memory

1. Convert project and run directories into snapshot manifests and artifact references.
2. Implement worker hydration, change collection, durable commit, cleanup, and recovery.
3. Move the existing Project Memory modules and migrations into the unified package without changing validated algorithms.
4. Connect scoped retrieval, bounded injection, asynchronous extraction, deletion, and existing evaluations.

### Phase 6: Rehearse data migration and shadow verification

1. Build deterministic SQLite/workspace export and PostgreSQL/object import tools.
2. Run migration repeatedly against copied datasets and production-sized synthetic data.
3. Reconcile counts, IDs, relationships, timestamps, hashes, JSON values, credentials, artifacts, and execution history.
4. Shadow safe reads and compare normalized legacy and Python results.
5. Run load, restart, lease-expiry, storage-failure, cancellation, and recovery tests.

### Phase 7: Cut over

1. Announce maintenance and freeze user writes.
2. Stop background mutation producers and record the legacy high-water mark.
3. Take immutable SQLite and workspace backups.
4. Run final migration and reconciliation.
5. Start Python web, workflow-worker, and memory-worker roles against the migrated stores.
6. Run acceptance tests using an isolated test tenant while normal writes remain frozen.
7. If any gate fails, stop Python roles, restore legacy routing, verify the unchanged legacy high-water mark, and reopen legacy writes.
8. If all gates pass, declare acceptance, route all traffic to Python, and reopen writes.

### Phase 8: Stabilize and retire legacy code

1. Monitor errors, lease recovery, queue age, WebSocket lag, subprocess orphans, storage failures, and memory quality.
2. Retain immutable migration backups for the configured acceptance period.
3. Remove the TypeScript backend, SQLite runtime, terminal JSON persistence, and migration-only comparison infrastructure.
4. Rename/promote the Python backend to the canonical `backend/`, update deployment and operational documentation, and archive the OpenSpec change.

## Open Questions

- Which S3-compatible production provider will be used first? The design and contract remain provider-neutral.
- What retention periods apply to workflow events, temporary snapshots, deleted-project tombstones, and migration backups? Defaults can be configured after deployment requirements are known.
- Which exact ADK 2.x patch release passes the conformance spike? The selected version will be pinned in the lockfile and recorded in the implementation notes.
- Is the first production target a single host with containers or multiple worker hosts? Both use the same roles and durable coordination model; only deployment sizing differs.
