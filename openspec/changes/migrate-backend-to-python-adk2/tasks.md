## 1. Capture Legacy Contracts and Acceptance Gates

- [x] 1.1 Generate an inventory of every legacy HTTP route, method, authentication rule, status code, request field, response field, content type, and side effect.
- [x] 1.2 Capture normalized success and failure fixtures for every HTTP route group against an isolated legacy database and workspace.
- [x] 1.3 Capture chat and workflow WebSocket connection, message, ping/pong, error, close, and reconnect fixtures used by the current frontend.
- [x] 1.4 Export a canonical Workflow DSL `1.0` JSON Schema and collect valid and invalid fixtures for linear, parallel, conditional, cyclic, handoff, and fallback workflows.
- [x] 1.5 Create representative SQLite fixtures covering all eighteen tables, timestamps, booleans, JSON strings, foreign keys, password hashes, and orphan detection.
- [x] 1.6 Create representative workspace fixtures covering uploads, archives, artifacts, symlinks, traversal attempts, Windows paths, WSL paths, and large files.
- [x] 1.7 Document measurable compatibility, migration reconciliation, performance, recovery, and rollback acceptance gates.

## 2. Establish the Python Backend Foundation

- [x] 2.1 Scaffold `backend-python/` as a Python 3.12 `uv` project with the `src/shrimpcrab` package and unit, contract, integration, migration, end-to-end, and evaluation test suites.
- [x] 2.2 Configure formatting, linting, strict type checking, test coverage, dependency locking, and CI commands with a passing empty-project baseline.
- [x] 2.3 Add validated configuration models for web, worker, database, storage, JWT, encryption, Agent runtime, ADK, memory, CORS, limits, and retention settings.
- [x] 2.4 Implement structured logging, correlation IDs, secret redaction, OpenTelemetry hooks, and content-capture controls with tests.
- [x] 2.5 Implement ASGI application factories and CLI entry points for `web`, `workflow-worker`, and `memory-worker` roles.
- [x] 2.6 Implement liveness, readiness, dependency health, graceful startup, and graceful shutdown behavior for every role.
- [x] 2.7 Add Python development and production container images plus Compose services for PostgreSQL/pgvector, object storage, web, workflow worker, and memory worker.
- [x] 2.8 Add a local launcher that preserves the legacy HTTP and WebSocket ports while using the stateless Python ASGI application.

## 3. Build Durable PostgreSQL Persistence

- [x] 3.1 Configure SQLAlchemy 2, psycopg3, connection pooling, transaction boundaries, and Alembic for PostgreSQL with Testcontainers integration tests.
- [x] 3.2 Create `control_plane`, `workflow_runtime`, and `project_memory` schemas and enable required PostgreSQL extensions through idempotent migrations.
- [x] 3.3 Port users, agents, caves, conversations, messages, teams, team members, team runs, and team run steps into normalized control-plane models and migrations.
- [x] 3.4 Port projects, market agents and versions, providers, deliverables, integrations, social posts, comments, likes, and follows into control-plane models and migrations.
- [x] 3.5 Implement tenant-scoped repository interfaces that require a principal for private reads and mutations, with cross-tenant denial tests.
- [x] 3.6 Implement transaction-scoped outbox records so authoritative mutations and dispatch/event publication commit atomically.
- [x] 3.7 Implement background job records with `SKIP LOCKED` acquisition, exclusive leases, heartbeat renewal, completion, retry classification, and expired-lease recovery.
- [x] 3.8 Implement provider credential envelope encryption, key rotation metadata, invocation-scoped decryption, and redaction tests.
- [x] 3.9 Add database indexes and verified query plans for existing ownership lookups, conversations, project execution artifacts, available jobs, lease expiry, and outbox publication.

## 4. Build Workspace and Artifact Storage

- [x] 4.1 Define `ArtifactStore` and `WorkspaceStore` contracts for authorized upload, download, metadata, versioning, deletion, snapshot, hydration, and integrity checks.
- [x] 4.2 Implement and contract-test `LocalStore` without exposing host paths through public responses.
- [x] 4.3 Implement and contract-test an S3-compatible store with multipart upload, content hashes, bounded retries, and cleanup of incomplete uploads.
- [x] 4.4 Implement immutable project and workflow snapshot manifests with parent identity, normalized paths, content hashes, and tenant ownership.
- [x] 4.5 Implement server-generated object identities and authorization checks before object read, signed download, mutation, or deletion.
- [x] 4.6 Implement path normalization and containment for POSIX, Windows, WSL, archive entries, symlinks, hard links, and special files with adversarial tests.
- [x] 4.7 Implement worker workspace hydration into private temporary directories with safe content-addressed blob caching.
- [x] 4.8 Implement workspace change scanning, ignored-path rules, artifact collection, upload, metadata commit, recovery, and cleanup.
- [x] 4.9 Implement project deletion orchestration that revokes access immediately and schedules storage, execution, and memory cleanup without mutating marketplace sources.

## 5. Define Compatible API and Event Contracts

- [x] 5.1 Create canonical Pydantic models for HTTP requests, responses, errors, pagination, JWT claims, uploads, downloads, and shared identifiers.
- [x] 5.2 Create canonical Pydantic models for chat WebSocket and workflow `WorkflowEventDelta` envelopes, event identities, sequences, and replay cursors.
- [x] 5.3 Create canonical Pydantic models for Workflow DSL `1.0` and generate JSON Schema/OpenAPI artifacts.
- [x] 5.4 Add CI checks that compare generated schemas with existing TypeScript frontend types and fail on unreviewed contract drift.
- [x] 5.5 Implement JWT verification compatible with valid legacy tokens and port registration, login, current-user, password-hash, and authorization behavior.
- [x] 5.6 Implement common HTTP error mapping, validation errors, CORS, request limits, correlation IDs, and safe internal-error handling.
- [x] 5.7 Implement streaming upload, download, preview, archive, filename, media-type, range, and size-limit behavior against the storage abstraction.
- [x] 5.8 Build a differential test runner that sends the same fixture to legacy and Python backends and compares normalized responses plus isolated side effects.

## 6. Prove and Isolate ADK 2.0

- [x] 6.1 Evaluate available ADK 2.x patch releases against Python 3.12 and pin the first release that passes the project conformance spike.
- [x] 6.2 Prove graph creation, function/custom nodes, branching, fan-out, explicit joins, bounded loops, state deltas, events, cancellation boundaries, interrupts, and resume in isolated ADK integration tests.
- [x] 6.3 Record unsupported or unstable ADK behavior and implement project-owned adapter boundaries or explicit fail-fast checks for each gap.
- [x] 6.4 Implement an ADK runtime adapter interface so no API, product model, storage model, or frontend contract imports ADK types.
- [x] 6.5 Add an upgrade conformance suite that must pass before changing the pinned ADK version.

## 7. Compile Workflow DSL into the Runtime

- [x] 7.1 Implement DSL schema validation with actionable errors for versions, node types, branches, bindings, concurrency, timeout, and iteration limits.
- [x] 7.2 Implement graph validation for unique IDs, required start/end nodes, edge references, reachability, safe termination, cycle limits, and unsupported shapes.
- [x] 7.3 Implement a normalized intermediate graph independent of ADK and cover canonical serialization with golden tests.
- [x] 7.4 Compile start, end, linear sequence, and single Agent nodes into the ADK adapter.
- [x] 7.5 Compile fan-out and insert explicit join/barrier semantics for active incoming branches.
- [x] 7.6 Compile bounded back edges while preserving separate activation identities for repeated node visits.
- [x] 7.7 Implement structured node result envelopes containing text, route, artifact references, metrics, and safe diagnostic metadata.
- [x] 7.8 Implement condition routing from validated `yes`/`no` results and a schema-constrained semantic router without legacy keyword heuristics.
- [x] 7.9 Implement safe default or explicit failure behavior for invalid condition results and prove workflows never silently stall.
- [x] 7.10 Add compiler tests for every accepted and rejected DSL fixture captured in Phase 1.

## 8. Implement the Durable Workflow Runtime

- [x] 8.1 Create workflow definition snapshot, execution, activation, attempt, checkpoint, interrupt, pending message, event, artifact reference, and idempotency models, including indexes and verified query plans for execution lookup and event sequence.
- [x] 8.2 Implement transactional execution creation that atomically persists the DSL snapshot and publishes one recoverable workflow job.
- [x] 8.3 Implement activation and attempt lifecycle transitions without overwriting prior loop visits or retries.
- [x] 8.4 Implement per-execution monotonic event sequencing and atomic state-plus-event persistence.
- [x] 8.5 Implement workflow-worker job acquisition, heartbeat, progress commit, completion, failure classification, and expired-lease recovery.
- [x] 8.6 Implement runtime state packing that passes bounded task context, selected upstream results, memory context, and artifact references without embedding large content.
- [x] 8.7 Implement workflow timeout and cancellation propagation that prevents new activations and waits for process termination or records an orphan explicitly.
- [x] 8.8 Implement durable interrupt creation, authorized response validation, pending-message handling, and exactly-once continuation.
- [x] 8.9 Implement checkpoint and ADK event reconstruction sufficient to resume from the last committed boundary after worker restart.
- [x] 8.10 Implement terminal result aggregation, artifact finalization, deliverable projection, and immutable execution querying.
- [x] 8.11 Add failure-injection tests for crashes before and after every durable workflow transition.

## 9. Implement Event Projection and WebSocket Replay

- [x] 9.1 Implement the product event projector from internal workflow events to legacy-compatible `WorkflowEventDelta` payloads.
- [x] 9.2 Implement database-backed WebSocket subscription authorization by user, project, conversation, and channel.
- [x] 9.3 Implement ordered live delivery, cursor replay, paging, duplicate identity preservation, and transition from replay to live events.
- [x] 9.4 Implement legacy-compatible ping/pong, malformed-frame handling, error envelopes, close behavior, and reconnect behavior.
- [x] 9.5 Implement bounded retention and cleanup for workflow and chat events without deleting events still required by active replay windows.
- [x] 9.6 Run captured frontend WebSocket fixtures and unchanged hook-level tests against the Python service.

## 10. Implement the Agent Process Runtime

- [x] 10.1 Define a common Agent harness contract and `InvocationSpec` using executable plus argv, authorized cwd, allowlisted environment, limits, identity, and redaction set.
- [x] 10.2 Implement asynchronous stdout/stderr draining, ordered bounded streaming, large-output artifact externalization, exit classification, and structured results.
- [x] 10.3 Implement Unix process-session creation, graceful group termination, forced group termination, and orphan detection tests.
- [x] 10.4 Implement Windows process-tree termination with validated job/process-group behavior and `taskkill /T /F` fallback tests.
- [x] 10.5 Implement invocation timeouts, cancellation races, worker shutdown draining, heartbeat, and untracked-child prevention.
- [x] 10.6 Implement stable invocation idempotency records and reconciliation for lost completion acknowledgements.
- [x] 10.7 Implement allowlisted secret injection and redact secrets from streams, logs, events, diagnostics, and artifacts before persistence.
- [x] 10.8 Create deterministic fixture executables that simulate streaming, failure, hangs, descendants, secret echo, oversized output, and partial side effects.
- [x] 10.9 Port Codex invocation, health checks, session behavior, workspace arguments, provider configuration, and smoke tests.
- [x] 10.10 Port Claude Code invocation, health checks, session behavior, workspace arguments, provider configuration, and smoke tests.
- [x] 10.11 Port OpenCode invocation, health checks, session behavior, workspace arguments, provider configuration, and smoke tests.
- [x] 10.12 Port OpenClaw invocation, state/config materialization, Windows/WSL behavior, health checks, fallback behavior, and smoke tests.
- [x] 10.13 Port Hermes and Coze invocation, health checks, provider behavior, fallback behavior, and smoke tests.
- [x] 10.14 Add a harness compatibility suite that every current and future Agent adapter must pass.

## 11. Deliver the Workflow Vertical Slice

- [x] 11.1 Port `generate-dsl` behavior and validate generated DSL through the canonical Pydantic validator.
- [x] 11.2 Implement compatible workflow execute, list executions, get execution, and cancel endpoints.
- [x] 11.3 Connect execution creation to leased workflow jobs, ADK compilation, fixture Agent execution, artifacts, product events, polling, and WebSocket delivery.
- [x] 11.4 Reproduce and pass linear handoff, parallel handoff, condition branch, project handoff, and CLI fallback smoke scenarios.
- [x] 11.5 Add end-to-end tests for loop convergence, loop limit, join failure, timeout, cancellation, interrupt/resume, worker crash, replay, and duplicate job delivery.
- [x] 11.6 Verify the current project workflow UI runs unchanged against the Python vertical slice.

## 12. Port Chat and Conversation Runtime

- [x] 12.1 Implement durable chat session and Agent invocation jobs instead of owning long-lived child state in a WebSocket process.
- [x] 12.2 Port chat start, message, stop, ping, persistence, Agent output, completion, and error behavior to the compatible WebSocket contract.
- [x] 12.3 Port conversation CRUD, message ordering, message metadata, export, pin, archive, and ownership behavior.
- [x] 12.4 Implement chat event replay and state reconciliation after WebSocket or web-process restart.
- [x] 12.5 Port tea-party session, turn, message, stop, participant, runtime workspace, and fallback behavior.
- [x] 12.6 Run current Agent page, conversation, chat upload, stop, reconnect, and tea-party flows unchanged against Python.

## 13. Port Control-Plane Domains

- [x] 13.1 Port Agent CRUD, adoption, configuration, avatar, chat assets, skills, caves, move, test, and ownership behavior with differential tests.
- [x] 13.2 Port Provider CRUD, credential handling, runtime health, model configuration, and authorization with differential tests.
- [x] 13.3 Port Project CRUD, open, file listing, preview, edit, move, delete, archive, download, and deliverable review behavior with differential tests.
- [x] 13.4 Port Architecture, team membership, team template, duplication, adoption, and binding behavior with differential tests.
- [x] 13.5 Port Market listing, detail, versions, publish, unpublish, download, duplicate detection, and immutable-source behavior with differential tests.
- [x] 13.6 Port Social feed, posts, comments, likes, follows, visibility, counters, soft deletion, and ownership behavior with differential tests.
- [x] 13.7 Port general upload/import, manifest validation, archive safety, platform detection, and marketplace import behavior with differential tests.
- [x] 13.8 Port Feishu and other integration CRUD, callbacks, public URL behavior, secret handling, and authorization with differential tests.
- [x] 13.9 Port profile and remaining compatibility routes, including any legacy aliases still used by frontend or desktop clients.
- [x] 13.10 Run every captured HTTP fixture against both backends and resolve all unexplained response or side-effect differences.

## 14. Integrate Project Memory

- [x] 14.1 Move the existing Project Memory source, tests, evaluations, and migration history into `src/shrimpcrab/memory` without changing validated behavior.
- [x] 14.2 Adapt memory configuration, database access, metrics, and lifecycle to shared backend infrastructure while preserving a separate memory-worker entry point.
- [x] 14.3 Implement a tenant-scoped `MemoryGateway` for bounded retrieval and durable asynchronous job publication, including vector/filter indexes and verified query plans for memory search.
- [x] 14.4 Inject ranked, token-bounded, provenance-bearing memory as delimited untrusted context before eligible chat and workflow Agent activations.
- [x] 14.5 Enqueue extraction from eligible durable chat, workflow, review, and artifact outcomes without delaying primary completion.
- [x] 14.6 Preserve extraction idempotency, evidence links, memory versions, supersession, disputes, confidence, and embedding generations through retries.
- [x] 14.7 Implement immediate retrieval revocation plus durable memory, evidence, embedding, and pending-job cleanup on project deletion.
- [x] 14.8 Preserve explicit degradation behavior when memory retrieval, extraction, embedding, or indexing is unavailable.
- [x] 14.9 Run and extend memory evaluations for relevance, packing, deduplication, supersession, conflict, prompt injection, deletion, and tenant isolation.

## 15. Build and Verify Legacy Data Migration

- [x] 15.1 Implement a read-only SQLite exporter that records schema version, source high-water mark, row counts, checksums, and raw canonical records.
- [x] 15.2 Implement deterministic transformations for timestamps, booleans, JSON strings, nullability, identifiers, foreign keys, credential hashes, and terminal workflow JSON.
- [x] 15.3 Implement idempotent PostgreSQL import with explicit rejected-record reporting and no silent orphan creation.
- [x] 15.4 Implement workspace and artifact import into durable snapshots and object references with content-hash verification.
- [x] 15.5 Implement automated reconciliation for counts, IDs, ownership, relationships, timestamps, JSON values, credentials, artifacts, execution history, and representative content.
- [x] 15.6 Implement immutable backup, migration report, acceptance evidence, and legacy high-water-mark artifacts required for rollback.
- [x] 15.7 Rehearse migration failure and rerun behavior against corrupted, partial, duplicate, and production-sized synthetic datasets.
- [x] 15.8 Verify users can authenticate with migrated password hashes and access the same authorized resources after migration.

## 16. Security, Reliability, Performance, and Quality Gates

- [x] 16.1 Run authorization matrix tests across every tenant-owned API, repository, WebSocket subscription, job, artifact, snapshot, and memory operation.
- [x] 16.2 Run adversarial path, archive, symlink, object-key, JWT, upload, prompt-injection, secret-echo, and provider-environment tests.
- [x] 16.3 Run restart and fault-injection tests for web, workflow worker, memory worker, PostgreSQL connections, object storage, Agent processes, and network interruptions.
- [x] 16.4 Run concurrency tests for duplicate requests, double cancellation, competing workers, lease expiry, repeated interrupts, parallel joins, and project deletion during active work.
- [ ] 16.5 Establish and verify performance budgets for HTTP latency, WebSocket lag, job queue age, workflow event replay, workspace hydration, artifact upload, database queries, and memory retrieval.
- [x] 16.6 Verify database query plans avoid N+1 behavior and retain bounded memory usage for large conversations, workflows, event histories, uploads, and workspaces.
- [x] 16.7 Run the unchanged Next.js frontend and Electron smoke suites against the Python backend for all critical user journeys.
- [ ] 16.8 Run full unit, contract, integration, migration, end-to-end, CLI smoke, and memory/Agent evaluation suites as a required release gate.

## 17. Deployment, Cutover, and Legacy Retirement

- [x] 17.1 Update Compose, reverse proxy, environment templates, secret handling, health checks, process supervision, persistent volumes, and object-storage configuration for Python roles.
- [x] 17.2 Add operational dashboards and alerts for request errors, queue age, lease recovery, worker heartbeat, event lag, process orphans, storage failures, database saturation, and memory quality.
- [ ] 17.3 Write and rehearse deployment, migration, write-freeze, acceptance, rollback, backup retention, disaster recovery, and incident runbooks.
- [ ] 17.4 Shadow safe legacy reads and run differential comparisons until all compatibility gates remain green for the declared soak period.
- [ ] 17.5 Perform a full cutover rehearsal with writes frozen, final export/import, reconciliation, Python startup, acceptance tests, rollback, and legacy write reopening.
- [ ] 17.6 Execute the production write freeze and take immutable SQLite and workspace backups at the recorded high-water mark.
- [ ] 17.7 Run final migration and reconciliation, start Python roles, and keep normal writes frozen while isolated acceptance tests execute.
- [ ] 17.8 At the manual acceptance gate, either restore legacy routing without data loss or approve Python authority and reopen writes.
- [ ] 17.9 Monitor the accepted Python backend through the stabilization window and resolve every critical compatibility, durability, security, or recovery regression.
- [ ] 17.10 Remove the legacy TypeScript backend, SQLite runtime, disk-only execution persistence, and migration-only comparison infrastructure only after stabilization acceptance.
- [ ] 17.11 Promote the Python implementation to canonical `backend/` paths and update README, architecture, deployment, workflow, workspace, memory, testing, and operations documentation.
- [ ] 17.12 Run final strict OpenSpec validation, full release gates, and archive readiness checks.
