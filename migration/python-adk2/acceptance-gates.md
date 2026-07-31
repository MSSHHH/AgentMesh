# Python ADK 2.0 Migration Acceptance Gates

## Purpose and decision rule

This document defines the objective boundary for making the Python backend authoritative. A gate is satisfied only by reproducible evidence from the release candidate in the target deployment environment. Missing evidence is a failure.

All **cutover-blocking** gates must pass in one rehearsal and again during the write-frozen production cutover. No normal user mutation may reach the Python backend before the manual acceptance decision. Any blocking failure stops the cutover and invokes Gate RB-1.

The evidence bundle is immutable and identified by:

- legacy high-water mark;
- SQLite export and workspace snapshot hashes;
- Python release commit and exact dependency lock hash;
- database migration report;
- contract, integration, performance, recovery, security, and end-to-end reports;
- operator, start time, end time, and environment identifier.

## Baseline facts

| Baseline | Required value |
|---|---:|
| Legacy route declarations | 105 |
| Mounted HTTP endpoints | 110 |
| HTTP route groups | 13 |
| Normalized HTTP scenarios | 26 |
| WebSocket scenarios | 13 |
| Workflow DSL valid fixtures | 6 |
| Workflow DSL invalid fixtures | 8 |
| Current legacy business tables | 19 |
| Representative SQLite rows | 19 |
| Declared SQLite foreign keys | 21 |

The OpenSpec task originally referred to eighteen SQLite tables. The current initializer creates nineteen, including `feishu_integrations`; the migration must use the discovered nineteen-table inventory and must not silently follow the stale count.

## 1. Compatibility gates

### COMP-1 — HTTP contract parity (cutover-blocking)

Evidence:

- `contracts/http-inventory.json`
- `contracts/http-fixtures.json`
- differential test report for all 110 mounted endpoints

Pass criteria:

1. Every inventoried method and path is either exercised or explicitly marked unreachable with a reviewed reason.
2. All 26 normalized scenarios pass.
3. Authentication requirement, status, content type, response shape, error envelope, and observable side effects match the fixture.
4. Dynamic values may differ only through the checked normalization rules.
5. There are zero unexplained diffs and zero missing route groups.

Any intentional behavior change requires an allowlist entry with owner, rationale, replacement expectation, test, and expiry or permanent-decision marker.

### COMP-2 — WebSocket compatibility and process safety (cutover-blocking)

Evidence:

- `contracts/websocket-fixtures.json`
- chat and workflow differential/reconnect report

Pass criteria:

1. All 13 connection, message, ping/pong, error, close, and reconnect fixtures pass.
2. Chat and workflow connections each support connect, ping/pong, close, and reconnect.
3. Event order and public envelope fields match; additional fields are permitted only when old clients ignore them.
4. Reconnect resumes from a persisted cursor without losing acknowledged events or duplicating an event identity.
5. Malformed JWT and malformed frames reject only that connection; the web process remains healthy.

The captured `legacy-ws-malformed-jwt-process-crash` defect is an explicit fix, not behavior to reproduce.

### COMP-3 — Workflow DSL compatibility (cutover-blocking)

Evidence:

- `contracts/workflow-dsl-1.0.schema.json`
- `contracts/workflow-dsl/fixture-expectations.json`
- Python Pydantic and ADK compiler conformance report

Pass criteria:

1. All six valid linear, parallel, conditional, cyclic, handoff, and fallback fixtures validate and compile.
2. All eight invalid fixtures are rejected with the expected stable error code.
3. Generated Python JSON Schema has no narrowing incompatibility against the canonical schema.
4. ADK execution produces the product-defined branch, join, loop-bound, handoff, output-key, and terminal-state semantics.

### COMP-4 — Existing-client end-to-end compatibility (cutover-blocking)

The unchanged current web frontend and Electron shell must pass their critical journeys against the Python release candidate: registration/login, Agent lifecycle, chat, workflow design/execution/cancellation, reconnect, projects, files, downloads, providers, deliverables, social features, and Feishu configuration. Required result: 100% of critical tests and at least 99% of non-critical tests pass, with no unresolved severity-1 or severity-2 defect.

## 2. Migration and reconciliation gates

### MIG-1 — Immutable source snapshot (cutover-blocking)

After the write freeze:

1. Record the legacy SQLite WAL checkpoint and high-water mark.
2. Hash the SQLite database, associated WAL/SHM state after checkpoint, workspace snapshot, and disk-backed execution export.
3. Copy them to immutable or write-protected retention.
4. Recompute every hash from the retained copy.

Pass criteria: all hashes match, export commands exit successfully, and legacy mutation counters do not advance after the high-water mark.

### MIG-2 — Relational reconciliation (cutover-blocking)

Evidence is produced for all nineteen current tables and every destination table.

Pass criteria:

- source and destination row counts match per entity, unless a documented transformation gives an exact deterministic delta;
- primary-key sets match exactly;
- ownership and relationship checks report zero missing parents and zero cross-user ownership violations;
- all 21 declared legacy foreign-key relationships have zero orphans after import;
- all timestamp values preserve the represented instant to within 1 millisecond;
- boolean values preserve truth values;
- every JSON string parses, preserves semantic value after canonicalization, and maps to the declared destination type;
- password hashes remain usable by a fixture login and a sampled user-authentication verification without recording plaintext;
- encrypted credentials remain decryptable only through the destination secret boundary;
- rejected and quarantined rows equal zero unless explicitly approved before cutover.

### MIG-3 — File, object, and execution reconciliation (cutover-blocking)

Pass criteria:

- every accepted workspace file and artifact has a destination object reference;
- file count, logical byte count, and SHA-256 match per object;
- symlink and traversal cases follow `contracts/workspace/workspace-fixture-manifest.json`;
- missing objects, duplicate authoritative references, and objects outside the tenant/project namespace are all zero;
- workflow executions preserve IDs, states, activation history, ordered event sequence, checkpoint/interrupt state, and artifact references;
- incomplete legacy executions are deterministically migrated to a documented resumable or terminal state.

### MIG-4 — Reproducibility and idempotence (cutover-blocking)

Running export/import/reconciliation twice from the same immutable source produces the same canonical destination values and no duplicate records or objects. A failed import can be safely resumed or restarted. Required result: two consecutive clean rehearsal runs with identical reconciliation summaries and zero unexplained differences.

## 3. Performance gates

Performance tests use a production-shaped dataset and fixed workload, concurrency, hardware class, object-store region, model stubs, warm-up period, and sample count. The legacy baseline and Python candidate are measured in the same environment. External model latency is excluded or replaced by the same deterministic stub.

| Metric | Cutover threshold |
|---|---|
| In-process HTTP, p95 | no more than 20% slower than legacy and no more than 250 ms |
| In-process HTTP, p99 | no more than 30% slower than legacy and no more than 500 ms |
| HTTP error rate under rated load | less than 0.5%, excluding injected failures |
| WebSocket committed-event delivery lag, p95 / p99 | at most 200 ms / 1 s |
| Ready job queue age under rated load, p95 / p99 | at most 2 s / 5 s |
| Replay of 10,000 workflow events | at most 2 s and at most 256 MiB process RSS increase |
| Workspace hydration, 100 MiB and 10,000 objects | at most 30 s, with correct hashes |
| 100 MiB artifact upload | within 20% of direct object-store throughput and at most 128 MiB RSS increase |
| Product database query, p95 / p99 | at most 50 ms / 150 ms |
| Memory retrieval excluding embedding API, p95 / p99 | at most 750 ms / 1.5 s |

PERF-1 is cutover-blocking when any critical-path threshold fails in two consecutive runs. A single noisy failure must be rerun once with the same parameters and retained in evidence.

## 4. Recovery and durability gates

### REC-1 — Worker loss and lease recovery (cutover-blocking)

Kill a worker during hydration, Agent invocation, artifact upload, event commit, and completion acknowledgement.

Pass criteria:

- another worker owns the job no later than the configured lease expiry plus two heartbeat intervals, with an absolute ceiling of 60 seconds;
- one active lease exists at a time;
- committed event identities and sequence numbers are not lost;
- repeated activations reuse the stable idempotency identity;
- externally visible side effects are not duplicated, or are reconciled to one accepted result;
- temporary directories and child processes are reclaimed within 60 seconds after recovery completes.

### REC-2 — Web-process and connection recovery (cutover-blocking)

After terminating and restarting every web replica, health returns within 30 seconds. Clients reconnect and reconcile to the durable cursor within 5 seconds after connection establishment. No acknowledged chat/workflow event is lost; duplicate delivery is deduplicable by stable event ID and sequence.

### REC-3 — Dependency outage behavior (cutover-blocking)

Inject PostgreSQL, object-store, and memory/embedding dependency outages separately.

Pass criteria:

- unsafe mutations fail closed rather than reporting false success;
- retryable work retains bounded retry state and non-retryable work terminates with a stable classification;
- recovery after dependency restoration requires no manual row editing;
- PostgreSQL recovery objective is RTO at most 5 minutes and RPO 0 for committed transactions;
- object metadata and object content reconcile with RTO at most 15 minutes and RPO 0 for acknowledged uploads.

### REC-4 — Cancellation, interrupt, and bounded loops (cutover-blocking)

Cancellation prevents new activations, attempts to terminate running subprocesses, and reaches a stable terminal state within 30 seconds after the adapter termination grace period. Interrupt/resume survives process restart. Every cyclic fixture stops at completion or `maxIterations`; unbounded activation is impossible.

## 5. Security and isolation gates

SEC-1 is cutover-blocking:

- cross-user access tests for every resource family return the compatible denial and reveal no resource content;
- object keys, hydrated paths, logs, and event payloads preserve tenant/project/execution boundaries;
- all traversal, absolute-path, UNC-path, archive-entry, and escaping-symlink fixtures are rejected;
- JWT algorithm, expiry, malformed-token, and signature checks pass; malformed input cannot terminate a process;
- plaintext provider keys, Feishu secrets, JWT secrets, passwords, and temporary workspace content do not appear in logs or evidence;
- subprocess environment allowlisting and command/argument boundaries pass the harness security suite;
- dependency and secret scans contain zero unresolved critical or high findings.

## 6. Rollback and acceptance gates

### RB-1 — Pre-acceptance rollback rehearsal (cutover-blocking)

Starting from frozen legacy writes, complete this sequence in at most 15 minutes:

1. stop Python roles and prevent queued Python work from acquiring leases;
2. restore routing to the still-runnable legacy backend;
3. verify the retained SQLite/workspace high-water hashes are unchanged;
4. run legacy health, login, one read-only HTTP fixture per route group, and both WebSocket connection checks;
5. reopen legacy writes only after all checks pass.

Required data loss: zero. Reverse replication from PostgreSQL is forbidden before acceptance because Python normal writes were never opened.

### RB-2 — Manual authority decision (cutover-blocking)

The approver receives a single evidence index showing every blocking gate green. The only valid decisions are:

- **reject**: execute RB-1 while writes remain frozen;
- **accept**: record the decision, make PostgreSQL/object storage authoritative, route all traffic to Python, and then reopen writes.

After acceptance, rollback means deployment of the preceding compatible Python release. SQLite is no longer an authority.

### STAB-1 — Stabilization and legacy removal

Keep the legacy runtime and immutable migration evidence available for at least 72 continuous hours after acceptance. During this window:

- zero severity-1 or severity-2 compatibility, durability, isolation, or recovery incidents may remain unresolved;
- request errors, queue age, lease recovery, worker heartbeat, event lag, subprocess orphans, storage failures, database saturation, and memory-quality alerts remain within their declared SLOs;
- daily reconciliation reports contain zero unexplained differences.

Only after STAB-1 passes may the TypeScript backend, SQLite runtime, disk-only execution persistence, and migration-only comparison tooling be removed.

## Evidence index template

| Gate | Result | Evidence URI/hash | Run ID | Reviewer | Notes/allowlist |
|---|---|---|---|---|---|
| COMP-1 | pending |  |  |  |  |
| COMP-2 | pending |  |  |  |  |
| COMP-3 | pending |  |  |  |  |
| COMP-4 | pending |  |  |  |  |
| MIG-1 | pending |  |  |  |  |
| MIG-2 | pending |  |  |  |  |
| MIG-3 | pending |  |  |  |  |
| MIG-4 | pending |  |  |  |  |
| PERF-1 | pending |  |  |  |  |
| REC-1 | pending |  |  |  |  |
| REC-2 | pending |  |  |  |  |
| REC-3 | pending |  |  |  |  |
| REC-4 | pending |  |  |  |  |
| SEC-1 | pending |  |  |  |  |
| RB-1 | pending |  |  |  |  |
| RB-2 | pending |  |  |  |  |
| STAB-1 | pending |  |  |  |  |
