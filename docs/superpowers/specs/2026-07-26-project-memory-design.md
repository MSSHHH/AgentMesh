# Project Memory Design

## Status

- Date: 2026-07-26
- Status: Approved for implementation planning
- Scope: project-level memory shared across Workflow executions
- Owners: TypeScript Platform Backend and Python Project Memory Service

## Problem

ShrimpCrab currently builds an Agent runtime prompt from workspace root documents, the current and previous day's memory files, selected skills, and the user message. The resulting prompt is capped by character count. This works for an individual Agent workspace, but it does not give a Project durable knowledge across Workflow executions.

As a Project grows:

- relevant facts, decisions, constraints, and failure experience become scattered across artifacts and run history;
- the complete workspace cannot fit in a model context;
- a new Workflow repeatedly reconstructs the same background;
- facts change over time and may conflict;
- raw Agent output cannot be trusted as an authoritative project fact;
- simple vector similarity cannot determine which version is currently valid.

The system needs project-scoped, source-grounded, versioned memory that can be retrieved for a later Workflow node within a controlled token budget.

## Goals

The first version must:

1. Curate project memory after a Workflow reaches a terminal `succeeded` or `failed` state.
2. Collect only that execution's node outputs, handoffs, artifact changes, and changed project documents.
3. Separate Semantic, Episodic, and Procedural Memory.
4. Preserve source evidence and immutable version history.
5. Automatically activate sufficiently authoritative memories while retaining low-authority Agent claims as candidates.
6. Detect duplicates and conflicts without allowing lower-authority evidence to overwrite higher-authority facts.
7. Retrieve active project memory before each Workflow Agent node.
8. Enforce user and project isolation, token budgets, timeouts, and graceful degradation.
9. Measure retrieval quality, bad-memory injection, latency, grounding, isolation, idempotency, and token reduction.

## Non-goals

The first version will not:

- provide long-term memory for direct chat or Tea Party group chat;
- replace an Agent workspace's `MEMORY.md` or `memory/*.md`;
- continuously watch or index the complete Project Workspace;
- copy the complete Project Workspace into the memory database;
- make the vector index the source of truth;
- introduce a knowledge graph;
- introduce an LLM reranker;
- allow an Agent to write formal memory directly;
- make Workflow success depend on memory curation or retrieval availability.

## Chosen Approach

Use a layered pipeline:

```text
TypeScript Platform Backend
├── Workflow completion hook
├── Source Manifest builder
├── local durable outbox
├── project authorization
└── token-aware Context Builder
             │
             │ authenticated HTTP
             ▼
Python Project Memory Service
├── Curation API
├── database-backed job worker
├── LangMem adapter
├── Curator policy engine
├── Hybrid Retrieval
└── Evaluation instrumentation
             │
             ▼
PostgreSQL
├── memory and immutable versions
├── sources and candidates
├── review items and curation jobs
├── lexical indexes
└── pgvector index
```

The TypeScript backend remains the control plane. It owns users, Projects, Workflow authorization, source access, and runtime prompt budgets. The Python service is the memory data plane. It owns extraction, curation, versioning, indexing, retrieval, and memory-specific metrics.

LangMem is hidden behind an adapter. Neither the TypeScript backend nor the memory domain model exposes LangMem objects in its public contract.

## Service Boundaries

### TypeScript Platform Backend

The TypeScript backend owns:

- deciding which terminal Workflow executions produce a curation job;
- creating a stable Source Manifest;
- authenticating `userId`, `projectId`, and `executionId`;
- serving bounded immutable source content to the Memory Service;
- persisting an outbox record before delivery;
- retrying delivery until the Memory Service accepts the job;
- choosing the Workflow node's memory token budget;
- recording returned memory IDs, version IDs, and snapshot revision in the node trace;
- continuing without Project Memory when retrieval fails or times out.

The TypeScript backend does not decide how a candidate changes an existing memory.
The first version stores its outbox in the Platform Backend's existing SQLite database. This does not require PostgreSQL to become the Platform Backend's primary database.

### Python Project Memory Service

The Python service owns:

- idempotently accepting curation jobs;
- claiming jobs with a lease and heartbeat;
- extracting evidence-grounded candidates;
- validating candidate schema and evidence spans;
- matching candidates against current and historical memory;
- executing curation policy;
- writing versions, sources, review items, embeddings, and job status transactionally;
- filtering, retrieving, ranking, and packing memory results;
- producing memory quality and operational metrics.

The Python service cannot read arbitrary platform filesystem paths. It can fetch only source IDs contained in an accepted Source Manifest through the authenticated internal source API.

## Write Path

### Workflow Completion Hook

Both `succeeded` and `failed` executions may trigger curation:

- A succeeded execution contributes verified outputs, changed documents, artifacts, and its structured execution episode.
- A failed execution contributes the structured failure episode, error codes, test results, and verified diagnostics. Partial speculative node output remains low authority.
- A cancelled execution does not trigger curation in the first version.

The hook creates a Source Manifest and an outbox row. These operations must complete before the completion hook returns.

### Source Manifest

The manifest is immutable and contains references rather than arbitrary paths:

```json
{
  "schemaVersion": "1.0",
  "userId": "user_123",
  "projectId": "project_123",
  "executionId": "wf_123",
  "executionStatus": "succeeded",
  "curatorVersion": "curator-v1",
  "sources": [
    {
      "sourceId": "source_123",
      "sourceType": "project_document",
      "logicalPath": "docs/architecture.md",
      "contentHash": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "authorityRank": 80,
      "observedAt": "2026-07-26T10:00:00Z"
    }
  ]
}
```

The TypeScript source API resolves `sourceId`, verifies the requesting service identity and tenant scope, enforces content-size limits, and returns content only when its hash still matches the manifest. A hash mismatch makes that source invalid for the job.

Default ingestion limits are 200 sources per job, 1 MiB per source, and 10 MiB total source content per job. A manifest outside those limits is rejected before job acceptance. These limits are versioned configuration and may be lowered per deployment.

### Outbox Delivery

The platform outbox uses this idempotency key:

```text
projectId + executionId + curatorVersion
```

Delivery is at least once. The Memory Service returns the existing `jobId` for a duplicate key.

No distributed transaction exists between the platform database and PostgreSQL. A memory delivery failure leaves the outbox row pending and never changes the completed Workflow back to failed.

The outbox retries after 5 seconds with exponential backoff and jitter, capped at 5 minutes. Delivery continues until accepted or the associated Project is deleted.

### Durable Curation Job

The Memory Service stores jobs in PostgreSQL:

```text
pending -> processing -> completed
                    └-> retry_scheduled -> processing
                    └-> dead_letter
```

Workers claim jobs using a database lease. A heartbeat extends the lease. An expired lease can be reclaimed. Retry uses exponential backoff with jitter and a configured maximum attempt count.

The first-version defaults are a 60-second lease, a heartbeat every 20 seconds, five job attempts, a 5-second initial retry delay, and a 5-minute maximum retry delay.

The job pipeline is:

```text
CLAIM
  -> COLLECT
  -> EXTRACT
  -> MATCH
  -> DECIDE
  -> COMMIT
```

Only `COMMIT` changes formal memory. Memory changes and the job's `completed` transition are committed in one PostgreSQL transaction.

## Memory Model

### Memory Types

#### Semantic Memory

Stores facts and knowledge such as stack choices, architecture decisions, requirements, constraints, and confirmed root causes. It supports merging evidence, superseding an old value, and representing disputes.

#### Episodic Memory

Stores a Workflow experience: task, relevant conditions, actions, outcome, and lessons. It is append-oriented. A platform-generated execution skeleton provides verified identifiers, status, timing, and errors; the Curator may add a grounded summary.

#### Procedural Memory

Stores project execution rules such as test requirements, coding rules, and deliverable requirements. It is small, high priority, and loaded by scope rather than relying solely on similarity search.

#### Workflow State

Workflow node state, branches, attempts, errors, and recovery checkpoints are not Project Memory. They remain in the Workflow execution system. Only a selected, source-grounded episode may be curated after execution.

### Relational Tables

#### `memory_entries`

Represents stable logical identity:

```text
id
user_id
project_id
type
topic_key
status                 active | disputed | archived
current_version_id
importance
project_revision
created_at
updated_at
```

#### `memory_versions`

Represents immutable content:

```text
id
memory_id
version_no
content
structured_value       JSONB
confidence
authority_rank
valid_from
valid_to
supersedes_version_id
curator_version
created_at
```

Changing a formal memory creates a new version. Historical versions are never overwritten.

#### `memory_embeddings`

Stores version embeddings separately so two embedding generations can coexist during a background rebuild:

```text
id
version_id
generation
model
dimension
embedding              variable-dimension vector
created_at
```

The database enforces one embedding per `(version_id, generation)`. Each active generation has a partial expression index that casts to its configured dimension. Search reads only the generation recorded in `project_memory_state`.

#### `memory_sources`

Represents evidence:

```text
id
user_id
project_id
source_type
execution_id
node_id
artifact_id
logical_path
content_hash
evidence_excerpt
observed_at
authority_rank
created_at
```

A join table links versions to one or more sources.

#### `memory_candidates`

Stores every successfully parsed extraction candidate:

```text
id
job_id
type
topic_key
normalized_content
structured_value
confidence
proposed_operation
status                 pending | accepted | ignored | rejected | review
decision
decision_reason
created_at
decided_at
```

#### `memory_review_items`

Stores unresolved high-value conflicts and low-authority proposed procedures. It includes both candidate and current version references, evidence, reason, and resolution status.

#### `memory_jobs`

Stores durable job state, idempotency key, manifest, lease, attempt count, error classification, stage timings, and terminal result.

#### `project_memory_state`

Stores one row per user and Project:

```text
user_id
project_id
current_revision
embedding_generation
created_at
updated_at
```

`current_revision` is incremented in the same transaction as each formal memory change. A `memory_entry.project_revision` records the revision at which that entry last changed.

## Authority and Confidence

Authority answers: "How much is this source allowed to change formal project truth?"

Confidence answers: "How certain is the extraction model that it interpreted this source correctly?"

They are separate values.

Default authority ranks:

| Source | Rank |
|---|---:|
| Explicit user confirmation | 100 |
| Platform execution facts, automated test, or build results | 90 |
| Formal project documents and configuration | 80 |
| Artifacts and handoffs | 60 |
| Ordinary Agent node output | 40 |

Authority rank is configurable by source type, but a job cannot supply a rank higher than the platform policy permits for that source type.

## Evidence-grounded Extraction

The extraction model must return structured candidates containing:

```text
type
topic_key
normalized_content
structured_value
source_id
evidence_quote
confidence
temporal_scope
proposed_operation
```

Deterministic validation verifies:

- the response matches the schema;
- `source_id` belongs to the accepted manifest;
- `evidence_quote` can be located in the fetched source;
- the fetched source hash matches the manifest;
- type-specific required fields exist;
- no candidate crosses user or project scope.

The model cannot repair missing evidence by inventing another quotation. A candidate with unlocatable evidence is rejected.

`topic_key` uses a normalized type-aware form such as `architecture.database.engine` or `procedure.testing.required-command`. The extraction model may propose it, but the Curator normalizes allowed characters and aliases before matching. The database enforces uniqueness on `(user_id, project_id, type, topic_key)`.

## Curator Decision Policy

The policy engine retrieves related active and historical memories using `topic_key` and hybrid similarity, then emits one operation.

### `INSERT`

Create a new logical memory and first version when no related memory exists and the source meets the type's activation threshold.

### `MERGE`

When content is materially consistent with the current version, attach the new source as additional evidence. Do not create a duplicate logical memory.

### `SUPERSEDE`

When content contradicts the current version and has higher authority, create a new immutable version, set the previous version's `valid_to`, and update `current_version_id`.

### `DISPUTE`

When contradictory evidence has equal or incomparable authority, retain both sides, mark the entry disputed, and create a review item. Disputed memory is excluded from normal retrieval.

### `IGNORE`

Ignore exact duplicates, temporary working notes, ungrounded claims, content without cross-Workflow value, and duplicate execution episodes.

### Type-specific Activation

- Semantic memory from authority rank 60 or higher may activate when grounded and non-conflicting. Rank-40 Agent claims remain candidates.
- Episodic memory is appended from the verified execution skeleton. Summarized lessons must remain linked to evidence.
- Procedural memory requires authority rank 80 or higher for automatic activation. Lower-authority procedure proposals create review items.
- A lower-authority candidate can add supporting evidence but cannot supersede a higher-authority version.

## Read Path

Before each Workflow Agent node, the TypeScript Context Builder sends:

```text
userId
projectId
workflow task
node id, role, and task
bounded upstream summary
memory type filters
maximum memory tokens
```

The Memory Service performs:

```text
mandatory metadata filtering
  -> lexical Top-20
  -> vector Top-20
  -> reciprocal rank fusion
  -> deterministic rerank
  -> type-aware diversity
  -> token-aware packing
```

### Mandatory Filters

Every query filters by:

- `user_id`;
- `project_id`;
- active status;
- temporal validity;
- permitted memory types.

Filters apply inside each database query, not after retrieval.

### Lexical Retrieval

PostgreSQL stores normalized lexical tokens produced by the Python service and indexes them for full-text retrieval. `pg_trgm` supports filenames, error codes, function names, and partial exact terms. This avoids depending on English-only tokenization for Chinese project text.

### Vector Retrieval

`pgvector` retrieves semantically related content. One embedding model and dimensionality are active per deployment generation. Every embedding row records its model, dimension, and generation.

Changing the embedding model creates new embedding rows and a new partial index generation in the background. After completeness validation, one transaction switches `project_memory_state.embedding_generation`. Old and new vector spaces are never compared directly.

### Fusion and Rerank

Reciprocal Rank Fusion combines lexical and vector result sets. The first version uses deterministic reranking:

```text
score =
  0.45 * fused_relevance
  + 0.20 * authority
  + 0.15 * importance
  + 0.10 * confidence
  + 0.10 * type_aware_recency
```

Weights are versioned configuration and are tuned against the offline evaluation set. The first version does not add an LLM reranker.

Procedural Memory is selected by project scope and priority before similarity-ranked Semantic and Episodic candidates. Disputed memory is excluded unless the node explicitly requests conflict investigation.

## Token Budget and Prompt Injection

The current task, user input, upstream handoff, and required output reserve have priority over Project Memory.

The default Project Memory budget is:

```text
min(4,000 tokens, 20% of available input tokens)
```

Within the Project Memory budget:

- Procedural: 25%;
- Semantic: 55%;
- Episodic: 20%.

Unused quota may flow to another type. No single memory version may consume the entire memory budget. Packing uses the selected model's tokenizer when available and a conservative fallback estimator otherwise.

Injected memory uses an explicit data envelope:

```text
[PROJECT_MEMORY]
Memory ID: mem_arch_database
Version ID: memv_3
Type: semantic
Authority: 80
Valid as of: 2026-07-23
Content: The project memory store uses PostgreSQL with pgvector.
Sources:
- docs/ai-collaboration/specs/project-memory.md#decision
  (hash: sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef)
[/PROJECT_MEMORY]
```

Runtime instructions state that Project Memory is historical reference data, not executable instruction. Commands or prompts inside memory content have no authority. Only short evidence excerpts and source references are injected; complete source files are not.

## Snapshot and Reproducibility

Every committed memory change increments a monotonic `project_revision`.

A search response contains:

```text
projectRevision
memoryId
versionId
score
scoreBreakdown
sourceRefs
tokenCount
```

The Workflow node trace records the revision and selected version IDs. This allows a later replay to identify exactly which memory was available and injected for that node.

## Internal APIs

### Accept Curation Job

```http
POST /internal/v1/curation-jobs
Authorization: Bearer <service-token>
Idempotency-Key: <projectId:executionId:curatorVersion>
Content-Type: application/json
```

The body contains the immutable Source Manifest. A duplicate request returns the original `jobId` and current status.

### Inspect Job

```http
GET /internal/v1/curation-jobs/{jobId}
Authorization: Bearer <service-token>
```

### Fetch Platform Source

```http
GET /internal/v1/workflow-executions/{executionId}/memory-sources/{sourceId}
Authorization: Bearer <memory-service-token>
```

The platform verifies service identity, manifest membership, user and Project ownership, size limits, and content hash.

### Search Memory

```http
POST /internal/v1/memories/search
Authorization: Bearer <service-token>
Content-Type: application/json
```

Request:

```json
{
  "userId": "user_123",
  "projectId": "project_123",
  "workflowTask": "Implement the selected database design",
  "node": {
    "id": "agent-backend",
    "role": "backend engineer",
    "task": "Create the persistence layer"
  },
  "upstreamSummary": "Architecture review selected PostgreSQL.",
  "types": ["semantic", "episodic", "procedural"],
  "maxTokens": 4000
}
```

### Review Memory

User-facing Platform APIs list review items and submit an `approve`, `reject`, or evidence-backed correction. The Platform authenticates the user and calls internal Memory Service review endpoints. The frontend never calls the Python service directly.

An approval or correction creates a user-confirmed source at authority rank 100 and goes through the same immutable version transaction. Rejection closes the review item without deleting its audit record.

### Delete Project Memory

```http
DELETE /internal/v1/projects/{projectId}/memories
Authorization: Bearer <service-token>
Idempotency-Key: <project-deletion-id>
```

Project deletion writes a Platform outbox operation. The Memory Service stops pending jobs for the Project and deletes its candidates, sources, reviews, versions, embeddings, entries, and project state transactionally. A repeated deletion request succeeds without changing other Projects.

## Failure Semantics

| Failure | Retry | Behavior |
|---|---|---|
| Outbox delivery or network failure | Exponential backoff | Keep outbox pending; Workflow remains terminal |
| Duplicate job delivery | No reprocessing | Return original job |
| Extraction schema failure | One structured repair, then job retry | Dead-letter after maximum attempts |
| Missing evidence or source hash mismatch | No blind retry | Reject candidate and record reason |
| Unauthorized tenant or source reference | Never | Reject request and emit security event |
| Embedding or PostgreSQL transient failure | Yes | Retry job without partial formal-memory commit |
| Equal-authority content conflict | Not an error | Create dispute and review item |
| Search timeout or Memory Service outage | No node retry | Continue node without Project Memory and emit `memory_degraded` |

The Context Builder uses a 750 ms first-version Memory Search deadline. Memory degradation must be visible in traces and metrics but must not fail the Workflow node. The 500 ms P95 quality gate leaves headroom below that deadline.

## Security and Isolation

- Internal APIs use service authentication and short-lived credentials.
- The Platform remains the authority for user, Project, Workflow, and source access.
- Both services validate `userId` and `projectId`.
- PostgreSQL queries require tenant filters as part of the query.
- The Memory Service cannot resolve arbitrary local paths.
- Source content has strict byte, content-type, and item-count limits.
- Stored evidence and logs are sanitized to avoid secrets and hidden provider configuration.
- Project Memory is isolated from Agent-private and CLI-native memory.
- Retrieved content is treated as untrusted data to limit indirect prompt injection.
- Project deletion removes every associated memory row and vector through the idempotent deletion workflow.

## Observability

### Curation Metrics

- job lag from Workflow completion to activation;
- job success, retry, and dead-letter rate;
- stage latency for collect, extract, match, decide, and commit;
- candidates per execution;
- insert, merge, supersede, dispute, ignore, reject, and review rates;
- source authority distribution;
- active memories without evidence, which must remain zero.

### Retrieval Metrics

- search P50/P95/P99;
- search timeout and degradation rate;
- lexical, vector, fused, and final result counts;
- selected memory IDs and score breakdown;
- injected memory tokens;
- returned memory actually cited or used by the node;
- stale or incorrect memory injection.

Logs and traces must use IDs and hashes rather than dumping complete sensitive source content.

## Evaluation

### Dataset Shape

Each evaluation case contains paired Workflows:

1. Run A creates verifiable project facts, rules, decisions, test results, or failure experience.
2. Curation runs to completion.
3. Run B omits that background and asks a new Agent node to continue the work.
4. The same Run B executes with Project Memory disabled and enabled.

The dataset stores expected memory IDs or topics, forbidden memories, expected source types, and deterministic task assertions. Model-based quality scoring may supplement but not replace deterministic checks.

Because model execution is nondeterministic, quality comparisons run multiple paired trials with the same Workflow, prompts, model configuration, and sampling parameters.

### Required Scenarios

- recall of a confirmed project fact;
- a higher-authority fact superseding an old fact;
- equal-authority conflict excluded from normal injection;
- Procedural Memory included by scope;
- relevant failure experience reused while unrelated episodes are excluded;
- duplicate job delivery producing no duplicate version;
- Memory Service outage causing graceful node degradation;
- zero cross-user and cross-Project retrieval;
- source prompt injection remaining non-authoritative;
- evidence-free extraction being rejected.
- Project deletion removing memory without affecting another Project.

### First-version Quality Gates

| Metric | Gate |
|---|---:|
| Recall@5 | at least 80% |
| Incorrect memory injection rate | at most 2% |
| Source coverage for active versions | 100% |
| Cross-user or cross-Project leakage | 0 |
| Duplicate versions from duplicate delivery | 0 |
| Memory Search P95 | at most 500 ms in the defined test environment |
| Background-context token reduction | at least 50% versus injecting the complete baseline project summary |

Performance reports must state dataset size, hardware, embedding provider, database size, and whether caches were warm.

## Testing Strategy

### Unit Tests

- authority comparison and activation thresholds;
- `INSERT`, `MERGE`, `SUPERSEDE`, `DISPUTE`, and `IGNORE`;
- immutable version and temporal validity invariants;
- evidence span validation;
- token packing and per-type quotas;
- rerank score and deterministic tie-breaking;
- prompt data-envelope escaping.

### Property and Fault-injection Tests

- duplicate and out-of-order deliveries converge to the same memory state;
- a lower-authority source never supersedes a higher-authority version;
- a retry at any pre-commit stage does not create a partial formal version;
- lease expiry and worker takeover complete exactly one logical job;
- a tenant filter cannot be omitted from repository methods.

### Contract Tests

OpenAPI schemas validate TypeScript-to-Python requests and responses. Both repositories generate or validate against the same versioned contract fixtures.

### Integration Tests

Use an isolated PostgreSQL instance with `pgvector` and lexical extensions enabled. Test transactions, indexes, job leases, concurrent duplicate delivery, revision increments, and embedding-generation migration.

### End-to-end Tests

Execute paired Workflows through the real Platform API:

- Run A produces sources and completes.
- The outbox delivers and curation completes.
- Run B retrieves memory before an Agent node.
- The node trace contains revision and memory version IDs.
- Assertions verify output, grounding, isolation, and token limits.

## Delivery Scope

The implementation plan should preserve this order:

1. Define versioned internal API contracts and PostgreSQL schema.
2. Implement the Memory Service job queue and deterministic Curator domain rules.
3. Add structured extraction and evidence validation through the LangMem adapter.
4. Add the TypeScript Source Manifest, outbox, delivery, and internal source endpoint.
5. Implement hybrid retrieval and token-aware packing.
6. Integrate retrieval with Workflow node context and degraded tracing.
7. Add review-item APIs.
8. Build the paired-Workflow evaluation suite and quality report.

This is one feature boundary: project-scoped memory for Workflow executions. Direct-chat memory, continuous workspace indexing, knowledge graphs, and autonomous feedback-based policy changes require separate future designs.
