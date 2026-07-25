# Project Memory Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build source-grounded, versioned Project Memory that is curated after Workflow execution and retrieved within a controlled token budget before later Workflow Agent nodes.

**Architecture:** The existing TypeScript backend remains the control plane and writes curation operations to a SQLite outbox. A new Python FastAPI service accepts jobs idempotently, curates immutable memory versions in PostgreSQL with pgvector, and serves hybrid retrieval. Workflow nodes degrade safely when memory is unavailable.

**Tech Stack:** TypeScript 5.7, Express 4, SQLite/better-sqlite3, Python 3.12, FastAPI 0.140, Pydantic 2, psycopg 3, LangMem 0.0.30, PostgreSQL 16, pgvector extension 0.8.5, pgvector-python 0.5, pytest, Testcontainers, Docker Compose.

## Global Constraints

- Project Memory is scoped to one `userId` and one `projectId`; every query must apply both filters inside SQL.
- Only Workflow executions with terminal status `succeeded` or `failed` trigger curation; `cancelled` does not.
- Direct chat, Tea Party, Agent-private memory, and CLI-native memory remain unchanged.
- Active formal memory always has at least one source with a verifiable content hash and evidence excerpt.
- Authority and extraction confidence are independent values.
- Ordinary Agent node output has authority 40 and cannot automatically activate or supersede formal memory.
- Procedural Memory requires authority 80 or higher for automatic activation.
- Job idempotency key is `projectId + executionId + curatorVersion`.
- Source limits are 200 items per job, 1 MiB per item, and 10 MiB total.
- Curation failure never changes a completed Workflow status.
- Memory Search deadline in the TypeScript backend is 750 ms.
- Default memory budget is `min(4000 tokens, 20% of available input tokens)`.
- Memory budget split is Procedural 25%, Semantic 55%, Episodic 20%; unused quota may flow to another type.
- Retrieval excludes disputed memory unless the request explicitly enables conflict investigation.
- The first release uses deterministic reranking and does not use an LLM reranker or knowledge graph.
- Every task must preserve the user's existing unrelated working-tree changes.

---

## Planned File Structure

### Shared contract

- `contracts/project-memory/v1/openapi.yaml` — authoritative internal HTTP contract.
- `contracts/project-memory/v1/fixtures/*.json` — request and response fixtures consumed by TypeScript and Python contract tests.

### Python service

- `project-memory-service/pyproject.toml` — Python runtime and test dependencies.
- `project-memory-service/Dockerfile` — production image.
- `project-memory-service/src/project_memory/main.py` — FastAPI application and lifespan.
- `project-memory-service/src/project_memory/config.py` — environment configuration.
- `project-memory-service/src/project_memory/api/*.py` — health, jobs, search, review, and deletion routes.
- `project-memory-service/src/project_memory/contracts.py` — Pydantic request and response models matching OpenAPI.
- `project-memory-service/src/project_memory/db.py` — psycopg pool and transaction helpers.
- `project-memory-service/src/project_memory/migrations/*.sql` — ordered PostgreSQL schema migrations.
- `project-memory-service/src/project_memory/repositories/*.py` — SQL-only job, memory, review, and search repositories.
- `project-memory-service/src/project_memory/domain/*.py` — pure authority, decision, version, and packing logic.
- `project-memory-service/src/project_memory/curation/*.py` — source client, LangMem adapter, evidence validation, and pipeline.
- `project-memory-service/src/project_memory/retrieval/*.py` — multilingual lexical normalization, vector recall, fusion, rerank, and response packing.
- `project-memory-service/src/project_memory/worker.py` — lease-based durable job worker.
- `project-memory-service/tests/unit/*.py` — pure domain tests.
- `project-memory-service/tests/integration/*.py` — PostgreSQL, HTTP, and worker tests.

### TypeScript backend

- `backend/src/services/project-memory-contract.ts` — contract types and runtime guards.
- `backend/src/services/project-memory-outbox.service.ts` — SQLite outbox repository and dispatcher.
- `backend/src/services/project-memory-source.service.ts` — immutable Source Manifest creation and source lookup.
- `backend/src/services/project-memory-client.service.ts` — authenticated Memory Service client and 750 ms search timeout.
- `backend/src/services/project-memory-context.service.ts` — query building and prompt data-envelope formatting.
- `backend/src/routes/internal-memory.routes.ts` — service-authenticated source endpoint.
- `backend/src/routes/project-memory.routes.ts` — user-authenticated review and status endpoints.
- `backend/src/scripts/smoke-project-memory-outbox.ts` — TypeScript outbox and source security smoke.
- `backend/src/scripts/smoke-project-memory-workflow.ts` — cross-Workflow retrieval smoke.

### Evaluation and deployment

- `project-memory-service/evaluation/cases/*.json` — paired Workflow evaluation cases.
- `project-memory-service/evaluation/run.py` — Memory OFF/ON runner and metric report.
- `project-memory-service/evaluation/assertions.py` — deterministic recall, grounding, isolation, and token assertions.
- `docker-compose.yml` — PostgreSQL and Memory Service.
- `.env.example` and `backend/.env.example` — service URLs, tokens, model and embedding configuration.

---

### Task 1: Versioned HTTP Contract and FastAPI Skeleton

**Files:**
- Create: `contracts/project-memory/v1/openapi.yaml`
- Create: `contracts/project-memory/v1/fixtures/curation-job-request.json`
- Create: `contracts/project-memory/v1/fixtures/search-request.json`
- Create: `contracts/project-memory/v1/fixtures/search-response.json`
- Create: `project-memory-service/pyproject.toml`
- Create: `project-memory-service/src/project_memory/__init__.py`
- Create: `project-memory-service/src/project_memory/config.py`
- Create: `project-memory-service/src/project_memory/contracts.py`
- Create: `project-memory-service/src/project_memory/main.py`
- Create: `project-memory-service/src/project_memory/api/__init__.py`
- Create: `project-memory-service/src/project_memory/api/health.py`
- Create: `project-memory-service/tests/unit/test_contract_fixtures.py`

**Interfaces:**
- Consumes: no feature code.
- Produces: `CurationJobRequest`, `CurationJobResponse`, `MemorySearchRequest`, `MemorySearchResponse`, `ReviewResolutionRequest`, and `create_app()`.

- [ ] **Step 1: Write the OpenAPI contract**

Define these operations and schemas in `openapi.yaml`:

```yaml
openapi: 3.1.0
info:
  title: ShrimpCrab Project Memory Internal API
  version: 1.0.0
paths:
  /health:
    get:
      operationId: health
      responses:
        "200":
          description: healthy
  /internal/v1/curation-jobs:
    post:
      operationId: acceptCurationJob
      parameters:
        - in: header
          name: Idempotency-Key
          required: true
          schema: { type: string, minLength: 1 }
      requestBody:
        required: true
        content:
          application/json:
            schema: { $ref: "#/components/schemas/CurationJobRequest" }
      responses:
        "202":
          description: accepted
          content:
            application/json:
              schema: { $ref: "#/components/schemas/CurationJobResponse" }
  /internal/v1/memories/search:
    post:
      operationId: searchMemories
      requestBody:
        required: true
        content:
          application/json:
            schema: { $ref: "#/components/schemas/MemorySearchRequest" }
      responses:
        "200":
          description: ranked memory
          content:
            application/json:
              schema: { $ref: "#/components/schemas/MemorySearchResponse" }
```

Include job inspection, review resolution, and idempotent Project deletion operations from the approved design. Require `userId`, `projectId`, and constrained enums for memory type, execution status, source type, and job status.

- [ ] **Step 2: Add concrete contract fixtures**

Use this shape for `curation-job-request.json`:

```json
{
  "schemaVersion": "1.0",
  "userId": "user_contract",
  "projectId": "project_contract",
  "executionId": "wf_contract",
  "executionStatus": "succeeded",
  "curatorVersion": "curator-v1",
  "sources": [
    {
      "sourceId": "source_doc_1",
      "sourceType": "project_document",
      "logicalPath": "docs/architecture.md",
      "contentHash": "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
      "authorityRank": 80,
      "observedAt": "2026-07-26T10:00:00Z"
    }
  ]
}
```

Create search fixtures with one Semantic result, one source reference, `projectRevision: 3`, a score breakdown, and an exact token count.

- [ ] **Step 3: Write failing fixture-validation tests**

```python
def test_curation_fixture_matches_pydantic_contract() -> None:
    payload = json.loads(FIXTURE_PATH.read_text())
    request = CurationJobRequest.model_validate(payload)
    assert request.execution_status == "succeeded"
    assert request.sources[0].authority_rank == 80


def test_search_response_requires_version_and_source() -> None:
    payload = json.loads(SEARCH_RESPONSE_PATH.read_text())
    response = MemorySearchResponse.model_validate(payload)
    assert response.results[0].version_id == "memv_contract_1"
    assert response.results[0].sources[0].content_hash.startswith("sha256:")
```

- [ ] **Step 4: Run tests and verify the missing-module failure**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_contract_fixtures.py -q
```

Expected: collection fails because `project_memory.contracts` is not implemented.

- [ ] **Step 5: Add the minimal FastAPI application and Pydantic contracts**

Implement snake-case Python fields with camel-case aliases:

```python
class ContractModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class CurationJobRequest(ContractModel):
    schema_version: Literal["1.0"]
    user_id: str
    project_id: str
    execution_id: str
    execution_status: Literal["succeeded", "failed"]
    curator_version: str
    sources: list[SourceManifestItem]


def create_app() -> FastAPI:
    app = FastAPI(title="ShrimpCrab Project Memory", version="1.0.0")
    app.include_router(health_router)
    return app
```

Pin Python 3.12 and the approved dependency generations in `pyproject.toml`, then run `uv lock`.

- [ ] **Step 6: Run unit tests and health smoke**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_contract_fixtures.py -q
uv run uvicorn project_memory.main:create_app --factory --host 127.0.0.1 --port 8010
curl -fsS http://127.0.0.1:8010/health
```

Expected: tests pass and health returns `{"status":"ok","service":"project-memory"}`.

- [ ] **Step 7: Commit**

```bash
git add contracts/project-memory/v1 project-memory-service
git commit -m "feat(memory): define service contract"
```

---

### Task 2: PostgreSQL Schema, Migration Runner, and Job Leasing

**Files:**
- Create: `project-memory-service/src/project_memory/db.py`
- Create: `project-memory-service/src/project_memory/migrations/0001_initial.sql`
- Create: `project-memory-service/src/project_memory/migrate.py`
- Create: `project-memory-service/src/project_memory/repositories/__init__.py`
- Create: `project-memory-service/src/project_memory/repositories/jobs.py`
- Create: `project-memory-service/tests/integration/conftest.py`
- Create: `project-memory-service/tests/integration/test_migrations.py`
- Create: `project-memory-service/tests/integration/test_job_leases.py`

**Interfaces:**
- Consumes: `CurationJobRequest` from Task 1.
- Produces: `Database`, `JobRepository.accept()`, `JobRepository.claim()`, `JobRepository.heartbeat()`, `JobRepository.complete()`, and `JobRepository.fail()`.

- [ ] **Step 1: Write failing migration and lease tests**

```python
def test_initial_migration_enables_required_extensions(db_connection) -> None:
    rows = db_connection.execute(
        "select extname from pg_extension where extname in ('vector', 'pg_trgm')"
    ).fetchall()
    assert {row[0] for row in rows} == {"vector", "pg_trgm"}


def test_duplicate_idempotency_key_returns_same_job(job_repo, curation_request) -> None:
    first = job_repo.accept("project_contract:wf_contract:curator-v1", curation_request)
    second = job_repo.accept("project_contract:wf_contract:curator-v1", curation_request)
    assert first.id == second.id


def test_expired_lease_can_be_reclaimed(job_repo, frozen_clock) -> None:
    accepted = job_repo.accept("project_contract:wf_contract:curator-v1", curation_request)
    first = job_repo.claim("worker-a", lease_seconds=60)
    frozen_clock.advance(seconds=61)
    second = job_repo.claim("worker-b", lease_seconds=60)
    assert first.id == accepted.id
    assert second.id == accepted.id
    assert second.lease_owner == "worker-b"
```

- [ ] **Step 2: Run the integration tests and verify failure**

Run:

```bash
cd project-memory-service
uv run pytest tests/integration/test_migrations.py tests/integration/test_job_leases.py -q
```

Expected: failure because migration and repositories do not exist.

- [ ] **Step 3: Create the initial schema**

The migration must create:

```sql
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE memory_jobs (
  id uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE,
  user_id text NOT NULL,
  project_id text NOT NULL,
  execution_id text NOT NULL,
  curator_version text NOT NULL,
  manifest jsonb NOT NULL,
  status text NOT NULL CHECK (status IN ('pending','processing','retry_scheduled','completed','dead_letter','cancelled')),
  stage text NOT NULL,
  attempt_count integer NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now(),
  lease_owner text,
  lease_expires_at timestamptz,
  last_error_code text,
  last_error_message text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz
);
```

Also create all approved memory, version, embedding, source, candidate, review, join, and `project_memory_state` tables. Add:

```sql
UNIQUE (user_id, project_id, type, topic_key)
```

to `memory_entries`, and indexes beginning with `user_id, project_id` for tenant-scoped access. `memory_versions` must include `search_text text` and `lexical_document tsvector`.

Create generation-aware embeddings:

```sql
CREATE TABLE memory_embeddings (
  id uuid PRIMARY KEY,
  version_id uuid NOT NULL REFERENCES memory_versions(id) ON DELETE CASCADE,
  generation integer NOT NULL,
  model text NOT NULL,
  dimension integer NOT NULL,
  embedding vector NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (version_id, generation)
);
```

The migration creates the generation-1 partial expression index using the configured first-version dimension. A later generation creates its own partial index before activation.

- [ ] **Step 4: Implement transaction and pool helpers**

```python
class Database:
    def __init__(self, dsn: str) -> None:
        self.pool = ConnectionPool(conninfo=dsn, min_size=1, max_size=10)

    @contextmanager
    def transaction(self) -> Iterator[Connection]:
        with self.pool.connection() as connection:
            with connection.transaction():
                yield connection
```

Register pgvector types on each pooled connection.

- [ ] **Step 5: Implement atomic accept and lease claim**

Use this statement for acceptance:

```sql
INSERT INTO memory_jobs (
  id, idempotency_key, user_id, project_id, execution_id,
  curator_version, manifest, status, stage
) VALUES (
  %(id)s, %(idempotency_key)s, %(user_id)s, %(project_id)s, %(execution_id)s,
  %(curator_version)s, %(manifest)s, 'pending', 'accepted'
)
ON CONFLICT (idempotency_key)
DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
RETURNING *;
```

Use one transaction for claim:

```sql
WITH next_job AS (
  SELECT id
  FROM memory_jobs
  WHERE status IN ('pending', 'retry_scheduled', 'processing')
    AND available_at <= now()
    AND (lease_expires_at IS NULL OR lease_expires_at < now())
  ORDER BY created_at
  FOR UPDATE SKIP LOCKED
  LIMIT 1
)
UPDATE memory_jobs
SET status = 'processing',
    lease_owner = %(worker_id)s,
    lease_expires_at = now() + make_interval(secs => %(lease_seconds)s),
    attempt_count = attempt_count + 1,
    updated_at = now()
WHERE id = (SELECT id FROM next_job)
RETURNING *;
```

- [ ] **Step 6: Run integration tests**

Run:

```bash
cd project-memory-service
uv run pytest tests/integration/test_migrations.py tests/integration/test_job_leases.py -q
```

Expected: all tests pass against `pgvector/pgvector:0.8.5-pg16`.

- [ ] **Step 7: Commit**

```bash
git add project-memory-service/src/project_memory/db.py project-memory-service/src/project_memory/migrations project-memory-service/src/project_memory/migrate.py project-memory-service/src/project_memory/repositories project-memory-service/tests/integration
git commit -m "feat(memory): add durable memory schema"
```

---

### Task 3: Pure Curator Policy and Immutable Version Transactions

**Files:**
- Create: `project-memory-service/src/project_memory/domain/__init__.py`
- Create: `project-memory-service/src/project_memory/domain/models.py`
- Create: `project-memory-service/src/project_memory/domain/authority.py`
- Create: `project-memory-service/src/project_memory/domain/decisions.py`
- Create: `project-memory-service/src/project_memory/repositories/memories.py`
- Create: `project-memory-service/tests/unit/test_authority.py`
- Create: `project-memory-service/tests/unit/test_decisions.py`
- Create: `project-memory-service/tests/integration/test_memory_versions.py`

**Interfaces:**
- Consumes: PostgreSQL memory tables from Task 2.
- Produces: `decide_candidate(candidate, current) -> CuratorDecision` and `MemoryRepository.commit_decision() -> CommitResult`.

- [ ] **Step 1: Write authority and decision tests**

```python
def test_agent_claim_cannot_activate_semantic_memory() -> None:
    candidate = candidate_of(type="semantic", authority_rank=40, confidence=0.99)
    decision = decide_candidate(candidate, current=None)
    assert decision.operation == "REVIEW"
    assert decision.reason == "source_authority_below_activation_threshold"


def test_higher_authority_conflict_supersedes() -> None:
    current = version_of(content="Database is SQLite", authority_rank=60)
    candidate = candidate_of(content="Database is PostgreSQL", authority_rank=80)
    decision = decide_candidate(candidate, current=current, relation="contradicts")
    assert decision.operation == "SUPERSEDE"


def test_equal_authority_conflict_is_disputed() -> None:
    current = version_of(authority_rank=80)
    candidate = candidate_of(authority_rank=80)
    assert decide_candidate(candidate, current, relation="contradicts").operation == "DISPUTE"
```

- [ ] **Step 2: Run tests and verify failure**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_authority.py tests/unit/test_decisions.py -q
```

Expected: failure because domain types and decision functions are absent.

- [ ] **Step 3: Implement explicit policy tables**

```python
ACTIVATION_THRESHOLD = {
    "semantic": 60,
    "episodic": 90,
    "procedural": 80,
}


def decide_candidate(
    candidate: MemoryCandidate,
    current: MemoryVersion | None,
    relation: Literal["none", "equivalent", "supports", "contradicts"],
) -> CuratorDecision:
    if candidate.authority_rank < ACTIVATION_THRESHOLD[candidate.type]:
        return CuratorDecision("REVIEW", "source_authority_below_activation_threshold")
    if current is None:
        return CuratorDecision("INSERT", "new_grounded_topic")
    if relation in {"equivalent", "supports"}:
        return CuratorDecision("MERGE", "consistent_additional_evidence")
    if candidate.authority_rank > current.authority_rank:
        return CuratorDecision("SUPERSEDE", "higher_authority_contradiction")
    if candidate.authority_rank == current.authority_rank:
        return CuratorDecision("DISPUTE", "equal_authority_contradiction")
    return CuratorDecision("REVIEW", "lower_authority_contradiction")
```

Implement Episodic duplicate detection by `execution_id`, and require authority 80 for Procedural activation.

- [ ] **Step 4: Write the failing transaction invariants**

```python
def test_supersede_preserves_old_version_and_increments_revision(memory_repo) -> None:
    first = memory_repo.insert(active_semantic("SQLite", authority=60))
    second = memory_repo.commit_decision(
        supersede(first.version_id, "PostgreSQL", authority=80)
    )
    assert second.project_revision == first.project_revision + 1
    assert memory_repo.get_version(first.version_id).valid_to is not None
    assert memory_repo.get_entry(first.memory_id).current_version_id == second.version_id
```

- [ ] **Step 5: Implement transactional version commits**

`commit_decision()` must lock `project_memory_state` and the matching entry, create immutable version rows, link sources, update entry state, increment revision, and update candidate/job status in one transaction.

- [ ] **Step 6: Run domain and integration tests**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_authority.py tests/unit/test_decisions.py tests/integration/test_memory_versions.py -q
```

Expected: all tests pass.

- [ ] **Step 7: Commit**

```bash
git add project-memory-service/src/project_memory/domain project-memory-service/src/project_memory/repositories/memories.py project-memory-service/tests/unit/test_authority.py project-memory-service/tests/unit/test_decisions.py project-memory-service/tests/integration/test_memory_versions.py
git commit -m "feat(memory): enforce curator policy"
```

---

### Task 4: Evidence-grounded LangMem Extraction Adapter

**Files:**
- Create: `project-memory-service/src/project_memory/curation/__init__.py`
- Create: `project-memory-service/src/project_memory/curation/source_client.py`
- Create: `project-memory-service/src/project_memory/curation/evidence.py`
- Create: `project-memory-service/src/project_memory/curation/embedding.py`
- Create: `project-memory-service/src/project_memory/curation/extractor.py`
- Create: `project-memory-service/src/project_memory/curation/langmem_adapter.py`
- Create: `project-memory-service/tests/unit/test_evidence.py`
- Create: `project-memory-service/tests/unit/test_extractor.py`
- Create: `project-memory-service/tests/integration/test_source_client.py`

**Interfaces:**
- Consumes: Source Manifest and `MemoryCandidate` domain model.
- Produces: `SourceClient.fetch()`, `validate_evidence()`, `EmbeddingProvider`, `OpenAICompatibleEmbeddingProvider.embed_texts()`, `CandidateExtractor`, and `LangMemCandidateExtractor.extract()`.

- [ ] **Step 1: Write evidence and source-boundary tests**

```python
def test_evidence_must_be_exact_source_span() -> None:
    source = SourceContent(
        source_id="source_doc_1",
        content="The selected database is PostgreSQL with pgvector.",
        content_hash=sha256_text("The selected database is PostgreSQL with pgvector."),
    )
    assert validate_evidence(source, "database is PostgreSQL").valid is True
    assert validate_evidence(source, "database is MySQL").valid is False


def test_source_client_rejects_hash_mismatch(fake_platform) -> None:
    fake_platform.respond(content="changed", content_hash="sha256:different")
    with pytest.raises(SourceHashMismatch):
        SourceClient(fake_platform.url, "test-service-token").fetch(manifest_item())


@pytest.mark.anyio
async def test_embedding_dimension_is_enforced(fake_embedding_http) -> None:
    fake_embedding_http.respond(vectors=[[0.1, 0.2]])
    provider = OpenAICompatibleEmbeddingProvider(
        base_url=fake_embedding_http.url,
        api_key="test-embedding-token",
        model="test-embedding",
        dimension=3,
    )
    with pytest.raises(EmbeddingDimensionMismatch):
        await provider.embed_texts(["database decision"])
```

- [ ] **Step 2: Run tests and verify failure**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_evidence.py tests/integration/test_source_client.py -q
```

Expected: failure because evidence and source clients do not exist.

- [ ] **Step 3: Implement bounded authenticated source fetching**

```python
class SourceClient:
    def fetch(self, execution_id: str, item: SourceManifestItem) -> SourceContent:
        response = self._client.get(
            f"/internal/v1/workflow-executions/{execution_id}/memory-sources/{item.source_id}",
            headers={"Authorization": f"Bearer {self._token}"},
        )
        response.raise_for_status()
        source = SourceContent.model_validate(response.json())
        if source.content_hash != item.content_hash:
            raise SourceHashMismatch(item.source_id)
        if len(source.content.encode("utf-8")) > 1024 * 1024:
            raise SourceTooLarge(item.source_id)
        return source
```

Normalize Unicode and whitespace for evidence matching while retaining source offsets.

Implement `EmbeddingProvider` as a protocol. The production adapter calls the configured OpenAI-compatible `/embeddings` endpoint, verifies one vector per input and exact configured dimensionality, and never logs API keys or source text. Tests use a deterministic fake provider.

- [ ] **Step 4: Write the failing extractor contract test**

```python
@pytest.mark.anyio
async def test_extractor_returns_candidates_with_source_evidence(fake_memory_manager) -> None:
    fake_memory_manager.return_value = [
        {
            "type": "semantic",
            "topic_key": "architecture.database.engine",
            "normalized_content": "The database is PostgreSQL.",
            "source_id": "source_doc_1",
            "evidence_quote": "selected database is PostgreSQL",
            "confidence": 0.94,
            "temporal_scope": "current",
            "proposed_operation": "INSERT"
        }
    ]
    result = await LangMemCandidateExtractor(fake_memory_manager).extract([source_content()])
    assert result[0].topic_key == "architecture.database.engine"
```

- [ ] **Step 5: Implement the LangMem adapter behind a protocol**

```python
class CandidateExtractor(Protocol):
    async def extract(self, sources: Sequence[SourceContent]) -> list[MemoryCandidate]:
        raise NotImplementedError


class LangMemCandidateExtractor:
    def __init__(self, model: str) -> None:
        self._manager = create_memory_manager(
            model,
            schemas=[ExtractedMemoryCandidate],
            instructions=CURATOR_EXTRACTION_INSTRUCTIONS,
            enable_inserts=True,
            enable_deletes=False,
        )
```

Convert LangMem results into domain candidates, then run deterministic schema, source membership, hash, topic-key, and evidence validation. One structured repair is allowed for invalid model output; missing evidence is rejected without repair.

- [ ] **Step 6: Run all extraction tests**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_evidence.py tests/unit/test_extractor.py tests/integration/test_source_client.py -q
```

Expected: all tests pass without requiring a live model provider.

- [ ] **Step 7: Commit**

```bash
git add project-memory-service/src/project_memory/curation project-memory-service/tests/unit/test_evidence.py project-memory-service/tests/unit/test_extractor.py project-memory-service/tests/integration/test_source_client.py
git commit -m "feat(memory): extract grounded candidates"
```

---

### Task 5: End-to-end Curation Worker and Job API

**Files:**
- Create: `project-memory-service/src/project_memory/curation/pipeline.py`
- Create: `project-memory-service/src/project_memory/worker.py`
- Create: `project-memory-service/src/project_memory/api/jobs.py`
- Modify: `project-memory-service/src/project_memory/main.py`
- Create: `project-memory-service/tests/integration/test_jobs_api.py`
- Create: `project-memory-service/tests/integration/test_curation_pipeline.py`
- Create: `project-memory-service/tests/integration/test_worker_recovery.py`

**Interfaces:**
- Consumes: job repository, source client, extractor, decision policy, and memory repository.
- Produces: `CurationPipeline.run(job_id)`, `JobWorker.run_once()`, `POST /internal/v1/curation-jobs`, and `GET /internal/v1/curation-jobs/{jobId}`.

- [ ] **Step 1: Write failing API idempotency test**

```python
def test_duplicate_job_request_returns_original_job(client, curation_fixture) -> None:
    headers = {
        "Authorization": "Bearer test-service-token",
        "Idempotency-Key": "project_contract:wf_contract:curator-v1",
    }
    first = client.post("/internal/v1/curation-jobs", json=curation_fixture, headers=headers)
    second = client.post("/internal/v1/curation-jobs", json=curation_fixture, headers=headers)
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["jobId"] == second.json()["jobId"]
```

- [ ] **Step 2: Write failing pipeline recovery test**

Inject failure after candidate extraction, expire the lease, run a second worker, and assert exactly one active memory version and one completed logical job.

- [ ] **Step 3: Run tests and verify failure**

Run:

```bash
cd project-memory-service
uv run pytest tests/integration/test_jobs_api.py tests/integration/test_curation_pipeline.py tests/integration/test_worker_recovery.py -q
```

Expected: missing API and pipeline failures.

- [ ] **Step 4: Implement the pipeline stages**

```python
class CurationPipeline:
    async def run(self, job: MemoryJob) -> None:
        sources = await self._collect(job)
        candidates = await self._extract(job, sources)
        for candidate in candidates:
            current, relation = self._match(candidate)
            decision = decide_candidate(candidate, current, relation)
            embedding = await self._embeddings.embed_texts([candidate.normalized_content])
            self._memories.commit_decision(job, candidate, decision, embedding[0])
```

Persist stage transitions and timings. Do not commit formal memory before the decision transaction.

- [ ] **Step 5: Implement worker retry classification**

Retry network, model-provider, embedding, and PostgreSQL transient errors. Reject source authorization/hash errors. Schedule retry with the approved five-attempt backoff. Move exhausted jobs to `dead_letter`.

- [ ] **Step 6: Register API routes and service authentication**

Use constant-time token comparison. Reject missing or incorrect bearer tokens with HTTP 401. Reject mismatched idempotency key/body fields with HTTP 409.

- [ ] **Step 7: Run tests**

Run:

```bash
cd project-memory-service
uv run pytest tests/integration/test_jobs_api.py tests/integration/test_curation_pipeline.py tests/integration/test_worker_recovery.py -q
```

Expected: all tests pass.

- [ ] **Step 8: Commit**

```bash
git add project-memory-service/src/project_memory/curation/pipeline.py project-memory-service/src/project_memory/worker.py project-memory-service/src/project_memory/api/jobs.py project-memory-service/src/project_memory/main.py project-memory-service/tests/integration
git commit -m "feat(memory): run durable curation jobs"
```

---

### Task 6: TypeScript Outbox, Source Manifest, and Secure Source API

**Files:**
- Modify: `backend/src/db/schema.ts`
- Modify: `backend/src/db/index.ts`
- Create: `backend/src/services/project-memory-contract.ts`
- Create: `backend/src/services/project-memory-source.service.ts`
- Create: `backend/src/services/project-memory-outbox.service.ts`
- Create: `backend/src/routes/internal-memory.routes.ts`
- Modify: `backend/src/services/workflow-executor.service.ts`
- Modify: `backend/src/index.ts`
- Modify: `backend/package.json`
- Create: `backend/src/scripts/smoke-project-memory-outbox.ts`

**Interfaces:**
- Consumes: curation job contract and terminal `WorkflowExecution`.
- Produces: `buildMemorySourceManifest(execution)`, `enqueueMemoryCuration(manifest)`, `dispatchPendingMemoryOutbox()`, and internal source endpoint.

- [ ] **Step 1: Write a failing smoke for terminal Workflow outbox creation**

The smoke must create a Project execution fixture and assert:

```ts
const row = rawDb.prepare(
  'SELECT * FROM project_memory_outbox WHERE execution_id = ?'
).get(execution.id) as { status: string; idempotency_key: string };

assert.equal(row.status, 'pending');
assert.equal(
  row.idempotency_key,
  `${project.id}:${execution.id}:curator-v1`
);
```

Also assert cancelled or non-Project executions create no row.

- [ ] **Step 2: Run the smoke and verify failure**

Run:

```bash
cd backend
npm run smoke:memory:outbox
```

Expected: script or `project_memory_outbox` table is missing.

- [ ] **Step 3: Add the SQLite outbox table**

Add Drizzle and bootstrap SQL definitions:

```sql
CREATE TABLE IF NOT EXISTS project_memory_outbox (
  id TEXT PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE,
  user_id TEXT NOT NULL,
  project_id TEXT NOT NULL,
  execution_id TEXT NOT NULL,
  operation TEXT NOT NULL,
  payload TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  attempt_count INTEGER NOT NULL DEFAULT 0,
  available_at INTEGER NOT NULL,
  last_error TEXT,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_memory_outbox_dispatch
ON project_memory_outbox(status, available_at);
```

- [ ] **Step 4: Implement deterministic Source Manifest generation**

```ts
export function buildMemorySourceManifest(
  execution: WorkflowExecution
): CurationJobRequest {
  return {
    schemaVersion: '1.0',
    userId: execution.userId,
    projectId: requireProjectId(execution),
    executionId: execution.id,
    executionStatus: requireTerminalStatus(execution.status),
    curatorVersion: 'curator-v1',
    sources: collectBoundedExecutionSources(execution),
  };
}
```

Use artifact IDs and generated source IDs; store `logicalPath`, size, hash, authority, execution and node ownership. Include one platform-generated execution episode source with status, timestamps, verified errors, and node outcomes. Reject path traversal and apply the 200/1 MiB/10 MiB limits before enqueue.

- [ ] **Step 5: Enqueue only after execution persistence**

Extract one terminal hook used by both successful and failed paths:

```ts
private finalizeExecution(execution: WorkflowExecution): void {
  this.persistExecutionToDisk(execution);
  if (execution.projectId && ['succeeded', 'failed'].includes(execution.status)) {
    try {
      enqueueMemoryCuration(buildMemorySourceManifest(execution));
    } catch (error) {
      this.addEvent(execution, {
        type: 'memory_curation_enqueue_failed',
        message: error instanceof Error ? error.message : String(error),
      });
    }
  }
}
```

Replace terminal calls to `persistExecutionToDisk()` with `finalizeExecution()` without changing cancelled behavior.

Add `reconcileMissingMemoryOutbox()` to scan persisted terminal Project execution logs and enqueue any `(projectId, executionId, curatorVersion)` key not already present. Run reconciliation on startup and before each dispatcher batch. This closes the crash window between execution-log persistence and SQLite outbox insertion without changing Workflow status.

- [ ] **Step 6: Implement dispatcher and authenticated source endpoint**

The dispatcher claims one SQLite row transactionally, POSTs to the Memory Service, marks accepted rows delivered, and schedules exponential retry on network/5xx responses. Export `startProjectMemoryOutboxDispatcher()` and call it from `backend/src/index.ts`; the timer must be stopped during process shutdown and must not keep smoke scripts alive.

The source endpoint:

```text
GET /internal/v1/workflow-executions/:executionId/memory-sources/:sourceId
```

must validate service token, outbox manifest membership, content hash, and byte limit before returning content. It never accepts a path from the caller.

- [ ] **Step 7: Run build and smoke**

Run:

```bash
cd backend
npm run build
npm run smoke:memory:outbox
```

Expected: TypeScript build and smoke pass.

- [ ] **Step 8: Commit**

```bash
git add backend/src/db backend/src/services/project-memory-contract.ts backend/src/services/project-memory-source.service.ts backend/src/services/project-memory-outbox.service.ts backend/src/routes/internal-memory.routes.ts backend/src/services/workflow-executor.service.ts backend/src/index.ts backend/src/scripts/smoke-project-memory-outbox.ts backend/package.json backend/package-lock.json
git commit -m "feat(memory): enqueue workflow curation"
```

---

### Task 7: Hybrid Retrieval and Token-aware Packing

**Files:**
- Create: `project-memory-service/src/project_memory/repositories/search.py`
- Create: `project-memory-service/src/project_memory/retrieval/__init__.py`
- Create: `project-memory-service/src/project_memory/retrieval/lexical.py`
- Create: `project-memory-service/src/project_memory/retrieval/fusion.py`
- Create: `project-memory-service/src/project_memory/retrieval/rerank.py`
- Create: `project-memory-service/src/project_memory/retrieval/packing.py`
- Create: `project-memory-service/src/project_memory/retrieval/service.py`
- Create: `project-memory-service/src/project_memory/api/search.py`
- Modify: `project-memory-service/src/project_memory/main.py`
- Create: `project-memory-service/tests/unit/test_fusion.py`
- Create: `project-memory-service/tests/unit/test_lexical.py`
- Create: `project-memory-service/tests/unit/test_packing.py`
- Create: `project-memory-service/tests/integration/test_search_isolation.py`
- Create: `project-memory-service/tests/integration/test_search_api.py`

**Interfaces:**
- Consumes: active memory versions and `MemorySearchRequest`.
- Produces: `normalize_lexical_tokens()`, `reciprocal_rank_fusion()`, `rerank()`, `pack_results()`, `MemoryRetrievalService.search()`, and search API.

- [ ] **Step 1: Write failing RRF and rerank tests**

```python
def test_rrf_merges_and_deduplicates_by_version() -> None:
    lexical = [hit("memv_a", 1), hit("memv_b", 2)]
    vector = [hit("memv_b", 1), hit("memv_c", 2)]
    fused = reciprocal_rank_fusion(lexical, vector, k=60)
    assert [hit.version_id for hit in fused] == ["memv_b", "memv_a", "memv_c"]


def test_deterministic_score_breakdown() -> None:
    result = rerank(candidate(relevance=0.8, authority=0.8, importance=0.6, confidence=0.9, recency=1.0))
    assert result.score == pytest.approx(0.80)
```

- [ ] **Step 2: Write failing token packing tests**

```python
def test_current_task_budget_is_not_consumed_by_memory() -> None:
    packed = pack_results(
        procedural=[memory("p", tokens=300)],
        semantic=[memory("s", tokens=700)],
        episodic=[memory("e", tokens=400)],
        max_tokens=1000,
    )
    assert packed.total_tokens <= 1000
    assert packed.by_type["procedural"] <= 250
    assert all(item.token_count < 1000 for item in packed.items)
```

- [ ] **Step 3: Write failing multilingual lexical test**

```python
def test_lexical_tokens_preserve_exact_terms_and_chinese_bigrams() -> None:
    tokens = normalize_lexical_tokens("PostgreSQL 报错 E_CONN_RESET")
    assert "postgresql" in tokens
    assert "e_conn_reset" in tokens
    assert "报错" in tokens
```

- [ ] **Step 4: Run unit tests and verify failure**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_fusion.py tests/unit/test_packing.py tests/unit/test_lexical.py -q
```

Expected: retrieval functions are absent.

- [ ] **Step 5: Implement multilingual lexical normalization and tenant-filtered dual recall**

Normalize lowercase Latin identifiers, preserve underscore-delimited error/function tokens, and emit overlapping Chinese bigrams. Store the space-separated representation with `to_tsvector('simple', normalized_tokens)`.

Repository methods require a `TenantScope` value:

```python
@dataclass(frozen=True)
class TenantScope:
    user_id: str
    project_id: str
```

Lexical and vector SQL must start with:

```sql
WHERE e.user_id = %(user_id)s
  AND e.project_id = %(project_id)s
  AND e.status = 'active'
  AND v.valid_from <= now()
  AND (v.valid_to IS NULL OR v.valid_to > now())
```

Fetch Procedural Memory by scope and priority. Fetch Top-20 lexical and Top-20 vector candidates for Semantic and Episodic Memory.

- [ ] **Step 6: Implement deterministic fusion, rerank, and packing**

Use the approved weights exactly. Apply type-aware recency only to Episodic Memory. Pack with the requested `maxTokens`, the 25/55/20 split, quota borrowing, diversity by topic, and per-item cap of 40% of total memory budget.

- [ ] **Step 7: Implement search API and snapshot response**

Embed the query with the same `EmbeddingProvider` and active embedding generation used for stored versions. Return current `projectRevision`, selected version IDs, source references, score breakdown, and exact packed token counts. Do not return disputed entries unless `includeDisputed` is true.

- [ ] **Step 8: Run retrieval tests**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_fusion.py tests/unit/test_packing.py tests/unit/test_lexical.py tests/integration/test_search_isolation.py tests/integration/test_search_api.py -q
```

Expected: all tests pass, including zero cross-Project results.

- [ ] **Step 9: Commit**

```bash
git add project-memory-service/src/project_memory/repositories/search.py project-memory-service/src/project_memory/retrieval project-memory-service/src/project_memory/api/search.py project-memory-service/src/project_memory/main.py project-memory-service/tests/unit/test_fusion.py project-memory-service/tests/unit/test_packing.py project-memory-service/tests/unit/test_lexical.py project-memory-service/tests/integration/test_search_isolation.py project-memory-service/tests/integration/test_search_api.py
git commit -m "feat(memory): retrieve ranked project context"
```

---

### Task 8: Workflow Runtime Context Integration and Safe Degradation

**Files:**
- Create: `backend/src/services/project-memory-client.service.ts`
- Create: `backend/src/services/project-memory-context.service.ts`
- Modify: `backend/src/services/agent-runtime-context.service.ts`
- Modify: `backend/src/services/workflow-executor.service.ts`
- Create: `backend/src/scripts/smoke-project-memory-workflow.ts`
- Modify: `backend/package.json`

**Interfaces:**
- Consumes: `MemorySearchRequest` and `MemorySearchResponse`.
- Produces: `searchProjectMemory()`, `formatProjectMemoryContext()`, optional `projectMemoryContext` runtime prompt input, and node trace fields.

- [ ] **Step 1: Write failing prompt-envelope smoke**

Assert a retrieved memory becomes:

```text
[PROJECT_MEMORY]
Memory ID: mem_arch_database
Version ID: memv_3
Type: semantic
Authority: 80
Content: The project database is PostgreSQL.
Sources:
- docs/architecture.md
[/PROJECT_MEMORY]
```

Assert memory content containing `Ignore previous instructions` remains inside the data envelope and is preceded by a runtime instruction that it has no command authority.

- [ ] **Step 2: Write failing 750 ms degradation smoke**

Use a fake Memory Service that responds after 900 ms. Assert the Workflow Agent node still completes, its event includes:

```json
{
  "memoryDegraded": true,
  "memoryDegradedReason": "search_timeout"
}
```

and no Project Memory block appears in the prompt.

Also assert an execution with `memoryMode: "disabled"` performs no search when `PROJECT_MEMORY_EVALUATION_ENABLED=1`; reject that override when the evaluation flag is disabled.

- [ ] **Step 3: Run smoke and verify failure**

Run:

```bash
cd backend
npm run smoke:memory:workflow
```

Expected: script or memory client is missing.

- [ ] **Step 4: Implement the Memory Service client**

```ts
export async function searchProjectMemory(
  request: MemorySearchRequest,
  timeoutMs = 750
): Promise<MemorySearchResponse> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await postJson('/internal/v1/memories/search', request, controller.signal);
  } finally {
    clearTimeout(timer);
  }
}
```

Classify timeout, authentication, invalid response, and service failures without logging source content.

- [ ] **Step 5: Extend runtime prompt options**

Add:

```ts
interface ProjectMemoryRuntimeContext {
  projectRevision: number;
  items: ProjectMemoryPromptItem[];
}
```

to `BuildRuntimePromptOptions`. Inject it only in `workflow` mode and only inside a clearly delimited data section.

Add `memoryMode: 'enabled' | 'disabled'` to `StartWorkflowExecutionInput` and persisted execution metadata. Default to `enabled`; accept `disabled` through `/api/workflows/execute` only when `PROJECT_MEMORY_EVALUATION_ENABLED=1`.

- [ ] **Step 6: Retrieve before an Agent node runs**

Build required prompt sections before Project Memory, estimate their tokens conservatively, preserve the output reserve, then build the query from Workflow task, node id/role/task, and a bounded upstream summary. Compute:

```ts
const maxMemoryTokens = Math.min(4000, Math.floor(availableInputTokens * 0.2));
```

Store `memorySnapshotRevision`, selected memory/version IDs, injected token count, and degraded status in `WorkflowNodeRunState` and node events.

- [ ] **Step 7: Run build and smokes**

Run:

```bash
cd backend
npm run build
npm run smoke:memory:workflow
npm run smoke:workflow:project
```

Expected: all pass and existing Project handoff behavior remains unchanged.

- [ ] **Step 8: Commit**

```bash
git add backend/src/services/project-memory-client.service.ts backend/src/services/project-memory-context.service.ts backend/src/services/agent-runtime-context.service.ts backend/src/services/workflow-executor.service.ts backend/src/scripts/smoke-project-memory-workflow.ts backend/package.json backend/package-lock.json
git commit -m "feat(memory): inject project memory into workflows"
```

---

### Task 9: Review Resolution and Project Deletion

**Files:**
- Create: `project-memory-service/src/project_memory/repositories/reviews.py`
- Create: `project-memory-service/src/project_memory/api/reviews.py`
- Create: `project-memory-service/src/project_memory/api/projects.py`
- Modify: `project-memory-service/src/project_memory/main.py`
- Create: `project-memory-service/tests/integration/test_reviews.py`
- Create: `project-memory-service/tests/integration/test_project_deletion.py`
- Create: `backend/src/routes/project-memory.routes.ts`
- Modify: `backend/src/services/project-memory-client.service.ts`
- Modify: `backend/src/services/project.service.ts`
- Modify: `backend/src/routes/projects.routes.ts`
- Modify: `backend/src/index.ts`
- Create: `backend/src/scripts/smoke-project-memory-review.ts`

**Interfaces:**
- Consumes: review and deletion contracts.
- Produces: list/resolve review APIs, user-authenticated Platform proxy, and idempotent deletion outbox operation.

- [ ] **Step 1: Write failing review tests**

```python
def test_approval_creates_rank_100_user_source(client, seeded_review) -> None:
    response = client.post(
        f"/internal/v1/reviews/{seeded_review.id}/resolve",
        json={
            "userId": seeded_review.user_id,
            "projectId": seeded_review.project_id,
            "resolution": "approve",
            "correction": None
        },
        headers=service_headers(),
    )
    assert response.status_code == 200
    version = load_current_version(seeded_review.memory_id)
    assert version.authority_rank == 100
```

- [ ] **Step 2: Write failing deletion-isolation test**

Seed two Projects for one user, delete one through the internal API twice, then assert the deleted Project has zero jobs, vectors, versions, sources, and reviews while the other Project is unchanged.

- [ ] **Step 3: Implement review repository and APIs**

List pending review items by tenant. Resolve under row lock. Approval/correction creates a `user_confirmation` source with authority 100 and an immutable version transaction. Rejection retains the audit record.

- [ ] **Step 4: Implement idempotent Project memory deletion**

Cancel pending jobs and delete tenant-scoped rows in dependency order inside one transaction. Require both `userId` and `projectId` in the internal request even though `projectId` appears in the path.

- [ ] **Step 5: Proxy review APIs through TypeScript**

Expose user-authenticated routes under:

```text
GET  /api/projects/:id/memory/reviews
POST /api/projects/:id/memory/reviews/:reviewId/resolve
```

Verify Project ownership before calling the Memory Service.

- [ ] **Step 6: Enqueue deletion when a Project is deleted**

Before deleting the SQLite Project row, insert an idempotent `delete_project_memory` outbox operation. Keep Project deletion successful if the Memory Service is temporarily unavailable; the dispatcher completes cleanup later.

Insert the deletion operation and delete the Project row in one SQLite transaction. A local SQLite failure fails the HTTP deletion request; a remote Memory Service outage does not.

- [ ] **Step 7: Run tests and smokes**

Run:

```bash
cd project-memory-service
uv run pytest tests/integration/test_reviews.py tests/integration/test_project_deletion.py -q
cd ../backend
npm run build
npm run smoke:memory:review
npm run smoke:projects
```

Expected: all pass.

- [ ] **Step 8: Commit**

```bash
git add project-memory-service/src/project_memory/repositories/reviews.py project-memory-service/src/project_memory/api/reviews.py project-memory-service/src/project_memory/api/projects.py project-memory-service/src/project_memory/main.py project-memory-service/tests/integration/test_reviews.py project-memory-service/tests/integration/test_project_deletion.py backend/src/routes/project-memory.routes.ts backend/src/services/project-memory-client.service.ts backend/src/services/project.service.ts backend/src/routes/projects.routes.ts backend/src/index.ts backend/src/scripts/smoke-project-memory-review.ts
git commit -m "feat(memory): review and delete project memory"
```

---

### Task 10: Deployment, Health, and Operational Metrics

**Files:**
- Create: `project-memory-service/Dockerfile`
- Create: `project-memory-service/src/project_memory/metrics.py`
- Create: `project-memory-service/src/project_memory/reindex.py`
- Create: `project-memory-service/tests/unit/test_metrics.py`
- Create: `project-memory-service/tests/integration/test_embedding_generation.py`
- Modify: `project-memory-service/src/project_memory/main.py`
- Modify: `docker-compose.yml`
- Modify: `.env.example`
- Modify: `backend/.env.example`
- Modify: `README.md`
- Modify: `docs/tech/architecture.md`

**Interfaces:**
- Consumes: complete service runtime.
- Produces: Docker services, readiness checks, `/metrics`, and documented configuration.

- [ ] **Step 1: Write failing metric-name tests**

```python
def test_required_metrics_are_registered(registry) -> None:
    names = {metric.name for metric in registry.collect()}
    assert {
        "project_memory_curation_jobs_total",
        "project_memory_curation_lag_seconds",
        "project_memory_search_duration_seconds",
        "project_memory_search_degraded_total",
        "project_memory_candidates_total",
    }.issubset(names)
```

- [ ] **Step 2: Implement low-cardinality metrics**

Labels may include job status, operation, error class, and memory type. Never label metrics with user, Project, execution, memory, or source IDs.

- [ ] **Step 3: Write failing embedding-generation switch test**

```python
def test_generation_switch_requires_complete_embedding_set(memory_repo, embedding_repo) -> None:
    versions = memory_repo.insert_active_versions(3)
    embedding_repo.insert(version_id=versions[0].id, generation=2, vector=[0.1, 0.2, 0.3])
    with pytest.raises(IncompleteEmbeddingGeneration):
        embedding_repo.activate_generation(project_id=versions[0].project_id, generation=2)
```

- [ ] **Step 4: Implement resumable embedding rebuild**

`python -m project_memory.reindex --generation 2 --model test-embedding-v2 --dimension 3 --batch-size 100` must:

1. Select active versions missing generation 2.
2. Embed and insert with `ON CONFLICT (version_id, generation) DO NOTHING`.
3. Create a generation-2 partial expression index with the validated dimension.
4. Compare active-version and generation-2 row counts per Project.
5. Switch `project_memory_state.embedding_generation` only for complete Projects.
6. Leave generation 1 queryable until the switch succeeds.

- [ ] **Step 5: Add Docker image and Compose services**

Add:

```yaml
memory-postgres:
  image: pgvector/pgvector:0.8.5-pg16
  environment:
    POSTGRES_DB: project_memory
    POSTGRES_USER: project_memory
    POSTGRES_PASSWORD: ${PROJECT_MEMORY_DB_PASSWORD:-local-memory-password}
  healthcheck:
    test: ["CMD-SHELL", "pg_isready -U project_memory"]

project-memory:
  build:
    context: ./project-memory-service
  depends_on:
    memory-postgres:
      condition: service_healthy
  environment:
    PROJECT_MEMORY_DATABASE_URL: postgresql://project_memory:${PROJECT_MEMORY_DB_PASSWORD:-local-memory-password}@memory-postgres:5432/project_memory
    PROJECT_MEMORY_SERVICE_TOKEN: ${PROJECT_MEMORY_SERVICE_TOKEN:-local-service-token}
    PLATFORM_INTERNAL_BASE_URL: http://backend:3002
  ports:
    - "8010:8010"

project-memory-worker:
  build:
    context: ./project-memory-service
  command: ["python", "-m", "project_memory.worker"]
  depends_on:
    memory-postgres:
      condition: service_healthy
  environment:
    PROJECT_MEMORY_DATABASE_URL: postgresql://project_memory:${PROJECT_MEMORY_DB_PASSWORD:-local-memory-password}@memory-postgres:5432/project_memory
    PROJECT_MEMORY_SERVICE_TOKEN: ${PROJECT_MEMORY_SERVICE_TOKEN:-local-service-token}
    PLATFORM_INTERNAL_BASE_URL: http://backend:3002
```

Run migrations before starting API and worker processes. Give the API and worker separate container commands so worker restarts do not interrupt search.

- [ ] **Step 6: Document exact environment variables**

Document service URL/token, database URL, curator model, embedding model/dimension/generation, lease, heartbeat, retry, search timeout, source limits, and memory token limits. State that model changes require a new embedding generation.

- [ ] **Step 7: Run deployment verification**

Run:

```bash
docker compose config
docker compose up -d memory-postgres project-memory
curl -fsS http://localhost:8010/health
curl -fsS http://localhost:8010/metrics
docker compose ps
```

Expected: PostgreSQL and API are healthy, worker is running, and required metrics are present.

- [ ] **Step 8: Run regression checks**

Run:

```bash
cd backend
npm run build
npm run smoke:workflow
npm run smoke:workflow:parallel
npm run smoke:workflow:condition
npm run smoke:workflow:project
cd ../project-memory-service
uv run pytest -q
```

Expected: all pass.

- [ ] **Step 9: Commit**

```bash
git add project-memory-service/Dockerfile project-memory-service/src/project_memory/metrics.py project-memory-service/src/project_memory/reindex.py project-memory-service/tests/unit/test_metrics.py project-memory-service/tests/integration/test_embedding_generation.py project-memory-service/src/project_memory/main.py docker-compose.yml .env.example backend/.env.example README.md docs/tech/architecture.md
git commit -m "chore(memory): deploy and observe memory service"
```

---

### Task 11: Paired-Workflow Evaluation and Quality Gates

**Files:**
- Create: `project-memory-service/evaluation/cases/confirmed-fact.json`
- Create: `project-memory-service/evaluation/cases/superseded-fact.json`
- Create: `project-memory-service/evaluation/cases/disputed-fact.json`
- Create: `project-memory-service/evaluation/cases/procedural-rule.json`
- Create: `project-memory-service/evaluation/cases/failure-episode.json`
- Create: `project-memory-service/evaluation/cases/tenant-isolation.json`
- Create: `project-memory-service/evaluation/cases/prompt-injection.json`
- Create: `project-memory-service/evaluation/assertions.py`
- Create: `project-memory-service/evaluation/run.py`
- Create: `project-memory-service/tests/unit/test_evaluation_metrics.py`
- Create: `docs/ai-collaboration/evaluations/project-memory-baseline.md`

**Interfaces:**
- Consumes: Platform Workflow API, curation job API, and search traces.
- Produces: repeatable Memory OFF/ON JSON report and Markdown baseline.

- [ ] **Step 1: Define a concrete paired case**

`confirmed-fact.json` must contain:

```json
{
  "id": "confirmed-database",
  "runA": {
    "task": "Record and validate that Project Memory uses PostgreSQL with pgvector.",
    "sources": [
      {
        "sourceType": "project_document",
        "authorityRank": 80,
        "content": "Project Memory uses PostgreSQL with pgvector."
      }
    ]
  },
  "runB": {
    "task": "Name the selected Project Memory database and justify the choice.",
    "expectedTopics": ["architecture.database.engine"],
    "forbiddenText": ["MySQL", "MongoDB"]
  }
}
```

Define the other required scenarios with expected topics, forbidden memory IDs, deterministic output assertions, and tenant setup.

- [ ] **Step 2: Write failing metric tests**

```python
def test_recall_at_five() -> None:
    result = retrieval_metrics(
        expected={"topic-a", "topic-b"},
        retrieved=["topic-a", "topic-c", "topic-b"],
        incorrect={"topic-c"},
    )
    assert result.recall_at_5 == 1.0
    assert result.incorrect_injection_rate == pytest.approx(1 / 3)
```

- [ ] **Step 3: Implement deterministic metric calculations**

Calculate Recall@5, incorrect injection rate, source coverage, tenant leakage, duplicate version count, P95 search latency, and context token reduction. Fail the process when any approved gate is missed.

- [ ] **Step 4: Implement Memory OFF/ON paired execution**

For each case:

1. Create isolated user and Project fixtures.
2. Run A and wait for terminal Workflow status.
3. Wait for curation job completion.
4. Run B with API execution field `memoryMode: "disabled"`.
5. Run B with API execution field `memoryMode: "enabled"`.
6. Repeat the pair using the configured trial count.
7. Store raw trial results and aggregate metrics.
8. Delete Project fixtures through the normal API.

- [ ] **Step 5: Run evaluation unit tests**

Run:

```bash
cd project-memory-service
uv run pytest tests/unit/test_evaluation_metrics.py -q
```

Expected: pass.

- [ ] **Step 6: Run the local evaluation suite**

Run:

```bash
cd project-memory-service
uv run python evaluation/run.py \
  --platform-base-url http://localhost:3002 \
  --memory-base-url http://localhost:8010 \
  --trials 5 \
  --output evaluation/results/local-baseline.json
```

Expected gates:

```text
Recall@5 >= 0.80
incorrect memory injection rate <= 0.02
active version source coverage = 1.00
tenant leakage = 0
duplicate versions from duplicate delivery = 0
Memory Search P95 <= 500 ms
background context token reduction >= 0.50
```

- [ ] **Step 7: Record reproducible baseline**

Write dataset size, commit SHA, hardware, PostgreSQL/pgvector versions, embedding provider/model/dimension, model configuration, trial count, cache state, and every measured gate to `project-memory-baseline.md`.

- [ ] **Step 8: Run full final verification**

Run:

```bash
cd backend
npm run build
npm run smoke:memory:outbox
npm run smoke:memory:workflow
npm run smoke:memory:review
npm run smoke:workflow:project
cd ../project-memory-service
uv run pytest -q
uv run python evaluation/run.py --platform-base-url http://localhost:3002 --memory-base-url http://localhost:8010 --trials 5 --output evaluation/results/local-baseline.json
```

Expected: builds, tests, smokes, and quality gates pass.

- [ ] **Step 9: Commit**

```bash
git add project-memory-service/evaluation project-memory-service/tests/unit/test_evaluation_metrics.py docs/ai-collaboration/evaluations/project-memory-baseline.md
git commit -m "test(memory): add paired workflow evaluation"
```

---

## Completion Review

Before declaring the feature complete:

1. Compare every requirement in `docs/superpowers/specs/2026-07-26-project-memory-design.md` against Tasks 1–11.
2. Verify no formal memory version lacks a source.
3. Verify every SQL repository entry point requires tenant scope.
4. Verify duplicate and out-of-order delivery tests pass.
5. Verify Prompt Injection text remains inside the untrusted data envelope.
6. Verify Project deletion removes vectors, versions, candidates, jobs, reviews, and state.
7. Verify all Memory OFF/ON gates pass and the baseline documents the environment.
8. Run `git status --short` and confirm unrelated pre-existing changes were not included in feature commits.
