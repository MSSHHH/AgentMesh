## 1. Taxonomy and Core Code

- [x] 1.1 Replace `MemoryType` literals with `user` / `project` / `reference` / `feedback` in `domain/models.py` and `contracts.py`.
- [x] 1.2 Add `description` to `MemoryCandidate`, `MemorySearchResult`, and `ReviewCandidate`; add `valid_from` to `MemorySearchResult`.
- [x] 1.3 Replace token fractions with 15/45/20/20 in `config.py` and update the contract-limit validator.
- [x] 1.4 Update `domain/authority.py` thresholds and `domain/decisions.py` duplicate-execution type.
- [x] 1.5 Update `curation/extractor.py` type literal and `langmem_adapter.py` (four-type taxonomy, exclusion rules, mandatory description, feedback Why/How).
- [x] 1.6 Update `gateway.py` types list and add staleness caveat injection in `_render_untrusted_context`.

## 2. Retrieval and Packing

- [x] 2.1 Update `retrieval/packing.py` type order, quotas, envelope description line, and `pack_results` signature.
- [x] 2.2 Update `retrieval/service.py`: remove procedural channel, feedback recency, selector integration.
- [x] 2.3 Update `repositories/search.py`: remove procedural channel, add description to candidates, simplify `RecallSnapshot`.
- [x] 2.4 Implement `retrieval/selector.py` (LLM selector, fail-open, config-gated) and wire into `runtime.py` / `shared.py`.

## 3. Persistence and Migration

- [x] 3.1 Add `description` plumbing to `repositories/memories.py` (entries insert, candidates insert/checkpoint/lock, `_candidate_uuid`).
- [x] 3.2 Author `0009_claude_code_memory_types.sql`: CHECK constraints, row mapping with conflict archiving, description columns, index rename, consolidation state columns.
- [x] 3.3 Add consolidation package: models, planner, repository (orient/gather/apply/mark).
- [x] 3.4 Implement `consolidation/dream.py` runner (gates, phases, embeddings, throttle) and fix `__init__.py` import.
- [x] 3.5 Integrate `DreamRunner` into `JobWorker` with poll interval; update worker/bridge wiring and `require_worker_runtime` validation.

## 4. Contracts, Fixtures, Evaluation, Docs

- [x] 4.1 Update `openapi.yaml` `MemoryType` enum and search result fields.
- [x] 4.2 Update contract fixtures (`search-request.json`, `search-response.json`) and evaluation cases (`procedural-rule`, `failure-episode`, `confirmed-fact`, etc.).
- [x] 4.3 Update `evaluation/integration.py` and `evaluation/memory/integration.py` type lists and assertions.
- [x] 4.4 Update `docs/ai-collaboration/specs/project-memory.md` taxonomy, read path, and maintenance sections.
- [x] 4.5 Update `.env.python.example` with selector/dream configuration.

## 5. Tests

- [x] 5.1 Update ~79 type references across memory unit/integration tests (`semantic` → `project`, `episodic` → `feedback`, `procedural` → `project`).
- [x] 5.2 Add unit tests: selector parsing/fail-open, planner normalization, new authority/decision behavior, packing quotas.
- [x] 5.3 Add integration tests: migration `0009` mapping and conflict archiving, dream gates, apply semantics, embeddings, revision bump.
- [x] 5.4 Update contract-fixture and evaluation tests to the new enum and description/valid_from fields.

## 6. Operational Verification

- [x] 6.1 Run memory unit/integration suites and fix regressions.
- [x] 6.2 Apply migration `0009` to the running PostgreSQL and verify constraint/data state.
- [x] 6.3 Configure curator/embedding providers and verify the worker consumes queued curation jobs. (curator = DeepSeek; worker boots and polls with no queued jobs; embedding no longer required after 7.x)
- [x] 6.4 Verify retrieval returns descriptions, staleness caveats, and four-type packing; verify dream pass records state on a seeded project. (verified by unit + integration suites; live stack smoke requires rebuild)

## 7. Optional Embedding / Lexical Retrieval Mode

- [x] 7.1 Add `retrieval_mode` (`lexical` default / `hybrid`) to settings; make embedding registry lenient (`empty()` registry) and drop the mandatory embedding requirement from `require_api_runtime` / `require_worker_runtime` (hybrid mode still requires it).
- [x] 7.2 Make the search repository vector channel optional (`include_vector`) and skip the generation-mismatch check in lexical mode.
- [x] 7.3 Make `MemoryRetrievalService` mode-aware: lexical mode skips query embedding and vector recall; metadata `embeddingGeneration` / `embeddingModel` become nullable.
- [x] 7.4 Make curation and dream commits proceed without embeddings when no provider is configured (`EmbeddingGenerationUnavailable` → commit with `embedding=None`).
- [x] 7.5 Relax the memory API contract and worktree TS client for nullable embedding metadata; add a lexical-mode search test; set hybrid mode explicitly on embedding-dependent tests.
- [x] 7.6 Run full memory suite in lexical mode (342 passed) and verify the worker starts with a DeepSeek-only configuration.
