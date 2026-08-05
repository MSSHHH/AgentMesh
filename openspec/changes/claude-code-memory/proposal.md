## Why

Project memory currently uses a three-type taxonomy (`semantic` / `episodic` / `procedural`) with `procedural` memories force-injected into every Agent node. The operator asked to adopt Claude Code's memory mechanism: a four-type taxonomy (`user` / `project` / `reference` / `feedback`), description-driven relevance selection, staleness caveats for old memories, exclusion rules that prevent saving code-derivable content, and periodic background consolidation (auto dream). The existing pipeline is also not fully operational: the memory worker lacks provider credentials, curation jobs queue without being consumed, and projects run with `memoryDegraded=true`.

## What Changes

- Replace `semantic` / `episodic` / `procedural` with Claude Code's four-type taxonomy (`user` / `project` / `reference` / `feedback`) across the memory domain, contracts, retrieval, packing, curation, gateway, and configuration:
  - `user`: role, expertise, preferences, goals; always private.
  - `project`: durable project facts, decisions, deadlines, incidents, and team-shared execution conventions (absorbs `semantic` and `procedural`).
  - `reference`: pointers to external systems, tools, services, and APIs.
  - `feedback`: explicit corrections and confirmations, with Why and How to apply (absorbs reviewable `episodic` content).
- Add a `description` field to every memory entry and extraction candidate; the curator LLM writes it and it drives query-time relevance selection, mirroring Claude Code's frontmatter `name` + `description`.
- Update the curator extraction prompt with the Claude Code taxonomy definitions, exclusion rules (no code patterns, architecture, file paths, git history, fix recipes, document duplicates, or ephemeral task details), and a mandatory `description` for every candidate.
- Stop force-injecting procedural memories; all four types are relevance-ranked and packed under explicit token quotas (`user` 15% / `project` 45% / `reference` 20% / `feedback` 20%).
- Add an optional, fail-open LLM relevance selector stage (Claude Code "Sonnet selector" equivalent) that re-ranks hybrid-recall candidates by description. Disabled by default so the bounded retrieval latency contract is unchanged.
- Inject staleness caveats into retrieved context for memories older than one day ("point-in-time observation; verify against current code"), matching Claude Code's memory freshness handling.
- Add auto-dream memory consolidation:
  - Gates: at least 24 hours since the last consolidation and at least 5 executions observed since then, plus a Project-scoped PostgreSQL advisory lock.
  - Four phases: orient (snapshot active memories), gather (drift, dispute, confidence, importance, and feedback-cluster signals), consolidate (LLM-proposed merge / supersede / archive / update-description operations), prune (apply versioned writes, archive absorbed entries, mark consolidation state).
  - Deterministic guards: operations only reference active versions of the same tenant, merges require the same memory type, new versions inherit evidence sources, and every version-changing write bumps the project revision.
- Persist consolidation state on `project_memory_state` (`last_consolidated_at`, `consolidation_revision`) and run the dream pass from the memory worker on a poll interval.
- Add database migration `0009`: relax `memory_entries` / `memory_candidates` type CHECK constraints to the four types, migrate existing rows (`semantic` / `procedural` → `project`, `episodic` → `feedback`, archiving conflicts), add `description` columns, rename the episode-execution index to feedback semantics, and add consolidation state columns.
- Update the memory API contract (`MemorySearchResult.description`, `valid_from`), OpenAPI enum, contract fixtures, evaluation cases, and the Project Memory design document.
- Update unit and integration tests (~79 type references) and add coverage for the selector, dream gates/plan/apply, and migration `0009`.

## Capabilities

### Modified Capabilities

- `project-memory-integration`: Redefines the memory taxonomy, extraction, retrieval, packing, and injection behavior; adds descriptions, staleness caveats, and the optional LLM selector while preserving tenant isolation, provenance, versioning, review, and deletion requirements.

### New Capabilities

- `memory-consolidation`: Defines auto-dream consolidation gates, the orient/gather/consolidate/prune phases, deterministic apply guards, embedding generation for consolidated versions, and consolidation state tracking.

## Impact

- The Python memory service (`backend-python/src/shrimpcrab/memory`) changes across domain models, contracts, retrieval, packing, curation, repositories, configuration, runtime wiring, and the worker loop; the `consolidation` package and `retrieval/selector.py` are new modules.
- PostgreSQL migration `0009` is a breaking schema change for stored memory type values; existing rows are mapped and conflicting topics archived rather than dropped.
- The public memory API enum changes from three to four types, and search results gain `description` and `valid_from` fields; contract fixtures and OpenAPI must be released together with the backend.
- The memory worker now requires an LLM provider for curation (and optionally for the selector and dream planner); an embedding provider is still required because the current DeepSeek deployment exposes no embedding API.
- Latency contract: the selector is off by default; deployments that enable it must raise `retrieval_timeout_seconds` accordingly.
- Evaluation cases that assert procedural force-injection semantics are rewritten, because procedural rules become relevance-ranked `project` memories.
- Release gates: migration tests, selector unit tests, dream integration tests, updated evaluation cases, and a runnable memory worker consuming the queued curation jobs.
