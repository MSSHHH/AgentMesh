## Context

See [proposal.md](./proposal.md) for motivation and [`specs/`](./specs/) for behavioral requirements.

The project memory service (`backend-python/src/shrimpcrab/memory`) currently classifies memories as `semantic` / `episodic` / `procedural`, force-injects `procedural` into every node, and packs under a 25/55/20 token split. It already has durable PostgreSQL/pgvector storage, versioned writes, evidence links, an LLM curator, a review queue, and a leased worker. The migration adopts Claude Code's memory mechanism: four types, description-driven relevance, staleness caveats, exclusion rules, and periodic auto-dream consolidation.

Claude Code (per source analysis) stores flat Markdown topic files with YAML frontmatter (`name`, `description`, `type`) behind an always-loaded `MEMORY.md` index; reads are LLM-routed over descriptions (no vector search); writes happen from the main agent or a background fork with mutual exclusion; and auto dream runs orient → gather → consolidate → prune under time and session gates. A platform memory service cannot copy the file layout without losing multi-tenant isolation, versioning, evidence, and durable job semantics, so the design keeps the existing storage and adopts the taxonomy, descriptions, selection, staleness, and consolidation behavior.

## Goals / Non-Goals

**Goals:**

- Replace the three-type taxonomy with Claude Code's `user` / `project` / `reference` / `feedback` end to end.
- Add curator-written `description` to every memory and use it for relevance selection and packing.
- Enforce Claude Code exclusion rules so code-derivable content is never stored.
- Add staleness caveats and an optional fail-open LLM relevance selector.
- Add auto-dream consolidation with gates, four phases, deterministic guards, and embeddings.
- Make the memory worker operational (consuming the queued curation jobs) with configured providers.

**Non-Goals:**

- Replacing PostgreSQL/pgvector storage with flat Markdown files or a file-based index.
- Building team-memory server sync or KAIROS daily logs (platform has no such server contract).
- Building per-conversation session-memory notes (workflow executions are already the session unit).
- Changing the review approval flow beyond compatibility with consolidation writes.
- Enabling the LLM selector by default; it stays off until deployments raise the retrieval timeout.

## Decisions

### 1. Keep PostgreSQL/pgvector storage; adopt Claude Code behavior, not layout

Flat-file memory works for a single-user CLI. The platform needs tenant-scoped storage, immutable version history, evidence/provenance, review state, and a durable leased job queue. The migration therefore changes the taxonomy and behavior while keeping tables, versions, sources, and embeddings. The equivalent of Claude Code's frontmatter `name` + `description` is the new `memory_entries.description` column; the equivalent of the always-loaded `MEMORY.md` index is the versioned active-memory view the search repository already maintains.

### 2. Type mapping

| Claude Code type | Source | Notes |
|---|---|---|
| `user` | new | role/expertise/preferences/goals; always tenant-private |
| `project` | `semantic` + `procedural` | team-shared facts, decisions, deadlines, execution conventions |
| `reference` | new | pointers to external systems/services/APIs |
| `feedback` | `episodic` | corrections and confirmations, Why + How to apply; same-execution dedup preserved |

Activation thresholds: `user` 80, `project` 60, `reference` 70, `feedback` 85. Token quotas: `user` 15%, `project` 45%, `reference` 20%, `feedback` 20%. No type bypasses relevance ranking; the old procedural force-injection channel is removed.

### 3. Description drives relevance

Every extraction candidate must include a one-line `description` (validated in `ExtractedMemoryCandidate`, max 300 chars). It is persisted on entries and candidates, rendered in the packing envelope (`Description:` line), exposed in search results, and used by the optional LLM selector. The curation prompt mandates it, matching Claude Code's "description used by the selector."

### 4. Optional LLM relevance selector (default off, fail-open)

`retrieval/selector.py` implements a Claude Code style selector: given the query and a manifest of candidates `[type] topic_key (version_id): description`, an OpenAI-compatible chat model returns up to `selector_max_selected` version ids. The stage runs only when `selector_enabled` is true; any failure or timeout returns the hybrid candidates unchanged. Because a selector call exceeds the 750 ms default retrieval budget, enabling it requires raising `retrieval_timeout_seconds` (deployment decision, documented).

### 5. Staleness caveats

`MemorySearchResult` gains `valid_from`; the gateway injects a caveat for memories older than one day ("point-in-time observation; verify against current code"), mirroring Claude Code's memory freshness handling. The caveat is part of the untrusted-context envelope and never changes selection semantics.

### 6. Auto dream: gates, phases, and apply semantics

Consolidation state lives on `project_memory_state` (`last_consolidated_at`, `consolidation_revision`). Gates: interval (`dream_min_interval_hours`, default 24), executions observed since last consolidation (`dream_min_executions`, default 5), no deletion tombstone, and the project advisory write lock (reused from the curation path) so curation and consolidation never race.

Phases:

- Orient: `ConsolidationRepository.snapshot()` reads active memories (type, topic, description, content, importance, confidence, authority, valid_from, source count).
- Gather: `gather_drift()` emits `old`, `disputed`, `low_confidence`, `low_importance`, and `feedback_cluster` signals.
- Consolidate: `DreamPlanner` (LLM, reuses curator provider by default) proposes `merge` / `supersede` / `archive` / `update_description` operations.
- Prune: `apply_plan()` applies operations transactionally: merges and supersedes insert a new version (inheriting evidence sources, closing superseded `valid_to`, bumping revision, embedding the new content), archives close the window and archive the entry, and description updates mutate `memory_entries.description`. Unknown or invalid references are skipped and recorded, never aborting the pass.

The dream planner is fail-open: provider failure yields an empty plan, and the pass still records the consolidation timestamp.

### 7. Review-queue interaction

Pending review items carry `expected_revision`. Consolidation bumps the project revision, which can invalidate pending reviews' optimistic-concurrency check. This change keeps the review resolution flow as-is; consolidation operations that would affect a version under pending review are not filtered in this pass. If review conflicts surface in practice, a follow-up change will filter consolidation targets with pending review items.

### 8. Worker integration and providers

`JobWorker` gains an optional `DreamRunner` and runs it on a poll interval (`dream_poll_seconds`, default 300 s) without blocking curation jobs. The memory worker requires the curator provider; selector and dream reuse the curator model/base/API key unless overridden (`selector_*`, `dream_*`). The embedding provider remains mandatory: DeepSeek exposes no embedding API, so deployments must configure an OpenAI-compatible embedding provider separately.

### 9. Lexical retrieval mode (embeddings optional)

Retrieval defaults to `lexical` mode: full-text + trigram recall with no embedding dependency, matching Claude Code's no-vector-search design. Embeddings become optional:

- `retrieval_mode=lexical` (default): the search service skips query embedding and vector recall; `memory_embeddings` and the embedding generation lifecycle remain in the schema but are dormant; curation and dream commits write memories without embeddings.
- `retrieval_mode=hybrid`: the previous full-text + vector path; requires an embedding provider and validates it at startup.
- `MemorySearchMetadata.embeddingGeneration` / `embeddingModel` are nullable and report `null` in lexical mode; the OpenAPI contract and the TypeScript worktree client accept `null`.
- The optional LLM relevance selector remains the semantic layer on top of lexical recall (Claude Code's selector over descriptions); it stays config-gated so the bounded latency contract is unchanged by default.

This removes the embedding-provider credential requirement entirely: a DeepSeek-only deployment (curator + selector + dream) is fully operational in lexical mode.

## Migration

`0009_claude_code_memory_types.sql`:

- Replace `memory_entries` and `memory_candidates` type CHECK constraints with the four types.
- Map rows: `semantic`, `procedural` → `project` (archiving procedural rows that collide on `(user_id, project_id, type, topic_key)`), `episodic` → `feedback`.
- Add `memory_entries.description` (nullable) and `memory_candidates.description` (default `''`).
- Rename `idx_memory_versions_episode_execution` → `idx_memory_versions_feedback_execution`.
- Add `project_memory_state.last_consolidated_at` and `consolidation_revision`.

The migration runs before the worker starts; code references the new columns after the change deploys.

## Testing

- Unit: packing quotas and type order, authority thresholds, decision dedup for `feedback`, selector parsing/fail-open, planner normalization, migration constraint updates.
- Integration: migration `0009` row mapping and conflict archiving; dream gates (time/execution/lock), apply of merge/supersede/archive/update-description, embedding generation, revision bump, and skipped-op summaries; curation pipeline producing all four types with descriptions.
- Contract/evaluation: OpenAPI enum, search request/response fixtures, evaluation cases re-typed (`procedural-rule` → `project`, `failure-episode` → `feedback`, etc.).
- Operational: memory worker consumes queued curation jobs with configured providers; selector stays off by default.
