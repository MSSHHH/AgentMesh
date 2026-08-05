## Purpose

Provide Claude Code style auto-dream consolidation for project memory: periodic, gated, lock-scoped background maintenance that merges duplicates, supersedes stale facts, archives dead weight, sharpens descriptions, and keeps retrieval indexes healthy without breaking the curation write path.

## ADDED Requirements

### Requirement: Consolidation is gated and lock-scoped
A consolidation pass for a project SHALL run only when all gates pass: at least `dream_min_interval_hours` since the last consolidation, at least `dream_min_executions` distinct executions observed since then, the project is not tombstoned, and the worker holds the project-scoped advisory write lock.

#### Scenario: Time gate has not elapsed
- **WHEN** the worker evaluates a project whose last consolidation is newer than the configured interval
- **THEN** the project is skipped without reading or modifying memories

#### Scenario: Not enough new executions
- **WHEN** fewer than the configured number of executions produced memory sources since the last consolidation
- **THEN** the project is skipped

#### Scenario: Deleted project is evaluated
- **WHEN** a consolidation candidate has a project deletion tombstone
- **THEN** the pass skips the project and never revives its memories

#### Scenario: Two workers race on the same project
- **WHEN** two worker processes attempt consolidation for the same project concurrently
- **THEN** exactly one proceeds and the other skips without duplicating consolidation state

### Requirement: Consolidation follows orient, gather, consolidate, and prune phases
Each project pass SHALL execute four phases: orient (snapshot active memories), gather (collect drift, dispute, low-confidence, low-importance, and feedback-cluster signals), consolidate (LLM-proposed operations), and prune (apply versioned writes and record consolidation state).

#### Scenario: Healthy memory set
- **WHEN** the gather phase finds no drift or redundancy signals
- **THEN** the consolidate phase may return no operations and the pass records the consolidation timestamp without changing memories

#### Scenario: Duplicate feedback memories accumulate
- **WHEN** more than three feedback memories share a topic
- **THEN** the gather phase emits a feedback-cluster signal so the planner can propose a merge

### Requirement: Consolidation operations are deterministic-guarded and versioned
Applied consolidation operations SHALL only reference active, same-tenant versions; merges SHALL require the same memory type; new versions SHALL inherit evidence sources from the versions they absorb or supersede; every version-changing write SHALL produce a new version, close the superseded `valid_to`, and bump the project revision.

#### Scenario: Planner references an unknown version id
- **WHEN** the planner proposes an operation referencing a version id that is not active in the project
- **THEN** the operation is skipped and recorded in the pass summary without aborting the pass

#### Scenario: Planner proposes a cross-type merge
- **WHEN** the planner proposes merging memories of different types
- **THEN** the merge is skipped and recorded in the pass summary

#### Scenario: Superseded memory is archived
- **WHEN** a supersede or merge closes a version's validity window
- **THEN** the entry becomes archived, its history remains queryable, and its current version is excluded from retrieval

### Requirement: Consolidated versions receive embeddings
Every new version created by a merge or supersede SHALL receive an embedding for the project's active embedding generation so it remains recallable after consolidation.

#### Scenario: Embedding provider is unavailable
- **WHEN** embedding generation fails for a consolidated version
- **THEN** the version is not committed and the pass records the failure without corrupting prior state

### Requirement: Consolidation state is observable and idempotent
The pass SHALL record `last_consolidated_at` and `consolidation_revision` on the project state, SHALL summarize applied and skipped operations, and SHALL be safe to run repeatedly without changing memories when no operations apply.

#### Scenario: Pass applies operations
- **WHEN** a pass applies at least one operation
- **THEN** the project revision advances, the consolidation timestamp updates, and the summary records applied and skipped counts

#### Scenario: Pass is interrupted mid-apply
- **WHEN** an error aborts the transaction before the summary is written
- **THEN** no partial operation remains and the previous consolidation state stays valid
