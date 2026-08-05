## Purpose

Integrate durable project memory into chat and workflow execution with explicit retrieval, curation, provenance, token, security, isolation, and deletion boundaries, adopting the Claude Code four-type memory taxonomy and description-driven relevance behavior.

## MODIFIED Requirements

### Requirement: Memory entries preserve evidence and evolution
Stored `user`, `project`, `reference`, and `feedback` memories SHALL retain provenance, confidence, version, status, evidence links, and a curator-written `description`, and SHALL represent supersession or dispute without silently rewriting historical evidence.

#### Scenario: New evidence contradicts existing memory
- **WHEN** curation identifies a material conflict
- **THEN** the system records the conflict or superseding version and keeps the evidence required to audit the decision

#### Scenario: A memory changes type during migration
- **WHEN** database migration `0009` runs over existing `semantic`, `episodic`, or `procedural` rows
- **THEN** `semantic` and `procedural` rows become `project`, `episodic` rows become `feedback`, conflicting topics on the same tenant are archived rather than merged or dropped, and the memory remains searchable with its version history intact

### Requirement: Memory extraction is asynchronous and attributable
Eligible completed workflow, chat, artifact, and review outcomes SHALL enqueue memory extraction with stable source references without delaying acknowledgement of the primary completed operation, and the curator SHALL classify candidates into the Claude Code taxonomy.

#### Scenario: Workflow completes successfully
- **WHEN** a workflow reaches a successful terminal state
- **THEN** the platform records recoverable memory extraction work linked to the project, execution, nodes, and source artifacts

#### Scenario: Extraction is retried
- **WHEN** memory extraction fails transiently
- **THEN** retry does not create duplicate logical memories for the same evidence

#### Scenario: A workflow output contains a user correction
- **WHEN** the curator extracts a correction or confirmation from the outcome
- **THEN** the candidate is typed `feedback`, includes Why and How to apply in its content, and carries a one-line description

## ADDED Requirements

### Requirement: Memory entries carry a description for relevance selection
Every memory entry and extraction candidate SHALL have a one-line `description` written by the curator, exposed in search results, and used by retrieval and packing so query-time relevance is description-driven.

#### Scenario: Curator writes a candidate
- **WHEN** the curator produces a memory candidate
- **THEN** the candidate includes a non-empty one-line description summarizing the memory topic

#### Scenario: Search results expose the description
- **WHEN** a search response returns a memory
- **THEN** the result includes the description alongside content and provenance

### Requirement: Extraction follows Claude Code taxonomy and exclusion rules
The curator prompt SHALL define the four memory types (`user` always private; `project` team-shared facts and execution conventions; `reference` external system pointers; `feedback` corrections and confirmations with Why and How to apply) and SHALL exclude content derivable from code or git history, including code patterns, architecture, file paths, fix recipes, document duplicates, and ephemeral task details.

#### Scenario: Candidate is code-derivable
- **WHEN** the curator evaluates a workflow outcome that only restates code structure, a file path, or a debugging fix recipe
- **THEN** the curator does not persist it as a memory

#### Scenario: Candidate is a user preference
- **WHEN** the curator extracts a user role, expertise, preference, or goal
- **THEN** the candidate is typed `user` and remains scoped to its tenant

### Requirement: Retrieved memories carry staleness caveats
Retrieval injection SHALL mark memories older than one day as point-in-time observations that must be verified against current code before being asserted as fact.

#### Scenario: A memory is older than one day
- **WHEN** a retrieved memory has a `valid_from` older than 24 hours
- **THEN** the injected context includes a caveat noting the memory's age and instructing verification against current state

### Requirement: Retrieval may use an LLM relevance selector
The memory service MAY offer an optional, fail-open LLM relevance selector that re-ranks hybrid-recall candidates by description; when disabled (the default), retrieval SHALL remain within the bounded latency contract and the selector SHALL NOT alter recall results.

#### Scenario: Selector is disabled
- **WHEN** the selector is not configured
- **THEN** retrieval uses hybrid recall, reranking, and token packing without any LLM selection call

#### Scenario: Selector is enabled but the provider fails
- **WHEN** the selector call fails or times out
- **THEN** retrieval proceeds with the hybrid-recall candidates unchanged and never raises because of the selector

#### Scenario: Selector is enabled and healthy
- **WHEN** the selector returns a subset of candidate version ids
- **THEN** only the selected ids proceed to token packing and injection, and selected ids are validated against the candidate set

### Requirement: Procedural rules are relevance-ranked project memory
`procedural` memories SHALL be re-typed as `project` and SHALL NOT be force-injected into every Agent node; they are recalled only when relevant to the current task.

#### Scenario: A workflow execution rule is not relevant to the node
- **WHEN** a node query does not match a stored execution convention
- **THEN** the convention is not injected, and no memory type bypasses relevance ranking
