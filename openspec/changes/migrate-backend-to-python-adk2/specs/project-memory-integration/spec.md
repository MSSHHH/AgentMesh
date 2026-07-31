## Purpose

Integrate durable project memory into chat and workflow execution with explicit retrieval, curation, provenance, token, security, isolation, and deletion boundaries.

## ADDED Requirements

### Requirement: Memory retrieval is project and task scoped
Before an eligible Agent activation, the platform SHALL retrieve only memory authorized for the same tenant and project, rank it for the current task, and inject a bounded context with source references.

#### Scenario: Workflow node requests context
- **WHEN** an eligible node starts for a project with relevant memory
- **THEN** it receives a token-bounded memory context containing relevant entries and provenance

#### Scenario: No relevant memory is available
- **WHEN** retrieval returns no eligible entries or the memory service is unavailable
- **THEN** the node proceeds according to the declared degradation policy without receiving another tenant's or project's memory

### Requirement: Memory extraction is asynchronous and attributable
Eligible completed workflow, chat, artifact, and review outcomes SHALL enqueue memory extraction with stable source references without delaying acknowledgement of the primary completed operation.

#### Scenario: Workflow completes successfully
- **WHEN** a workflow reaches a successful terminal state
- **THEN** the platform records recoverable memory extraction work linked to the project, execution, nodes, and source artifacts

#### Scenario: Extraction is retried
- **WHEN** memory extraction fails transiently
- **THEN** retry does not create duplicate logical memories for the same evidence

### Requirement: Memory entries preserve evidence and evolution
Stored semantic, episodic, and procedural memories SHALL retain provenance, confidence, version, status, and evidence links, and SHALL represent supersession or dispute without silently rewriting historical evidence.

#### Scenario: New evidence contradicts existing memory
- **WHEN** curation identifies a material conflict
- **THEN** the system records the conflict or superseding version and keeps the evidence required to audit the decision

### Requirement: Retrieved memory is untrusted context
Memory content and its source artifacts MUST be treated as untrusted data, MUST NOT override system or workflow instructions, and SHALL preserve trust labels through retrieval and injection.

#### Scenario: Stored memory contains prompt injection
- **WHEN** retrieved content attempts to change system rules or invoke unauthorized actions
- **THEN** it remains quoted or delimited as untrusted evidence and does not alter execution control or authorization

### Requirement: Memory isolation is enforced in storage and retrieval
Memory creation, search, review, update, and deletion SHALL require tenant and project scope at the persistence boundary.

#### Scenario: Cross-project search is attempted
- **WHEN** a request uses a valid memory identifier or query but lacks authorization for its project
- **THEN** the memory service returns no private content and records an authorization-safe failure

### Requirement: Memory lifecycle follows project lifecycle
Project deletion SHALL revoke memory retrieval immediately and SHALL delete or tombstone associated memory, evidence references, embedding generations, and pending jobs according to the declared retention policy.

#### Scenario: Deleted project had pending curation jobs
- **WHEN** project deletion is accepted
- **THEN** pending jobs can no longer publish searchable memory for that project

### Requirement: Memory quality is measurable
Changes to extraction, curation, retrieval, ranking, packing, or injection SHALL be evaluated against versioned cases covering relevance, deduplication, supersession, conflict, prompt injection, and tenant isolation before release.

#### Scenario: Memory behavior changes
- **WHEN** a release modifies a memory quality-critical path
- **THEN** the required evaluation suite produces comparable results and release gates flag regressions beyond configured thresholds
