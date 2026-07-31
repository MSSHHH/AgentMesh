## Purpose

Keep project files, workflow snapshots, uploads, and generated artifacts durable and tenant-safe while allowing external Agent processes to work in temporary local directories.

## ADDED Requirements

### Requirement: Durable content is independent of one worker disk
Project snapshots, uploads, handoff files, and artifacts required after an execution SHALL be committed to durable storage before the system reports them as durable or complete.

#### Scenario: Worker disappears after artifact commit
- **WHEN** the worker that produced an artifact becomes unavailable
- **THEN** an authorized client or later worker can retrieve the artifact without access to the original worker disk

#### Scenario: Durable upload fails
- **WHEN** storage rejects or interrupts an artifact upload
- **THEN** the artifact is not reported as successfully committed and the producing operation records a recoverable failure

### Requirement: Execution workspaces are materialized from immutable inputs
Each workflow run SHALL start from an identified project or workflow snapshot and SHALL use an isolated execution workspace whose changes do not mutate marketplace sources, Agent solo workspaces, or another run.

#### Scenario: Two workflows run for one project
- **WHEN** two executions start from the same project snapshot
- **THEN** each receives an isolated workspace and one execution's uncommitted changes are invisible to the other

### Requirement: Workspace results are captured before cleanup
The system SHALL collect declared artifacts and relevant workspace changes, persist their metadata and content, and only then clean the ephemeral execution directory.

#### Scenario: Execution succeeds
- **WHEN** all terminal collection operations complete
- **THEN** the execution references durable artifacts with content hash, size, media type, producer activation, and storage identity

#### Scenario: Worker restarts during collection
- **WHEN** cleanup or collection is interrupted
- **THEN** recovery can distinguish already committed artifacts from incomplete temporary files and avoids duplicate logical artifacts

### Requirement: Paths and object identities are tenant-safe
All file and object operations MUST normalize and validate relative paths, reject traversal and unsafe absolute or drive paths, contain symlink resolution, and authorize the resolved tenant-scoped object.

#### Scenario: Malicious archive contains traversal entries
- **WHEN** an uploaded archive contains an entry that resolves outside its authorized extraction root
- **THEN** extraction rejects the unsafe entry without writing outside the root

#### Scenario: User guesses another artifact identifier
- **WHEN** a user requests an object reference owned by another tenant
- **THEN** access is denied before a storage read or signed download is issued

### Requirement: Storage backends preserve observable behavior
Local development and production storage providers SHALL provide equivalent authorization, content integrity, artifact metadata, versioning, upload, download, and deletion semantics.

#### Scenario: Storage provider is changed
- **WHEN** the platform uses a different configured storage provider
- **THEN** existing API and workflow artifact behavior remains compatible

### Requirement: Project deletion covers durable content
Deleting a project SHALL revoke access to its snapshots and artifacts and SHALL schedule or perform deletion according to the declared retention policy without affecting shared immutable marketplace sources.

#### Scenario: User deletes a project
- **WHEN** project deletion is accepted
- **THEN** project metadata, private object references, execution workspaces, and memory deletion work are handled consistently and become inaccessible to the user

