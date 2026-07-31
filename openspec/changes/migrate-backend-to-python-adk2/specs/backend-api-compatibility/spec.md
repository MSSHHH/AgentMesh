## Purpose

Preserve every frontend-facing platform contract while the backend implementation is replaced, so existing web and desktop clients continue to operate without migration-specific code.

## ADDED Requirements

### Requirement: HTTP contract compatibility
The replacement backend SHALL preserve the existing public HTTP paths, methods, authentication requirements, accepted request fields, response fields, status codes, content types, and pagination behavior unless a separately versioned API change explicitly supersedes them.

#### Scenario: Existing client calls a migrated endpoint
- **WHEN** an existing frontend sends a request that the legacy backend accepts
- **THEN** the replacement backend returns an equivalent status, response shape, and observable side effect

#### Scenario: Invalid input reaches a migrated endpoint
- **WHEN** an existing frontend sends malformed, missing, or unauthorized input
- **THEN** the replacement backend returns an error status and JSON error shape compatible with the legacy contract

### Requirement: Authentication continuity
The replacement backend SHALL accept valid unexpired credentials issued before cutover and SHALL enforce the same user ownership boundaries on agents, projects, conversations, teams, providers, integrations, executions, and files.

#### Scenario: User continues a session through cutover
- **WHEN** a user presents a valid credential issued by the legacy backend
- **THEN** the replacement backend authenticates the same user without requiring an immediate login

#### Scenario: User requests another tenant's resource
- **WHEN** an authenticated user requests a private resource owned by another user
- **THEN** the backend denies access without revealing private resource contents or sensitive existence details

### Requirement: WebSocket contract compatibility
The replacement backend SHALL preserve connection parameters, authentication behavior, message envelopes, event type names, payload shapes, ping/pong behavior, and close semantics for both chat and workflow channels.

#### Scenario: Existing chat hook connects
- **WHEN** the current frontend opens an authenticated chat WebSocket and sends a supported message
- **THEN** it receives compatible session, output, persistence, completion, and error messages

#### Scenario: Existing workflow hook connects
- **WHEN** the current frontend subscribes to a project's workflow channel
- **THEN** it receives `workflow_event` envelopes whose payloads remain compatible with the existing `WorkflowEventDelta` contract

### Requirement: Upload and download compatibility
The replacement backend SHALL preserve supported upload formats, size enforcement, file preview, archive, and download behavior while applying authorization and path-safety checks before reading or writing content.

#### Scenario: User downloads an authorized artifact
- **WHEN** a user requests an artifact belonging to an accessible project
- **THEN** the backend returns the expected bytes, filename, and content type

#### Scenario: Upload exceeds a configured limit
- **WHEN** a user submits an upload larger than the configured maximum
- **THEN** the backend rejects it with a bounded error response without retaining a partial durable artifact

### Requirement: Sensitive implementation details remain private
Public responses and events MUST NOT expose host filesystem paths, provider secrets, process environment values, database credentials, or internal runtime payloads.

#### Scenario: Runtime operation fails
- **WHEN** a database, storage, Agent process, or workflow operation raises an internal error
- **THEN** the client receives a stable public error while sensitive diagnostic details remain restricted to authorized logs

