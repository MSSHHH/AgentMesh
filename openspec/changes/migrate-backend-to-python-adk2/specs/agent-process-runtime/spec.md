## Purpose

Run heterogeneous external Agent CLIs safely and consistently while providing streaming output, cancellation, timeout, isolation, and retry behavior to chat and workflow consumers.

## ADDED Requirements

### Requirement: Supported Agent runtimes use a common invocation contract
Each supported external Agent runtime SHALL expose a common contract for health checking, starting a session or task, streaming output, accepting input when supported, and terminating work.

#### Scenario: Supported runtime is available
- **WHEN** the platform invokes a configured Codex, Claude Code, OpenCode, OpenClaw, Hermes, Coze, or compatible runtime
- **THEN** runtime-specific arguments and environment are translated into the common result and event contract

#### Scenario: Runtime is unavailable
- **WHEN** the selected executable, credentials, or required environment is unavailable
- **THEN** the platform returns a classified availability failure or declared fallback handoff with the original reason preserved

### Requirement: Output is streamed and bounded
The process runtime SHALL consume stdout and stderr without deadlock, publish authorized output incrementally, and enforce configured per-message and total-output bounds.

#### Scenario: Agent emits output over time
- **WHEN** a running Agent writes multiple output chunks
- **THEN** authorized subscribers receive ordered chunks before process completion

#### Scenario: Agent exceeds output limits
- **WHEN** a process emits more output than the configured bound
- **THEN** the runtime truncates or externalizes excess output according to policy and records that truncation occurred

### Requirement: Timeout and cancellation terminate the process tree
The process runtime MUST terminate the launched process and its descendants on cancellation, timeout, or worker shutdown using platform-appropriate graceful and forced termination stages.

#### Scenario: Child process ignores graceful termination
- **WHEN** the grace period expires while any descendant remains alive
- **THEN** the runtime force-terminates the remaining process tree and records the termination outcome

#### Scenario: Worker shuts down
- **WHEN** a worker receives a shutdown request while Agent processes are active
- **THEN** it stops accepting work, terminates or safely hands off active invocations, and does not abandon an untracked process tree

### Requirement: Invocation workspaces are isolated
Each invocation SHALL run inside an authorized workspace scoped to its user, project, execution, and activation, and MUST NOT access another tenant's workspace through supplied paths or symlinks.

#### Scenario: Invocation receives a traversal path
- **WHEN** an input, manifest, upload, or artifact reference resolves outside the authorized workspace
- **THEN** the runtime rejects the invocation before launching the external process

### Requirement: Side-effecting invocations are idempotent
The platform SHALL assign a stable idempotency identity to every node activation attempt and SHALL prevent retry or recovery from committing the same declared external side effect more than once.

#### Scenario: Completion acknowledgement is lost
- **WHEN** an Agent completes a side effect but the worker stops before acknowledging completion
- **THEN** recovery reconciles the invocation identity before deciding whether execution may repeat

### Requirement: Secrets are scoped and redacted
Agent processes SHALL receive only the credentials and environment values required for their configured provider, and public output, artifacts, events, and diagnostics MUST redact configured secrets.

#### Scenario: Agent echoes a provider credential
- **WHEN** process output contains a known injected secret
- **THEN** the value is redacted before persistence or client delivery

