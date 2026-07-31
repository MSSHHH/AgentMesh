## Purpose

Provide deterministic, durable execution of the product Workflow DSL across branches, parallel work, joins, loops, interruptions, failures, and process restarts.

## ADDED Requirements

### Requirement: Workflow DSL remains the product contract
The runtime SHALL accept and validate Workflow DSL schema version `1.0` independently of any internal workflow framework representation, and SHALL reject invalid graphs before execution starts.

#### Scenario: Valid DSL is submitted
- **WHEN** a workflow contains valid start, agent, condition, and end nodes with valid execution limits
- **THEN** the runtime creates an execution from an internal compiled representation without changing the submitted product contract

#### Scenario: Invalid graph is submitted
- **WHEN** a workflow has an unsupported schema version, missing required node, invalid edge, unsafe cycle configuration, or unreachable required termination path
- **THEN** the runtime rejects it with actionable validation errors and starts no nodes

### Requirement: Deterministic graph routing
The runtime SHALL execute sequential edges, conditional branches, fan-out, fan-in, and bounded back edges according to graph structure and explicit machine-readable routing results rather than keyword guesses.

#### Scenario: Conditional result selects a branch
- **WHEN** a condition node produces a valid routing result
- **THEN** only the matching outgoing branch becomes active

#### Scenario: Conditional result is invalid
- **WHEN** a condition node does not produce a supported routing result
- **THEN** the runtime follows a declared safe default or fails the node explicitly without silently stalling

#### Scenario: Parallel branches join
- **WHEN** all active upstream branches required by a join complete successfully
- **THEN** the downstream join node runs once with references to every required upstream result

### Requirement: Loop execution is bounded and historical
The runtime SHALL enforce workflow and node iteration limits, and SHALL record each repeated node activation separately without overwriting earlier attempts or outputs.

#### Scenario: Loop converges
- **WHEN** a loop condition selects an exit branch before its configured limit
- **THEN** execution continues through the exit branch and preserves all prior activation records

#### Scenario: Loop reaches its limit
- **WHEN** another back edge would exceed the configured maximum
- **THEN** the runtime terminates or routes according to the declared limit policy and records the reason

### Requirement: Durable execution lifecycle
Execution status, node activations, state changes, selected routes, attempts, timestamps, errors, and completion results SHALL survive API or worker process restarts.

#### Scenario: Worker stops during an execution
- **WHEN** a worker terminates after durable progress has been recorded
- **THEN** another eligible worker can recover the execution from the last valid durable boundary without losing completed history

#### Scenario: Terminal execution is queried after restart
- **WHEN** a client requests a completed, failed, or cancelled execution after services restart
- **THEN** the backend returns the same terminal status, node history, artifacts, and final result

### Requirement: Ordered and replayable workflow events
Every persisted workflow event SHALL have a stable execution identifier and monotonically increasing sequence within that execution, and authorized subscribers SHALL be able to recover events missed during disconnection.

#### Scenario: Subscriber reconnects after missing events
- **WHEN** a workflow subscriber reconnects with its last observed sequence
- **THEN** the system replays later authorized events in order before continuing live delivery

#### Scenario: Duplicate delivery occurs
- **WHEN** transport recovery delivers an event more than once
- **THEN** the event retains the same identity and sequence so clients can deduplicate it

### Requirement: Cancellation and timeout reach active work
Cancelling or timing out an execution SHALL prevent new node activations, request termination of active node work, persist the terminal reason, and emit a terminal event.

#### Scenario: User cancels a running execution
- **WHEN** an authorized user cancels an execution with active Agent processes
- **THEN** the runtime requests process-tree termination, schedules no new nodes, and reports cancellation only after active work is terminated or explicitly marked orphaned

### Requirement: Interrupt and resume are durable
The runtime SHALL support explicit waiting states for human input or external messages and SHALL resume from the waiting boundary without re-running previously committed side effects.

#### Scenario: Workflow requests approval
- **WHEN** a node creates a human approval interrupt
- **THEN** the execution enters a durable waiting state containing the expected input contract

#### Scenario: Authorized response resumes execution
- **WHEN** a valid response is submitted for an active interrupt
- **THEN** the runtime records the response and resumes the intended continuation exactly once

### Requirement: State and artifact boundaries are explicit
Node inputs SHALL contain only declared task context, selected workflow state, upstream outputs, memory context, and artifact references needed by that activation; large or binary content MUST be passed by authorized artifact reference.

#### Scenario: Upstream node produces a large file
- **WHEN** a downstream node depends on that file
- **THEN** the downstream input contains an authorized artifact reference and bounded preview rather than embedding the complete file in workflow state

