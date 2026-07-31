## Purpose

Make product data and long-running work durable, tenant-isolated, transactionally consistent, and safely migratable from the legacy local database.

## ADDED Requirements

### Requirement: Product and runtime records are durable
Users, agents, projects, conversations, teams, providers, integrations, executions, events, artifacts, and memory metadata SHALL remain available and internally consistent after service or host restarts.

#### Scenario: Services restart after committed mutation
- **WHEN** a successful API mutation has been acknowledged before services restart
- **THEN** the mutation remains visible with the same ownership and identifiers after restart

### Requirement: Tenant isolation is enforced at persistence boundaries
Every private product, workflow, artifact, job, and memory operation SHALL be scoped by the authenticated tenant or an explicitly authorized system principal.

#### Scenario: Query omits an ownership constraint
- **WHEN** an application path attempts to read or mutate a tenant-owned record without valid tenant scope
- **THEN** the persistence boundary rejects the operation rather than relying solely on route-level filtering

### Requirement: State transitions are atomic
Mutations that publish work or events SHALL atomically commit their authoritative state and corresponding durable dispatch record so crashes cannot create invisible work or observable events for rolled-back data.

#### Scenario: Failure occurs while starting a workflow
- **WHEN** persistence fails between execution creation and job publication
- **THEN** the system leaves either a complete queued execution with recoverable work or no acknowledged execution

### Requirement: Jobs use recoverable exclusive leases
Background jobs SHALL have at most one active lease owner at a time, SHALL renew leases while making progress, and SHALL become recoverable after an owner stops renewing.

#### Scenario: Two workers request the same queued job
- **WHEN** workers compete concurrently for available work
- **THEN** only one worker obtains the active lease for that job

#### Scenario: Lease owner crashes
- **WHEN** a worker stops renewing a nonterminal job lease
- **THEN** the job becomes eligible for safe recovery after the lease expires

### Requirement: Legacy data migration is complete and verifiable
The migration SHALL preserve supported legacy records, stable identifiers, ownership, relationships, timestamps, password hashes, JSON values, and terminal execution history or SHALL report each intentionally unsupported record before cutover.

#### Scenario: Migration verification succeeds
- **WHEN** legacy export and target import finish
- **THEN** automated reconciliation confirms expected row counts, identifiers, relationships, ownership, and representative content before cutover is allowed

#### Scenario: Migration verification fails
- **WHEN** reconciliation finds missing, duplicated, orphaned, or semantically changed records
- **THEN** cutover is blocked and a diagnostic report identifies the affected records

### Requirement: Cutover is reversible until acceptance
The migration process SHALL define an acceptance boundary and SHALL retain a tested recovery path to the last consistent legacy state until that boundary is approved.

#### Scenario: Critical compatibility failure appears during cutover
- **WHEN** acceptance gates fail before legacy retirement
- **THEN** operators can route traffic back to the legacy backend without losing mutations acknowledged under the declared cutover procedure

