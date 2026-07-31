# Python ADK 2.0 Cutover Runbook

This runbook is deliberately reversible. The legacy TypeScript service and its
SQLite/workspace data remain intact until the stabilization gate is explicitly
accepted.

## Roles and authority

- Incident commander: owns freeze, acceptance, and rollback decisions.
- Migration operator: creates evidence, imports, and reconciles.
- Application operator: starts Python roles and changes routing.
- Verifier: runs isolated acceptance checks and records results.

No person should perform and approve the same production cutover.

## Preconditions

1. CI release gates are green for the exact image digest.
2. PostgreSQL/pgvector, S3-compatible storage, encryption keys, JWT secret, and
   Project Memory model credentials are healthy.
3. Legacy fixture comparisons and a full rehearsal are green.
4. Backup retention location is immutable and has enough capacity.
5. The rollback route is tested, not merely documented.

## Rehearsal

1. Copy a recent production-like SQLite database and workspace tree into an
   isolated environment. Never point rehearsal tools at live paths.
2. Start PostgreSQL, MinIO, and the one-shot `migrate` service.
3. Run the read-only exporter. Record SQLite SHA-256, schema version, high-water
   mark, table counts, row checksums, and workspace manifest.
4. Run the idempotent importer twice. A second run must not create duplicates.
5. Reconcile counts, identities, ownership, relationships, timestamps, JSON,
   password hashes, artifacts, and representative content.
6. Start `web`, `workflow-worker`, and `memory-worker`.
7. Run the acceptance suite through the isolated gateway.
8. Simulate rollback: stop Python write intake, route traffic to legacy, and
   verify legacy writes reopen without consuming Python-only writes.
9. Store the signed rehearsal report with image and source commit identifiers.

## Production write freeze

1. Announce the freeze and disable new write traffic at the gateway.
2. Wait for in-flight legacy writes to finish.
3. Record the final SQLite high-water mark.
4. Create an immutable SQLite backup and a content-hashed workspace backup.
5. Verify backup hashes from a separate process.
6. Keep the original SQLite database and workspace tree untouched.

## Final migration and isolated acceptance

1. Export from the frozen sources with read-only/immutable SQLite flags.
2. Import into a clean or previously rehearsed PostgreSQL target.
3. Run reconciliation. Any unexplained mismatch is a stop condition.
4. Start the exact approved Python image digest.
5. Keep normal writes frozen. Allow only the isolated acceptance identity.
6. Verify login, ownership denial, Provider masking, Agent invocation, chat
   reconnect, Workflow replay/resume, project files, market, social, integration
   callbacks, memory degradation, and deletion fences.

## Decision gate

Approve Python authority only if:

- reconciliation has no unexplained mismatch;
- all critical acceptance journeys pass;
- queue age, lease expiry, database saturation, storage, WebSocket replay, and
  process-orphan metrics are within the declared gates;
- rollback remains executable.

If rejected, stop Python write intake, restore legacy routing, reopen legacy
writes, and retain Python databases and reports for diagnosis. Do not merge
Python-only writes into legacy during the gate.

If accepted, switch routing to Python and reopen writes once. Record the exact
timestamp, image digest, migration report, approvers, and first Python
high-water mark.

## Stabilization and rollback

During stabilization, page on any critical authorization, durability, storage,
memory-deletion, queue, or process-orphan regression. Rollback after Python
writes requires a separately approved reverse-data plan; never silently route
back to stale SQLite.

The legacy TypeScript runtime may be retired only after the declared
stabilization window and backup retention checks pass. Retirement is a separate
change and must not delete immutable migration evidence.

## Disaster recovery

1. Restore PostgreSQL to an isolated target and validate migrations/checksums.
2. Restore or reconnect object storage and verify referenced object hashes.
3. Start workers with write intake disabled; recover expired leases.
4. Reconcile DB references to object storage and memory embedding generations.
5. Run isolated acceptance, then reopen traffic through the normal gate.

## Evidence checklist

- source commit and container digests
- freeze and high-water-mark timestamps
- SQLite and workspace backup locations and hashes
- export/import/reconciliation reports
- acceptance results and dashboard snapshots
- decision and approver identities
- routing change timestamps
- rollback or stabilization incident record
