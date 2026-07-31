# Python Backend Observability

Start the optional local monitoring stack with:

```bash
docker compose -f docker-compose.python.yml --profile observability up
```

Prometheus scrapes the web, workflow-worker, and memory-worker roles. Grafana
provisions the `ShrimpCrab Python Backend` dashboard.

## Signals

| Signal | Purpose | Initial gate |
|---|---|---|
| HTTP 5xx rate | public/API regressions | less than 5% over 5 minutes |
| oldest queued job | worker capacity or dead worker | less than 30 seconds |
| expired leases | worker crash/recovery | zero outside recovery |
| process orphans | failed process-tree termination | zero |
| DB checked-out / pool size | connection saturation | less than 85% |
| event replay lag | slow/stuck subscribers | bounded by retention gate |
| memory degraded total | retrieval/provider failures | investigate repeated degradation |
| curation lag | extraction freshness | within product SLO |

Alerts are defined in `deploy/prometheus-alerts.yml`. Production must route
critical alerts to an owned on-call receiver; the repository intentionally does
not embed organization-specific notification credentials.

Logs and traces must never capture prompts, memory content, API keys, raw
Authorization headers, or Provider environment variables. Correlation IDs,
tenant-safe resource IDs, job kinds, error classes, and bounded timing data are
allowed.

## Incident triage

1. Confirm whether impact is web, workflow, memory, storage, or database.
2. Freeze only the affected write surface if consistency is at risk.
3. Inspect queue age, active/expired leases, worker health, and database pool.
4. For Agent failures, inspect redacted classification and orphan state.
5. For memory failures, primary chat/workflow completion should remain
   available in fail-open mode; verify curation jobs remain durable.
6. Record remediation and link it to the migration/cutover evidence.
