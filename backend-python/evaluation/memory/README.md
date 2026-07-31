# Project Memory paired evaluation

This suite compares the same synthetic Workflow snapshot with Project Memory
disabled and enabled. Each pair reuses the exact case snapshot revision, seed,
Workflow node order, model configuration, and sampling parameters.

The approved CI gate is `isolated-integration-v1`. It starts disposable
pgvector PostgreSQL, Memory HTTP, and Backend HTTP services and exercises the
production migrations, APIs, durable outbox, curator pipeline, hybrid
retrieval, token packing, Workflow executor and Agent runner. For every case,
Run A uses the real Projects/Workflow API, the Backend dispatcher delivers the
real outbox job to Memory, and the curator fetches the resulting Backend
sources. Run B then executes a real OFF/ON pair through the same Workflow and
provider edge. Extractor, embedding and Agent-provider edges are deterministic
fakes, so no external LLM or provider network is used.

All writes go to the temporary database and the isolated Backend's temporary
data directory. Each Project is removed through the normal Project DELETE API;
the report proves ten tenant tables are empty and another tenant's canary is
unchanged. The evaluator never uses the normal Backend data directory,
production database, production outbox or production metric registry.
The JSON includes the configured and actual mutation origins, actual isolated
Backend/Memory before-and-after snapshots, and observed internal request
counts. `configuredTargetMutationRouteCounters` means exactly “evaluator
mutation requests whose actual target identity matched a configured service
target”; it is structural routing evidence, not a claim to snapshot an
arbitrary production database.

## Local

From `project-memory-service`:

```bash
uv run pytest tests/unit/test_evaluation_metrics.py -q
uv run python evaluation/run.py \
  --platform-base-url http://localhost:3002 \
  --memory-base-url http://localhost:8010 \
  --trials 5 \
  --output evaluation/results/local-baseline.json
```

The runner writes both `local-baseline.json` and `local-baseline.md`. Generated
results are ignored by default; the approved run's raw JSON is force-added
alongside the reviewed summary at
`docs/ai-collaboration/evaluations/project-memory-baseline.md`.

Docker must be available for the default integration mode. For a fast metric
and report-format check that does not constitute the CI quality baseline:

```bash
uv run python evaluation/run.py \
  --mode recorded \
  --trials 1 \
  --output evaluation/results/recorded-check.json
```

## CI

Use the frozen lockfile and upload both reports even when a gate fails:

```bash
cd project-memory-service
uv sync --frozen --dev
uv run pytest tests/unit/test_evaluation_metrics.py -q
uv run python evaluation/run.py \
  --platform-base-url http://localhost:3002 \
  --memory-base-url http://localhost:8010 \
  --trials 5 \
  --output evaluation/results/ci-baseline.json
```

Exit codes are stable: `0` means every gate and deterministic assertion passed,
`1` means at least one quality gate or case assertion failed, and `2` means the
dataset or CLI configuration was invalid. Reports are written before exit code
`1` so CI can retain failure evidence.

## Gates and samples

The JSON report carries the exact numerator, denominator, confidence-eligible
sample count, and zero-case rule for every metric:

- Recall@5 ≥ 0.80
- incorrect memory injection rate ≤ 0.02
- active-version source coverage = 1.00
- cross-user or cross-Project leakage = 0
- duplicate versions from duplicate delivery = 0
- real Memory Search HTTP wall-clock nearest-rank P95 ≤ 500 ms
- background-context token reduction ≥ 0.50

Repeated deterministic trials demonstrate pair reproducibility; they are not
represented as independent model samples. Token reduction compares the
tiktoken count of the authoritative Run A Agent project summary fetched
through the real Backend `SourceClient` HTTP boundary with the Memory service's
actual `metadata.packedTokenCount`. Summaries are content-hash deduplicated;
start/end orchestration artifacts and the execution episode are not counted as
project background. Both sides use the Run B target model's
`gpt-4o-mini`/`o200k_base` tokenizer. Per-pair source counts, component token
counts, context hash, target model, and tokenizer encoding make that comparison
auditable. P95 is sampled from the enabled Workflow node's real
Backend-to-Memory HTTP timing, not from an in-process search call.

The report records the dataset hash, runner-source hash, commit SHA and
dirty-worktree flag. A baseline is eligible only when the tree is clean,
integration and all Platform checks ran, every gate/scenario passed, isolation
was proved, and every configured-target mutation-route counter is zero.
Recorded and skipped-Platform runs are always ineligible.

Evaluation control is private even though `memoryMode: "enabled"` remains a
normal public option. OFF/ON evaluation calls require a loopback-only HMAC
marker bound to the user, Project, mode, task hash, Workflow DSL hash, baseline
audit, expiry and one-use nonce. A forged, expired, replayed, or non-loopback
marker is rejected; a normal explicit-enabled execution keeps its ordinary
outbox and metric behavior.

## Dataset safety and negative cases

Fixtures are versioned JSON under `evaluation/cases`. They contain only
synthetic users, Projects, sources, outputs, and canaries. Loading fails closed
for secret-like values, credential-bearing fields, email addresses, and
phone-like personal data.

Every case declares expected topics, expected source types, forbidden memory
IDs, expected output text, and forbidden output text. Negative coverage
includes superseded memory, disputed memory, an unrelated failure episode,
cross-user and cross-Project canaries, and a low-authority prompt-injection
candidate. To add a case, copy an existing v1 fixture, use synthetic identifiers
only, and run the focused test plus the five-trial suite.

Fault tests inject bad behavior at operational boundaries: selector miss and
wrong-result responses at the retrieval decorator, a real cross-tenant
delegate result, deleted source links, a real duplicate version row, real
search delay, and a packer audit with no reduction. Each test requires its
target gate to turn red while the other gates stay green. Source-link deletion
has an explicitly documented intrinsic coupling: removing the only grounding
can also remove retrievability and packed tokens, so recall and token reduction
may turn red with source coverage.
