# Workflow evaluation

The evaluation is intentionally split into two gates:

1. Deterministic contract/integration tests prove branch routing, approval
   interrupts, retry/dead-letter behavior, checkpoint reconstruction, and
   resume idempotency.
2. Promptfoo runs black-box regression tasks.  Its exec provider returns the
   final answer plus durable event metadata; `workflow_trajectory.py` checks
   event order and OpenTelemetry trace correlation without using an LLM judge.

Run the local deterministic gate:

```bash
uv run pytest -q --no-cov \
  tests/contract/test_workflow_compiler.py \
  tests/contract/test_approval_node.py \
  tests/contract/test_adk_conformance.py \
  tests/unit/test_durability.py \
  tests/evaluation/test_workflow_trajectory.py
```

Run durable PostgreSQL/ADK tests (Docker required):

```bash
uv run pytest -q --no-cov --run-integration \
  tests/integration/test_workflow_interrupt.py
```

Run the Promptfoo layer from `backend-python/` after setting
`WORKFLOW_TOKEN`, `WORKFLOW_TEAM_ID`, and optionally `WORKFLOW_BASE_URL`:

```bash
npx promptfoo eval -c evaluation/promptfooconfig.yaml
```

The provider is deterministic at the workflow boundary.  Model quality
judging remains a separate ADK rubric evaluation in `scripts/workflow_eval_adk.py`.
