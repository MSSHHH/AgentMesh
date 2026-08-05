"""Promptfoo exec provider for black-box Workflow regression checks.

The provider returns both the user-facing answer and bounded execution
metadata.  Promptfoo handles the output-quality assertions while
``workflow_trajectory`` performs deterministic event/trace assertions.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

try:
    from scripts.workflow_benchmark import ApiClient, wait_terminal

    from evaluation.workflow_trajectory import assert_trajectory
except ModuleNotFoundError:  # direct execution from evaluation/
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from scripts.workflow_benchmark import ApiClient, wait_terminal

    from evaluation.workflow_trajectory import assert_trajectory


def main() -> int:
    raw = sys.stdin.read().strip()
    if not raw and len(sys.argv) > 1:
        raw = sys.argv[1]
    request = json.loads(raw) if raw.startswith("{") else {"task": raw}
    task = str(request.get("task") or "").strip()
    if not task:
        raise SystemExit("Promptfoo request requires task")
    base_url = os.environ.get("WORKFLOW_BASE_URL", "http://localhost:3002")
    token = os.environ.get("WORKFLOW_TOKEN", "")
    team_id = os.environ.get("WORKFLOW_TEAM_ID", "")
    dsl_file = os.environ.get("WORKFLOW_DSL_FILE", "")
    if not token or not team_id:
        raise SystemExit("WORKFLOW_TOKEN and WORKFLOW_TEAM_ID are required")

    client = ApiClient(base_url, token)
    if dsl_file:
        dsl_path = Path(dsl_file)
        if not dsl_path.is_absolute():
            candidates = (
                Path.cwd() / dsl_path,
                Path(__file__).resolve().parent / dsl_path,
                Path(__file__).resolve().parent.parent / dsl_path,
            )
            dsl_path = next(
                (candidate for candidate in candidates if candidate.exists()),
                dsl_path,
            )
        dsl = json.loads(dsl_path.read_text(encoding="utf-8"))
    else:
        dsl = client.team_dsl(team_id)
    execution_id = client.submit(dsl, task, team_id)
    result = wait_terminal(
        client,
        execution_id,
        auto_approve=True,
        poll_seconds=1.0,
        timeout_seconds=float(os.environ.get("WORKFLOW_TIMEOUT", "180")),
    )
    execution = result["execution"]
    trajectory = assert_trajectory(
        execution.get("events") or [],
        required_types=("execution.succeeded",),
        require_trace_context=os.environ.get("WORKFLOW_REQUIRE_TRACE", "1") == "1",
    )
    payload = {
        "finalOutput": execution.get("finalOutput") or "",
        "status": execution.get("status"),
        "executionId": execution.get("id") or execution_id,
        "interrupts": result.get("interrupted", 0),
        "trajectory": trajectory.as_dict(),
    }
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
