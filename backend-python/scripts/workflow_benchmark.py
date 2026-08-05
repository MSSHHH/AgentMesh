"""Workflow performance benchmark (layer 1): fixed task set, latency report.

Submits a fixed task set through the real platform API, waits for terminal
states (auto-approving approval interrupts so full runs complete), and
optionally enriches the report with per-node timings from PostgreSQL.

Usage:
  python scripts/workflow_benchmark.py \
      --team 84d5399757144ad98839e19c2e872489 \
      --tasks "你好;写一句 OK;写一篇 300 字技术短文" \
      --trials 3 \
      --database-url "postgresql://user:pass@localhost:5432/db" \
      --output report.md

Repeat runs produce comparable reports for before/after performance checks.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib import request as urlrequest


TERMINAL_STATUSES = {"succeeded", "failed", "cancelled"}


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int(round(pct / 100 * (len(ordered) - 1)))))
    return ordered[index]


def fmt_ms(value: float | None) -> str:
    if value is None:
        return "-"
    return f"{value:.0f} ms"


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=UTC)
    return stamp


def elapsed_ms(start: datetime | None, end: datetime | None) -> float | None:
    if start is None or end is None:
        return None
    return max(0.0, (end - start).total_seconds() * 1000)


class ApiClient:
    def __init__(self, base_url: str, token: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token

    def _request(self, method: str, path: str, data: dict | None = None) -> dict:
        body = json.dumps(data).encode() if data is not None else None
        request = urlrequest.Request(
            self.base_url + path,
            data=body,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Content-Type": "application/json",
            },
            method=method,
        )
        try:
            with urlrequest.urlopen(request, timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except urlrequest.HTTPError as error:
            detail = error.read().decode("utf-8", errors="replace")[:300]
            raise RuntimeError(
                f"HTTP {error.code} on {method} {path}: {detail}"
            ) from None
        return payload

    def execution(self, execution_id: str) -> dict:
        return self._request(
            "GET", f"/api/workflows/executions/{execution_id}"
        )["execution"]

    def submit(
        self,
        dsl: dict,
        task: str,
        team_id: str,
        *,
        project_id: str | None = None,
    ) -> str:
        payload: dict = {
            "workflowDsl": dsl,
            "task": task,
            "architectureId": team_id,
        }
        if project_id:
            payload["projectId"] = project_id
        execution = self._request(
            "POST",
            "/api/workflows/execute",
            payload,
        )["execution"]
        return execution["id"]

    def respond_interrupt(self, execution_id: str, interrupt_id: str) -> None:
        self._request(
            "POST",
            f"/api/workflows/executions/{execution_id}/interrupts/"
            f"{interrupt_id}/respond",
            {"approved": True, "comment": "benchmark auto-approve"},
        )

    def team_dsl(self, team_id: str) -> dict:
        architectures = self._request("GET", "/api/architectures")[
            "architectures"
        ]
        for architecture in architectures:
            if architecture["id"] == team_id:
                return architecture["workflowDsl"]
        raise RuntimeError(f"team not found: {team_id}")


def wait_terminal(
    client: ApiClient,
    execution_id: str,
    *,
    auto_approve: bool,
    poll_seconds: float,
    timeout_seconds: float,
) -> dict:
    deadline = time.monotonic() + timeout_seconds
    interrupted = 0
    while time.monotonic() < deadline:
        execution = client.execution(execution_id)
        status = execution["status"]
        pending = [
            item
            for item in execution.get("interrupts") or []
            if item["status"] == "pending"
        ]
        if pending and auto_approve:
            client.respond_interrupt(execution_id, pending[0]["id"])
            interrupted += 1
            continue
        if status in TERMINAL_STATUSES:
            return {"execution": execution, "interrupted": interrupted}
        time.sleep(poll_seconds)
    return {
        "execution": {"status": "timed-out", "id": execution_id},
        "interrupted": interrupted,
    }


def collect_database(
    database_url: str,
    execution_ids: list[str],
) -> tuple[dict[str, dict], dict[str, list[dict]]]:
    """Return (executions, activations) keyed by execution id."""

    import psycopg

    executions: dict[str, dict] = {}
    activations: dict[str, list[dict]] = {execution_id: [] for execution_id in execution_ids}
    with psycopg.connect(database_url) as connection:
        rows = connection.execute(
            """
            SELECT id, status, created_at, started_at, completed_at,
                   final_result
            FROM workflow_runtime.workflow_executions
            WHERE id = ANY(%s)
            """,
            (execution_ids,),
        ).fetchall()
        for row in rows:
            executions[row[0]] = {
                "status": row[1],
                "created_at": row[2],
                "started_at": row[3],
                "completed_at": row[4],
                "final_result": row[5],
            }
        rows = connection.execute(
            """
            SELECT execution_id, node_id, ordinal, status,
                   started_at, completed_at,
                   coalesce((output->'metrics'->>'durationMs')::float, 0)
            FROM workflow_runtime.workflow_activations
            WHERE execution_id = ANY(%s)
            ORDER BY execution_id, ordinal
            """,
            (execution_ids,),
        ).fetchall()
        for row in rows:
            activations.setdefault(row[0], []).append(
                {
                    "node_id": row[1],
                    "ordinal": row[2],
                    "status": row[3],
                    "started_at": row[4],
                    "completed_at": row[5],
                    "duration_ms": float(row[6] or 0),
                }
            )
    return executions, activations


def build_report(
    *,
    team_id: str,
    tasks: list[str],
    trials: int,
    runs: list[dict],
    db_executions: dict[str, dict],
    db_activations: dict[str, list[dict]],
) -> str:
    lines: list[str] = []
    lines.append("# Workflow 性能基准报告")
    lines.append("")
    lines.append(f"- 生成时间：{datetime.now(UTC).isoformat(timespec='seconds')}")
    lines.append(f"- 团队：`{team_id}`")
    lines.append(f"- 任务数：{len(tasks)}，每个任务试次：{trials}")
    lines.append("")

    # Per-task summary
    lines.append("## 任务汇总")
    lines.append("")
    lines.append("| 任务 | 试次 | 成功 | 成功率 | e2e p50 | e2e p95 | e2e p99 | 平均排队 |")
    lines.append("|---|---|---|---|---|---|---|---|")
    task_stats: dict[str, dict] = {}
    for run in runs:
        task = run["task"]
        stats = task_stats.setdefault(
            task,
            {
                "trials": 0,
                "success": 0,
                "e2e": [],
                "queue": [],
                "failures": [],
                "interrupted": 0,
            },
        )
        stats["trials"] += 1
        status = run["execution"]["status"]
        if status == "succeeded":
            stats["success"] += 1
        else:
            stats["failures"].append(f"{run['execution'].get('id')}:{status}")
        stats["interrupted"] += run["interrupted"]
        execution = run["execution"]
        created = parse_time(execution.get("createdAt"))
        started = parse_time(execution.get("startedAt"))
        completed = parse_time(execution.get("completedAt"))
        stats["e2e"].append(elapsed_ms(created, completed) or 0.0)
        stats["queue"].append(elapsed_ms(created, started) or 0.0)
    for task in tasks:
        stats = task_stats.get(task)
        if stats is None:
            continue
        success_rate = (
            stats["success"] / stats["trials"] if stats["trials"] else 0
        )
        lines.append(
            f"| {task[:36]} | {stats['trials']} | {stats['success']} | "
            f"{success_rate:.0%} | {fmt_ms(percentile(stats['e2e'], 50))} | "
            f"{fmt_ms(percentile(stats['e2e'], 95))} | "
            f"{fmt_ms(percentile(stats['e2e'], 99))} | "
            f"{fmt_ms(statistics.mean(stats['queue']) if stats['queue'] else None)} |"
        )
    lines.append("")

    # Node-level timings (database enriched)
    if db_activations:
        lines.append("## 节点耗时（按节点聚合）")
        lines.append("")
        lines.append("| 节点 | 运行次数 | 平均 | p50 | p95 | p99 |")
        lines.append("|---|---|---|---|---|---|")
        node_durations: dict[str, list[float]] = {}
        for activations in db_activations.values():
            for activation in activations:
                node_durations.setdefault(
                    activation["node_id"], []
                ).append(activation["duration_ms"])
        for node_id, durations in sorted(node_durations.items()):
            lines.append(
                f"| {node_id} | {len(durations)} | "
                f"{fmt_ms(statistics.mean(durations))} | "
                f"{fmt_ms(percentile(durations, 50))} | "
                f"{fmt_ms(percentile(durations, 95))} | "
                f"{fmt_ms(percentile(durations, 99))} |"
            )
        lines.append("")

    # Interrupt / failure notes
    total_interrupted = sum(run["interrupted"] for run in runs)
    failures = [
        failure
        for stats in task_stats.values()
        for failure in stats["failures"]
    ]
    lines.append("## 其他")
    lines.append("")
    lines.append(f"- 审批中断自动批准次数：{total_interrupted}")
    lines.append(
        f"- 失败/超时明细：{'；'.join(failures) if failures else '无'}"
    )
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--team", required=True, help="团队 (architecture) id")
    parser.add_argument(
        "--dsl-file",
        type=Path,
        help="固定 DSL JSON；缺省从团队配置读取",
    )
    parser.add_argument(
        "--tasks",
        help="分号分隔的任务列表，例如 '你好;写一句 OK'",
    )
    parser.add_argument(
        "--tasks-file",
        type=Path,
        help="JSON 数组文件（每项一个任务字符串）",
    )
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument(
        "--base-url", default="http://localhost:3002"
    )
    parser.add_argument("--token", default="")
    parser.add_argument("--token-file", type=Path, default=Path("/tmp/real_token.txt"))
    parser.add_argument("--database-url", default="", help="可选：PostgreSQL DSN")
    parser.add_argument("--output", type=Path, help="可选：写入 Markdown 报告")
    parser.add_argument("--poll-interval", type=float, default=3.0)
    parser.add_argument("--timeout", type=float, default=600.0)
    parser.add_argument(
        "--no-auto-approve",
        action="store_true",
        help="不自动批准审批中断（流程会停在审批节点）",
    )
    args = parser.parse_args()

    if args.trials < 1:
        parser.error("--trials must be at least 1")
    token = args.token or (
        args.token_file.read_text().strip()
        if args.token_file.exists()
        else ""
    )
    if not token:
        parser.error("missing auth token (--token or --token-file)")

    tasks: list[str] = []
    if args.tasks:
        tasks = [item.strip() for item in args.tasks.split(";") if item.strip()]
    elif args.tasks_file:
        tasks = [str(item) for item in json.loads(args.tasks_file.read_text())]
    if not tasks:
        parser.error("provide --tasks or --tasks-file")

    client = ApiClient(args.base_url, token)
    dsl = (
        json.loads(args.dsl_file.read_text())
        if args.dsl_file
        else client.team_dsl(args.team)
    )
    execution_ids: list[str] = []
    runs: list[dict] = []
    for task in tasks:
        for trial in range(1, args.trials + 1):
            print(
                f"[{trial}/{args.trials}] submitting: {task[:40]}",
                flush=True,
            )
            try:
                execution_id = client.submit(dsl, task, args.team)
            except Exception as error:
                runs.append(
                    {
                        "task": task,
                        "execution": {
                            "status": "submit-failed",
                            "id": "n/a",
                        },
                        "interrupted": 0,
                    }
                )
                print(f"  submit failed: {error}", flush=True)
                continue
            execution_ids.append(execution_id)
            result = wait_terminal(
                client,
                execution_id,
                auto_approve=not args.no_auto_approve,
                poll_seconds=args.poll_interval,
                timeout_seconds=args.timeout,
            )
            result["task"] = task
            runs.append(result)
            print(
                f"  -> {result['execution']['status']}"
                f" (interrupts approved: {result['interrupted']})",
                flush=True,
            )

    db_executions: dict[str, dict] = {}
    db_activations: dict[str, list[dict]] = {}
    if args.database_url:
        try:
            db_executions, db_activations = collect_database(
                args.database_url, execution_ids
            )
        except Exception as error:
            print(f"database enrichment failed: {error}", file=sys.stderr)

    report = build_report(
        team_id=args.team,
        tasks=tasks,
        trials=args.trials,
        runs=runs,
        db_executions=db_executions,
        db_activations=db_activations,
    )
    if args.output:
        args.output.write_text(report, encoding="utf-8")
        print(f"report written: {args.output}")
    else:
        print(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
