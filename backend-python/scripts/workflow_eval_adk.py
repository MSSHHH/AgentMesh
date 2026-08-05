"""ADK 2.0 Rubric-based quality evaluation for workflow outputs.

Runs a fixed evaluation set through the real workflow, then scores each
final output with ADK 2.0's `RubricBasedFinalResponseQualityV1Evaluator`
using an OpenAI-compatible judge model (DeepSeek by default via LiteLLM).

Evaluation set format (JSON):
{
  "version": "1",
  "team": "<architecture id>",
  "cases": [
    {
      "id": "greeting",
      "task": "你好",
      "rubrics": [
        {"id": "user_facing", "text": "回复是直接面向用户的最终答复，而不是 Agent 之间的内部对话或确认语。"}
      ]
    }
  ]
}

Usage:
  DEEPSEEK_API_KEY=sk-... python scripts/workflow_eval_adk.py \
      --eval-file eval_set.json \
      --trials 1 \
      --output eval_report.md
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import statistics
import sys
import warnings
from datetime import UTC, datetime
from pathlib import Path

from google.adk.evaluation.eval_case import Invocation
from google.adk.evaluation.eval_metrics import (
    EvalMetric,
    JudgeModelOptions,
    RubricsBasedCriterion,
)
from google.adk.evaluation.eval_rubrics import Rubric, RubricContent
from google.adk.evaluation.rubric_based_final_response_quality_v1 import (
    RubricBasedFinalResponseQualityV1Evaluator,
)
from google.genai import types as genai_types

try:
    from workflow_benchmark import ApiClient, wait_terminal
except ImportError:  # pragma: no cover - running as a module
    from scripts.workflow_benchmark import ApiClient, wait_terminal


def load_eval_set(path: Path) -> dict:
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict) or not isinstance(
        document.get("cases"), list
    ):
        raise ValueError("eval set must contain a cases array")
    for case in document["cases"]:
        if not case.get("id") or not case.get("task"):
            raise ValueError("each case requires id and task")
        if not isinstance(case.get("rubrics"), list) or not case["rubrics"]:
            raise ValueError(f"case {case['id']} requires at least one rubric")
        if not isinstance(case.get("assertions"), (list, type(None))):
            raise ValueError(f"case {case['id']} assertions must be a list")
    return document


def check_assertions(case: dict, text: str) -> tuple[bool, list[dict]]:
    """确定性断言层（τ-bench 式客观核对）：对最终输出做字符串/正则检查，
    不依赖 LLM judge。断言全过才算用例通过。"""

    details: list[dict] = []
    for assertion in case.get("assertions") or []:
        kind = str(assertion.get("type") or "contains")
        value = str(assertion.get("value") or "")
        if kind == "contains":
            ok = value in text
        elif kind == "not_contains":
            ok = value not in text
        elif kind == "regex":
            ok = bool(re.search(value, text, re.DOTALL))
        else:
            ok = False
        details.append(
            {"type": kind, "value": value, "passed": ok}
        )
    return all(item["passed"] for item in details), details


async def score_case(
    case: dict,
    outputs: list[dict],
    *,
    judge_model: str,
) -> dict:
    rubrics = [
        Rubric(
            rubric_id=str(item["id"]),
            rubric_content=RubricContent(text_property=str(item["text"])),
        )
        for item in case["rubrics"]
    ]
    invocations = [
        Invocation(
            invocation_id=f"{case['id']}-{index + 1}",
            user_content=genai_types.Content(
                parts=[genai_types.Part(text=case["task"])]
            ),
            final_response=genai_types.Content(
                parts=[genai_types.Part(text=output["final_output"])]
            ),
        )
        for index, output in enumerate(outputs)
    ]
    metric = EvalMetric(
        metric_name="rubric_based_final_response_quality_v1",
        threshold=0.5,
        criterion=RubricsBasedCriterion(
            threshold=0.5,
            judge_model_options=JudgeModelOptions(judge_model=judge_model),
            rubrics=rubrics,
        ),
    )
    evaluator = RubricBasedFinalResponseQualityV1Evaluator(metric)
    result = await evaluator.evaluate_invocations(invocations)
    per_case: list[dict] = []
    for index, per in enumerate(result.per_invocation_results):
        per_case.append(
            {
                "trial": index + 1,
                "score": per.score,
                "status": per.eval_status.name,
                "rubrics": [
                    {
                        "id": score.rubric_id,
                        "score": score.score,
                    }
                    for score in (per.rubric_scores or [])
                ],
            }
        )
    return {
        "case_id": case["id"],
        "scores": per_case,
        "overall_score": result.overall_score,
        "overall_status": result.overall_eval_status.name,
    }


def build_report(
    *,
    eval_set: dict,
    cases_result: list[dict],
    run_outputs: dict[str, list[dict]],
) -> str:
    lines: list[str] = []
    lines.append("# Workflow 质量评测报告（ADK Rubric）")
    lines.append("")
    lines.append(f"- 生成时间：{datetime.now(UTC).isoformat(timespec='seconds')}")
    lines.append(f"- 团队：`{eval_set.get('team', '-')}`")
    lines.append(f"- 用例数：{len(cases_result)}")
    lines.append("")
    lines.append("## 汇总")
    lines.append("")
    lines.append("| 用例 | 断言 | Judge | 状态 |")
    lines.append("|---|---|---|---|")
    all_scores: list[float] = []
    passed = 0
    for case_result in cases_result:
        scores = [
            item["score"]
            for item in case_result["scores"]
            if item["score"] is not None
        ]
        all_scores.extend(scores)
        final_status = case_result.get("final_status", "skipped")
        if final_status == "PASSED":
            passed += 1
        assertions = case_result.get("assertions") or {}
        assertion_label = (
            f"{'✓' if assertions.get('passed') else '✗'}"
            if assertions.get("active")
            else "-"
        )
        lines.append(
            f"| {case_result['case_id']} | {assertion_label} | "
            f"{(statistics.mean(scores) if scores else 0):.2f} | "
            f"{final_status} |"
        )
    lines.append("")
    lines.append(
        f"**总体通过率**：{passed}/{len(cases_result)} "
        f"（{(passed / len(cases_result)):.0%}）"
    )
    lines.append("")

    lines.append("## 逐条明细")
    lines.append("")
    for case in eval_set["cases"]:
        case_result = next(
            (item for item in cases_result if item["case_id"] == case["id"]),
            None,
        )
        lines.append(f"### {case['id']}")
        lines.append("")
        lines.append(f"任务：{case['task']}")
        lines.append("")
        case_result = case_result or {}
        assertions = case_result.get("assertions") or {}
        if assertions.get("active"):
            lines.append(
                f"**确定性断言**："
                f"{'全部通过 ✅' if assertions.get('passed') else '存在失败 ❌'}"
            )
            for item in assertions.get("details") or []:
                mark = "✓" if item.get("passed") else "✗"
                lines.append(
                    f"- {mark} {item.get('type')}: `{item.get('value')}`"
                )
            lines.append("")
        for trial_result in (case_result or {}).get("scores", []):
            trial_index = trial_result["trial"]
            output = run_outputs.get(case["id"], [{}])[
                trial_index - 1
            ].get("final_output", "")
            lines.append(
                f"**试次 {trial_index}** — Judge 得分 "
                f"{trial_result['score']}（{trial_result['status']}）"
            )
            rubric_text = "；".join(
                f"{item['id']}={item['score']}"
                for item in trial_result["rubrics"]
            )
            lines.append(f"- Rubric：{rubric_text}")
            lines.append(f"- 输出摘录：{output[:220]}")
            lines.append("")
    return "\n".join(lines)


async def run() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--eval-file", type=Path, required=True)
    parser.add_argument(
        "--dsl-file",
        type=Path,
        help="固定 DSL JSON；缺省从团队配置读取",
    )
    parser.add_argument(
        "--dsl-files",
        type=Path,
        help="DSL 映射 JSON：{case_dsl_name: dsl_path}，case 按 dsl 字段选择",
    )
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--base-url", default="http://localhost:3002")
    parser.add_argument("--token", default="")
    parser.add_argument("--token-file", type=Path, default=Path("/tmp/real_token.txt"))
    parser.add_argument("--api-key", default="", help="judge LLM API key (default DEEPSEEK_API_KEY)")
    parser.add_argument("--judge-model", default="deepseek/deepseek-chat")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--poll-interval", type=float, default=3.0)
    parser.add_argument("--timeout", type=float, default=600.0)
    parser.add_argument("--no-auto-approve", action="store_true")
    args = parser.parse_args()

    if args.trials < 1:
        parser.error("--trials must be at least 1")
    api_key = (
        args.api_key
        or os.getenv("DEEPSEEK_API_KEY", "")
        or os.getenv("EVAL_JUDGE_API_KEY", "")
    )
    if not api_key:
        parser.error("missing judge API key (DEEPSEEK_API_KEY or --api-key)")
    os.environ.setdefault("DEEPSEEK_API_KEY", api_key)
    token = args.token or (
        args.token_file.read_text().strip()
        if args.token_file.exists()
        else ""
    )
    if not token:
        parser.error("missing auth token (--token or --token-file)")

    eval_set = load_eval_set(args.eval_file)
    team_id = str(eval_set.get("team") or "")
    if not team_id:
        parser.error("eval set requires a team id")
    client = ApiClient(args.base_url, token)
    dsls: dict[str, dict] = {}
    if args.dsl_files:
        mapping = json.loads(args.dsl_files.read_text(encoding="utf-8"))
        for name, path in mapping.items():
            dsls[str(name)] = json.loads(Path(path).read_text(encoding="utf-8"))
    default_dsl = (
        json.loads(args.dsl_file.read_text(encoding="utf-8"))
        if args.dsl_file
        else client.team_dsl(team_id)
    )
    dsls.setdefault("default", default_dsl)

    run_outputs: dict[str, list[dict]] = {}
    for case in eval_set["cases"]:
        outputs: list[dict] = []
        for trial in range(1, args.trials + 1):
            print(
                f"[{trial}/{args.trials}] running case {case['id']}: "
                f"{case['task'][:40]}",
                flush=True,
            )
            try:
                dsl = dsls.get(str(case.get("dsl") or "default"), default_dsl)
                execution_id = client.submit(
                    dsl,
                    case["task"],
                    team_id,
                    project_id=eval_set.get("projectId"),
                )
            except Exception as error:
                outputs.append(
                    {"final_output": "", "execution_id": "n/a"}
                )
                print(f"  submit failed: {error}", flush=True)
                continue
            result = wait_terminal(
                client,
                execution_id,
                auto_approve=not args.no_auto_approve,
                poll_seconds=args.poll_interval,
                timeout_seconds=args.timeout,
            )
            final_output = str(
                result["execution"].get("finalOutput") or ""
            )
            outputs.append(
                {
                    "final_output": final_output,
                    "execution_id": execution_id,
                    "status": result["execution"]["status"],
                }
            )
            print(
                f"  -> {result['execution']['status']} "
                f"(output {len(final_output)} chars)",
                flush=True,
            )
        run_outputs[case["id"]] = outputs

    warnings.filterwarnings("ignore")
    cases_result: list[dict] = []
    for case in eval_set["cases"]:
        outputs = run_outputs[case["id"]]
        if not any(item["final_output"] for item in outputs):
            cases_result.append(
                {
                    "case_id": case["id"],
                    "scores": [
                        {"trial": index + 1, "score": None, "status": "skipped", "rubrics": []}
                        for index in range(len(outputs))
                    ],
                    "overall_score": 0.0,
                    "overall_status": "skipped",
                    "assertions": {
                        "active": False,
                        "passed": False,
                        "details": [],
                    },
                    "final_status": "skipped",
                }
            )
            continue
        # 1) 确定性断言层（τ-bench 式客观核对）：数据正确性不依赖 LLM judge
        assertion_passed, assertion_details = check_assertions(
            case, outputs[0].get("final_output", "")
        )
        assertions_active = bool(case.get("assertions"))
        # 2) LLM judge：仅评估开放性维度（用户导向、格式、不误触发）
        judge_result = await score_case(
            case,
            outputs,
            judge_model=args.judge_model,
        )
        if assertions_active:
            final_status = "PASSED" if assertion_passed else "FAILED"
        else:
            final_status = judge_result["overall_status"]
        judge_result.update(
            {
                "assertions": {
                    "active": assertions_active,
                    "passed": assertion_passed,
                    "details": assertion_details,
                },
                "final_status": final_status,
            }
        )
        cases_result.append(judge_result)
        print(
            f"case {case['id']} -> {final_status} "
            f"(assert={assertion_passed if assertions_active else '-'} "
            f"judge={judge_result['overall_score']:.2f})",
            flush=True,
        )

    report = build_report(
        eval_set=eval_set,
        cases_result=cases_result,
        run_outputs=run_outputs,
    )
    if args.output:
        args.output.write_text(report, encoding="utf-8")
        print(f"report written: {args.output}")
    else:
        print(report)
    return 0


def main() -> int:
    return asyncio.run(run())


if __name__ == "__main__":
    raise SystemExit(main())
