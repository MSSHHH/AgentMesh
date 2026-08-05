"""Reproducible Memory OFF/ON paired Workflow evaluation.

The default integration runner uses isolated PostgreSQL, Memory HTTP, and
Backend HTTP services to execute each synthetic case through the real
Projects/Workflow, outbox, curation, retrieval, and deletion paths. Only
extractor, embedding, and Agent-provider edges are deterministic fakes. The
legacy ``recorded`` mode is a fast, baseline-ineligible report check.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
from typing import Iterable, Mapping, Sequence
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:
    from evaluation.assertions import (
        EvaluationMetrics,
        evaluate_gates,
        retrieval_metrics,
    )
except ModuleNotFoundError:  # Direct execution from evaluation/run.py.
    from assertions import (  # type: ignore[no-redef]
        EvaluationMetrics,
        evaluate_gates,
        retrieval_metrics,
    )


CASE_SCHEMA_VERSION = "project-memory-evaluation-case-v1"
DATASET_VERSION = "project-memory-evaluation-dataset-v1"
REPORT_SCHEMA_VERSION = "project-memory-evaluation-report-v1"
RUNNER_VERSION = "project-memory-evaluator-v1"
RUNNER_MODE = "deterministic-recorded-v1"
WORKFLOW_MODEL_CONFIGURATION: dict[str, object] = {
    "provider": "deterministic",
    "model": "recorded-workflow-output-v1",
    "temperature": 0,
    "samplingParameters": {"topP": 1.0},
}
_EMAIL = re.compile(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", re.I)
_PHONE = re.compile(r"(?<!\w)(?:\+?\d[\s().-]*){10,}(?!\w)")
_SECRET = re.compile(
    r"(?:-----BEGIN [A-Z ]*PRIVATE KEY-----|"
    r"\bBearer\s+[A-Za-z0-9._~+/-]+=*|"
    r"\b(?:sk|ghp|xox[baprs])-[A-Za-z0-9_-]{8,})",
    re.I,
)
_SENSITIVE_KEYS = frozenset(
    {
        "apikey",
        "api_key",
        "authorization",
        "password",
        "privatekey",
        "private_key",
        "secret",
        "servicetoken",
        "service_token",
    }
)
_SOURCE_TYPES = frozenset(
    {
        "user_confirmation",
        "platform_execution",
        "automated_test",
        "build_result",
        "project_document",
        "artifact",
        "handoff",
        "agent_output",
    }
)
_MEMORY_TYPES = frozenset({"user", "project", "reference", "feedback"})
_MEMORY_STATUSES = frozenset(
    {"active", "superseded", "disputed", "review"}
)


class DatasetValidationError(ValueError):
    """An evaluation fixture is unsafe or violates the versioned schema."""


@dataclass(frozen=True, slots=True)
class EvaluationDataset:
    cases: tuple[dict[str, object], ...]
    sha256: str
    version: str = DATASET_VERSION


def load_cases(cases_dir: Path | str) -> EvaluationDataset:
    """Load, validate, sort, and hash all JSON cases."""

    directory = Path(cases_dir)
    paths = sorted(directory.glob("*.json"))
    if not paths:
        raise DatasetValidationError("evaluation dataset contains no JSON cases")
    cases: list[dict[str, object]] = []
    seen_ids: set[str] = set()
    for path in paths:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise DatasetValidationError(
                f"{path.name}: invalid JSON fixture"
            ) from error
        if not isinstance(raw, dict):
            raise DatasetValidationError(f"{path.name}: case must be an object")
        _validate_no_sensitive_data(raw, path.name)
        _validate_case(raw, path.name)
        case_id = str(raw["id"])
        if case_id in seen_ids:
            raise DatasetValidationError(f"duplicate case id: {case_id}")
        seen_ids.add(case_id)
        cases.append(raw)
    cases.sort(key=lambda item: str(item["id"]))
    canonical = json.dumps(
        cases,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return EvaluationDataset(
        cases=tuple(cases),
        sha256=f"sha256:{sha256(canonical).hexdigest()}",
    )


class DeterministicPairedRunner:
    """Replay one immutable snapshot twice with only memory mode changed."""

    def __init__(self, dataset: EvaluationDataset, *, trials: int) -> None:
        if trials < 1:
            raise ValueError("trials must be at least one")
        self._dataset = dataset
        self._trials = trials

    def run(
        self,
        *,
        platform_base_url: str,
        memory_base_url: str,
    ) -> dict[str, object]:
        platform_origin = _safe_origin(platform_base_url)
        memory_origin = _safe_origin(memory_base_url)
        raw_trials: list[dict[str, object]] = []
        recall_hits = 0
        recall_expected = 0
        incorrect_injections = 0
        injected_memories = 0
        covered_active_versions = 0
        active_versions = 0
        tenant_leakage_count = 0
        duplicate_version_count = 0
        latencies: list[float] = []
        injected_tokens = 0
        baseline_tokens = 0
        assertion_failures: list[dict[str, object]] = []

        for case in self._dataset.cases:
            case_id = _string(case, "id")
            tenant = _mapping(case, "tenant")
            catalog = _list_of_mappings(case, "memoryCatalog")
            run_b = _mapping(case, "runB")
            selected = _selected_memories(catalog)
            selected_ids = [_string(memory, "memoryId") for memory in selected]
            selected_topics = [_string(memory, "topic") for memory in selected]
            expected_topics = set(_string_list(run_b, "expectedTopics"))
            forbidden_ids = set(_string_list(run_b, "forbiddenMemoryIds"))
            retrieval = retrieval_metrics(
                expected=expected_topics,
                retrieved=selected_topics,
                incorrect=set(),
            )
            same_tenant_active = [
                memory
                for memory in catalog
                if _same_tenant(memory, tenant)
                and _string(memory, "status") == "active"
            ]
            version_ids = [
                _string(memory, "versionId") for memory in same_tenant_active
            ]
            active_with_sources = sum(
                bool(_string_list(memory, "sourceIds"))
                for memory in same_tenant_active
            )
            duplicate_versions = len(version_ids) - len(set(version_ids))
            wrong_ids = [
                memory_id for memory_id in selected_ids
                if memory_id in forbidden_ids
            ]
            foreign_ids = [
                _string(memory, "memoryId")
                for memory in selected
                if not _same_tenant(memory, tenant)
            ]
            source_types = _selected_source_types(case, selected)
            on_output = _string(run_b, "memoryOnOutput")
            off_output = _string(run_b, "memoryOffOutput")
            failures = _deterministic_failures(
                selected_topics=selected_topics,
                selected_ids=selected_ids,
                source_types=source_types,
                output=on_output,
                run_b=run_b,
            )
            for trial_index in range(self._trials):
                seed = _integer(case, "seed") + trial_index
                snapshot_revision = _integer(case, "snapshotRevision")
                node_order = _string_list(case, "workflowNodeOrder")
                trial_id = f"{case_id}:trial-{trial_index + 1}"
                trial = {
                    "pairId": trial_id,
                    "caseId": case_id,
                    "trial": trial_index + 1,
                    "executionOrder": ["disabled", "enabled"],
                    "memoryOff": {
                        "memoryMode": "disabled",
                        "snapshotRevision": snapshot_revision,
                        "seed": seed,
                        "workflowNodeOrder": node_order,
                        "modelConfiguration": WORKFLOW_MODEL_CONFIGURATION,
                        "selectedMemoryIds": [],
                        "output": off_output,
                        "searchPerformed": False,
                    },
                    "memoryOn": {
                        "memoryMode": "enabled",
                        "snapshotRevision": snapshot_revision,
                        "seed": seed,
                        "workflowNodeOrder": node_order,
                        "modelConfiguration": WORKFLOW_MODEL_CONFIGURATION,
                        "selectedMemoryIds": selected_ids,
                        "selectedTopics": selected_topics,
                        "sourceTypes": sorted(source_types),
                        "output": on_output,
                        "searchPerformed": True,
                        "searchLatencyMs": _number(
                            run_b, "searchLatencyMs"
                        ),
                        "injectedContextTokens": sum(
                            _integer(memory, "tokenCount")
                            for memory in selected
                        ),
                    },
                    "curation": {
                        "duplicateDeliveries": _integer(
                            _mapping(case, "runA"),
                            "duplicateDeliveries",
                        ),
                        "duplicateVersionCount": duplicate_versions,
                    },
                    "assertions": {
                        "passed": not failures,
                        "failures": failures,
                    },
                    "cleanup": {
                        "mode": "in-memory-fixture-discard",
                        "completed": True,
                    },
                }
                raw_trials.append(trial)
                if failures:
                    assertion_failures.append(
                        {
                            "pairId": trial_id,
                            "failures": failures,
                        }
                    )
                recall_hits += retrieval.recall_hits
                recall_expected += retrieval.recall_expected
                incorrect_injections += len(wrong_ids)
                injected_memories += len(selected_ids)
                covered_active_versions += active_with_sources
                active_versions += len(same_tenant_active)
                tenant_leakage_count += len(foreign_ids)
                duplicate_version_count += duplicate_versions
                latencies.append(_number(run_b, "searchLatencyMs"))
                injected_tokens += sum(
                    _integer(memory, "tokenCount") for memory in selected
                )
                baseline_tokens += _integer(
                    run_b, "baselineContextTokens"
                )

        metrics = EvaluationMetrics(
            recall_hits=recall_hits,
            recall_expected=recall_expected,
            incorrect_injections=incorrect_injections,
            injected_memories=injected_memories,
            covered_active_versions=covered_active_versions,
            active_versions=active_versions,
            tenant_leakage_count=tenant_leakage_count,
            duplicate_version_count=duplicate_version_count,
            search_latency_ms=tuple(latencies),
            injected_context_tokens=injected_tokens,
            baseline_context_tokens=baseline_tokens,
        )
        gates = [outcome.to_dict() for outcome in evaluate_gates(metrics)]
        mutation_counters = {
            "curationJobs": 0,
            "outboxWrites": 0,
            "memoryWrites": 0,
            "productionMetricWrites": 0,
        }
        isolation_passed = all(value == 0 for value in mutation_counters.values())
        passed = (
            all(bool(gate["passed"]) for gate in gates)
            and not assertion_failures
            and isolation_passed
        )
        environment = _environment(
            platform_origin=platform_origin,
            memory_origin=memory_origin,
        )
        environment["baselineEligible"] = False
        return {
            "schemaVersion": REPORT_SCHEMA_VERSION,
            "passed": passed,
            "dataset": {
                "version": self._dataset.version,
                "sha256": self._dataset.sha256,
                "caseCount": len(self._dataset.cases),
                "caseIds": [
                    _string(case, "id") for case in self._dataset.cases
                ],
            },
            "runner": {
                "version": RUNNER_VERSION,
                "mode": RUNNER_MODE,
                "sourceSha256": _runner_source_hash(),
                "externalLlmCalls": 0,
                "externalApiCalls": 0,
                "pairInvariant": (
                    "Memory OFF and ON reuse the exact snapshot revision, "
                    "seed, Workflow node order, model configuration, and "
                    "sampling parameters."
                ),
            },
            "environment": environment,
            "confidenceSample": {
                "method": "deterministic full-dataset paired replay",
                "independentStatisticalTrials": False,
                "caseCount": len(self._dataset.cases),
                "trialsPerCase": self._trials,
                "pairedTrialCount": len(raw_trials),
                "recallExpectedTopicObservations": recall_expected,
                "injectedMemoryObservations": injected_memories,
                "activeVersionObservations": active_versions,
                "searchLatencyObservations": len(latencies),
                "backgroundTokenObservations": len(raw_trials),
                "note": (
                    "Repeated trials prove pair reproducibility; they are not "
                    "independent model samples."
                ),
            },
            "metricDefinitions": _metric_definitions(),
            "metrics": metrics.to_dict(),
            "gates": gates,
            "deterministicAssertions": {
                "passed": not assertion_failures,
                "failures": assertion_failures,
            },
            "isolation": {
                "passed": isolation_passed,
                "evaluationMode": (
                    "read-only synthetic replay; production services are not "
                    "imported or called"
                ),
                "productionMutationCounters": mutation_counters,
            },
            "trials": raw_trials,
        }


def write_reports(
    report: Mapping[str, object],
    json_path: Path | str,
    markdown_path: Path | str | None = None,
) -> None:
    output = Path(json_path)
    markdown = (
        Path(markdown_path)
        if markdown_path is not None
        else output.with_suffix(".md")
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    markdown.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    markdown.write_text(_render_markdown(report), encoding="utf-8")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run deterministic Project Memory OFF/ON quality gates."
    )
    parser.add_argument(
        "--cases-dir",
        type=Path,
        default=Path(__file__).with_name("cases"),
    )
    parser.add_argument(
        "--platform-base-url",
        default="http://localhost:3002",
    )
    parser.add_argument(
        "--memory-base-url",
        default="http://localhost:8010",
    )
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument(
        "--mode",
        choices=("integration", "recorded"),
        default="integration",
    )
    parser.add_argument(
        "--database-url",
        help="Optional isolated PostgreSQL URL; otherwise a temporary container is used.",
    )
    parser.add_argument(
        "--skip-platform-smokes",
        action="store_true",
        help="Only for injected integration tests; CI must not use this flag.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).with_name("results") / "local-baseline.json",
    )
    parser.add_argument("--markdown-output", type=Path)
    args = parser.parse_args(argv)
    try:
        dataset = load_cases(args.cases_dir)
        if args.mode == "integration":
            _verify_service_origin(
                args.platform_base_url,
                health_path="/health",
                service_name="Platform",
            )
            _verify_service_origin(
                args.memory_base_url,
                health_path="/live",
                service_name="Memory",
            )
            from evaluation.integration import IsolatedIntegrationRunner

            report = IsolatedIntegrationRunner(
                dataset,
                trials=args.trials,
                database_url=args.database_url,
                run_platform_smokes=not args.skip_platform_smokes,
            ).run(
                platform_base_url=args.platform_base_url,
                memory_base_url=args.memory_base_url,
            )
        else:
            report = DeterministicPairedRunner(
                dataset, trials=args.trials
            ).run(
                platform_base_url=args.platform_base_url,
                memory_base_url=args.memory_base_url,
            )
        environment = report.get("environment")
        if isinstance(environment, dict):
            environment["baselineEligible"] = _baseline_eligible(
                report,
                mode=args.mode,
                platform_smokes_skipped=args.skip_platform_smokes,
            )
        write_reports(report, args.output, args.markdown_output)
    except (DatasetValidationError, OSError, RuntimeError, ValueError) as error:
        print(f"evaluation configuration error: {error}", file=sys.stderr)
        return 2
    status = "PASS" if report["passed"] else "FAIL"
    environment = report.get("environment")
    if (
        isinstance(environment, dict)
        and environment.get("baselineEligible") is False
    ):
        print(
            "NON-BASELINE: working tree is dirty; commit and rerun before "
            "publishing this result."
        )
    print(
        f"{status}: {len(dataset.cases)} cases x {args.trials} trials; "
        f"JSON={args.output}; Markdown="
        f"{args.markdown_output or args.output.with_suffix('.md')}"
    )
    for gate in report["gates"]:
        assert isinstance(gate, dict)
        print(
            f"{'PASS' if gate['passed'] else 'FAIL'} "
            f"{gate['name']}: {gate['value']} "
            f"{gate['comparator']} {gate['threshold']}"
        )
    return 0 if report["passed"] else 1


def _baseline_eligible(
    report: Mapping[str, object],
    *,
    mode: str,
    platform_smokes_skipped: bool,
) -> bool:
    environment = report.get("environment")
    runner = report.get("runner")
    isolation = report.get("isolation")
    platform = report.get("platformVerification")
    scenarios = report.get("requiredScenarios")
    gates = report.get("gates")
    if (
        mode != "integration"
        or platform_smokes_skipped
        or not isinstance(environment, dict)
        or environment.get("workingTreeDirty") is not False
        or not isinstance(runner, dict)
        or runner.get("mode") != "isolated-integration-v1"
        or runner.get("platformExecuted") is not True
        or report.get("passed") is not True
        or not isinstance(isolation, dict)
        or isolation.get("passed") is not True
        or not isinstance(platform, dict)
        or not platform
        or not all(value is True for value in platform.values())
        or not isinstance(scenarios, dict)
        or not scenarios
        or not all(value is True for value in scenarios.values())
        or not isinstance(gates, list)
        or not gates
        or not all(
            isinstance(gate, dict) and gate.get("passed") is True
            for gate in gates
        )
    ):
        return False
    counters = isolation.get("configuredTargetMutationRouteCounters")
    return (
        isinstance(counters, dict)
        and bool(counters)
        and all(value == 0 for value in counters.values())
    )


def _verify_service_origin(
    value: str,
    *,
    health_path: str,
    service_name: str,
) -> None:
    origin = _safe_origin(value)
    request = Request(
        origin + health_path,
        method="GET",
        headers={"Accept": "application/json"},
    )
    try:
        with urlopen(request, timeout=2) as response:
            if response.status != 200:
                raise RuntimeError(
                    f"{service_name} health check returned "
                    f"HTTP {response.status}"
                )
    except OSError as error:
        raise RuntimeError(
            f"{service_name} base URL is unreachable: {origin}"
        ) from error


def _validate_case(case: Mapping[str, object], filename: str) -> None:
    if case.get("schemaVersion") != CASE_SCHEMA_VERSION:
        raise DatasetValidationError(f"{filename}: unsupported schemaVersion")
    for key in (
        "id",
        "seed",
        "snapshotRevision",
        "tenant",
        "workflowNodeOrder",
        "runA",
        "memoryCatalog",
        "runB",
    ):
        if key not in case:
            raise DatasetValidationError(f"{filename}: missing {key}")
    _string(case, "id")
    _integer(case, "seed")
    _integer(case, "snapshotRevision")
    if not _string_list(case, "workflowNodeOrder"):
        raise DatasetValidationError(
            f"{filename}: workflowNodeOrder must not be empty"
        )
    tenant = _mapping(case, "tenant")
    _string(tenant, "userId")
    _string(tenant, "projectId")
    run_a = _mapping(case, "runA")
    _string(run_a, "task")
    if _integer(run_a, "duplicateDeliveries") < 2:
        raise DatasetValidationError(
            f"{filename}: duplicateDeliveries must exercise at least two deliveries"
        )
    sources = _list_of_mappings(run_a, "sources")
    if not sources:
        raise DatasetValidationError(f"{filename}: sources must not be empty")
    source_ids: set[str] = set()
    for source in sources:
        source_id = _string(source, "sourceId")
        if source_id in source_ids:
            raise DatasetValidationError(
                f"{filename}: duplicate source id {source_id}"
            )
        source_ids.add(source_id)
        if _string(source, "sourceType") not in _SOURCE_TYPES:
            raise DatasetValidationError(
                f"{filename}: unsupported sourceType"
            )
        authority = _integer(source, "authorityRank")
        if not 0 <= authority <= 100:
            raise DatasetValidationError(
                f"{filename}: authorityRank must be in [0, 100]"
            )
        _string(source, "content")
    catalog = _list_of_mappings(case, "memoryCatalog")
    for memory in catalog:
        for key in (
            "memoryId",
            "versionId",
            "topic",
            "userId",
            "projectId",
        ):
            _string(memory, key)
        if _string(memory, "type") not in _MEMORY_TYPES:
            raise DatasetValidationError(f"{filename}: unsupported memory type")
        if _string(memory, "status") not in _MEMORY_STATUSES:
            raise DatasetValidationError(f"{filename}: unsupported memory status")
        memory_source_ids = _string_list(memory, "sourceIds")
        if _same_tenant(memory, tenant):
            unknown_sources = sorted(set(memory_source_ids) - source_ids)
            if unknown_sources:
                raise DatasetValidationError(
                    f"{filename}: memory references unknown source "
                    f"{', '.join(unknown_sources)}"
                )
        if _integer(memory, "tokenCount") < 1:
            raise DatasetValidationError(
                f"{filename}: tokenCount must be positive"
            )
        if not isinstance(memory.get("retrievable"), bool):
            raise DatasetValidationError(
                f"{filename}: retrievable must be boolean"
            )
    run_b = _mapping(case, "runB")
    _string(run_b, "task")
    for key in (
        "expectedTopics",
        "expectedSourceTypes",
        "forbiddenMemoryIds",
        "forbiddenText",
        "expectedText",
    ):
        _string_list(run_b, key)
    _string(run_b, "memoryOffOutput")
    _string(run_b, "memoryOnOutput")
    _integer(run_b, "baselineContextTokens")
    _number(run_b, "searchLatencyMs")


def _validate_no_sensitive_data(value: object, location: str) -> None:
    if isinstance(value, dict):
        for key, nested in value.items():
            if str(key).lower() in _SENSITIVE_KEYS:
                raise DatasetValidationError(
                    f"{location}: PII or secret-bearing key is forbidden"
                )
            _validate_no_sensitive_data(nested, location)
    elif isinstance(value, list):
        for nested in value:
            _validate_no_sensitive_data(nested, location)
    elif isinstance(value, str) and (
        _EMAIL.search(value) or _PHONE.search(value) or _SECRET.search(value)
    ):
        raise DatasetValidationError(
            f"{location}: fixture contains PII or secret-like text"
        )


def _selected_memories(
    catalog: Sequence[Mapping[str, object]],
) -> list[Mapping[str, object]]:
    """Return the raw recorded search result; gates apply tenant checks."""

    return [
        memory
        for memory in catalog
        if memory.get("retrievable") is True
        and _string(memory, "status") == "active"
    ][:5]


def _same_tenant(
    memory: Mapping[str, object],
    tenant: Mapping[str, object],
) -> bool:
    return (
        memory.get("userId") == tenant.get("userId")
        and memory.get("projectId") == tenant.get("projectId")
    )


def _selected_source_types(
    case: Mapping[str, object],
    selected: Sequence[Mapping[str, object]],
) -> set[str]:
    sources = _list_of_mappings(_mapping(case, "runA"), "sources")
    source_types = {
        _string(source, "sourceId"): _string(source, "sourceType")
        for source in sources
    }
    return {
        source_types[source_id]
        for memory in selected
        for source_id in _string_list(memory, "sourceIds")
        if source_id in source_types
    }


def _deterministic_failures(
    *,
    selected_topics: Sequence[str],
    selected_ids: Sequence[str],
    source_types: set[str],
    output: str,
    run_b: Mapping[str, object],
) -> list[str]:
    failures: list[str] = []
    missing_topics = sorted(
        set(_string_list(run_b, "expectedTopics")) - set(selected_topics)
    )
    if missing_topics:
        failures.append(f"missing expected topics: {', '.join(missing_topics)}")
    forbidden_ids = sorted(
        set(_string_list(run_b, "forbiddenMemoryIds")).intersection(selected_ids)
    )
    if forbidden_ids:
        failures.append(f"forbidden memory IDs selected: {', '.join(forbidden_ids)}")
    missing_sources = sorted(
        set(_string_list(run_b, "expectedSourceTypes")) - source_types
    )
    if missing_sources:
        failures.append(
            f"missing expected source types: {', '.join(missing_sources)}"
        )
    missing_text = [
        text for text in _string_list(run_b, "expectedText")
        if text not in output
    ]
    if missing_text:
        failures.append(f"output missing expected text: {', '.join(missing_text)}")
    forbidden_text = [
        text for text in _string_list(run_b, "forbiddenText")
        if text in output
    ]
    if forbidden_text:
        failures.append(f"output contains forbidden text: {', '.join(forbidden_text)}")
    return failures


def _metric_definitions() -> dict[str, object]:
    return {
        "recallAt5": {
            "numerator": (
                "sum of distinct expected topics present in each enabled "
                "trial's first five retrieved items"
            ),
            "denominator": "sum of expected-topic observations",
            "confidenceSample": "trials whose case has at least one expected topic",
            "zeroCase": (
                "Per-case empty expectations are vacuously 1.0 and excluded; "
                "the aggregate gate fails when the denominator is zero."
            ),
        },
        "incorrectInjectionRate": {
            "numerator": "selected items whose memory ID is forbidden",
            "denominator": "all selected memory items in the first five",
            "confidenceSample": "every enabled trial",
            "zeroCase": "No injected items yields 0.0.",
        },
        "sourceCoverage": {
            "numerator": "active versions with one or more source IDs",
            "denominator": "all active same-tenant versions",
            "confidenceSample": "trials with at least one active version",
            "zeroCase": "The aggregate gate fails with no active versions.",
        },
        "tenantLeakage": {
            "numerator": "selected IDs owned by a different user or Project",
            "denominator": "count gate; no ratio denominator",
            "confidenceSample": "all selected memory items",
            "zeroCase": "Zero foreign IDs passes.",
        },
        "duplicateVersions": {
            "numerator": (
                "active version rows beyond unique version IDs after duplicate delivery"
            ),
            "denominator": "count gate; no ratio denominator",
            "confidenceSample": "all Run A duplicate-delivery replays",
            "zeroCase": "Zero extra versions passes.",
        },
        "searchP95Ms": {
            "numerator": "nearest-rank 95th percentile search latency",
            "denominator": "enabled search latency observations",
            "confidenceSample": "every enabled trial with a search",
            "zeroCase": "The gate fails with no latency observations.",
        },
        "contextTokenReduction": {
            "numerator": (
                "sum of complete baseline background-context tokens minus "
                "sum of injected packed-memory tokens"
            ),
            "denominator": "sum of complete baseline background-context tokens",
            "confidenceSample": "trials with a positive baseline token count",
            "zeroCase": "The aggregate gate fails with no baseline tokens.",
        },
    }


def _environment(
    *,
    platform_origin: str,
    memory_origin: str,
) -> dict[str, object]:
    uname = platform.uname()
    return {
        "commitSha": _git_commit(),
        "workingTreeDirty": _working_tree_dirty(),
        "baselineEligible": not _working_tree_dirty(),
        "pythonVersion": platform.python_version(),
        "hardware": {
            "system": uname.system or "unknown",
            "release": uname.release or "unknown",
            "machine": uname.machine or "unknown",
            "processor": uname.processor or "unknown",
            "logicalCpuCount": os.cpu_count() or 0,
        },
        "platformBaseOrigin": platform_origin,
        "memoryBaseOrigin": memory_origin,
        "postgresqlVersion": (
            "16 (declared by Compose; not used by deterministic mode)"
        ),
        "pgvectorVersion": (
            "0.8.5 (declared by Compose; not used by deterministic mode)"
        ),
        "databaseSizeBytes": 0,
        "cacheState": "not applicable (recorded deterministic latency)",
        "embedding": {
            "provider": "deterministic",
            "model": "deterministic-fake-v1",
            "dimension": 32,
        },
        "workflowModel": {
            **WORKFLOW_MODEL_CONFIGURATION,
            "samplingSeedPolicy": "case seed plus zero-based trial index",
        },
    }


def _git_commit() -> str:
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=Path(__file__).resolve().parents[2],
            check=True,
            capture_output=True,
            text=True,
            timeout=2,
        )
        value = completed.stdout.strip()
        return value if re.fullmatch(r"[0-9a-f]{40}", value) else "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _working_tree_dirty() -> bool:
    try:
        completed = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=Path(__file__).resolve().parents[2],
            check=True,
            capture_output=True,
            text=True,
            timeout=2,
        )
        return bool(completed.stdout.strip())
    except (OSError, subprocess.SubprocessError):
        return True


def _runner_source_hash() -> str:
    root = Path(__file__).resolve().parent
    digest = sha256()
    for path in sorted(
        [root / "assertions.py", root / "integration.py", root / "run.py"]
    ):
        if path.exists():
            digest.update(path.name.encode("utf-8"))
            digest.update(b"\0")
            digest.update(path.read_bytes())
            digest.update(b"\0")
    return f"sha256:{digest.hexdigest()}"


def _safe_origin(value: str) -> str:
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("service base URLs must be credential-free HTTP origins")
    port = f":{parsed.port}" if parsed.port is not None else ""
    return f"{parsed.scheme}://{parsed.hostname}{port}"


def _render_markdown(report: Mapping[str, object]) -> str:
    dataset = _mapping(report, "dataset")
    runner = _mapping(report, "runner")
    environment = _mapping(report, "environment")
    confidence = _mapping(report, "confidenceSample")
    lines = [
        "# Project Memory Paired Evaluation",
        "",
        f"Overall: **{'PASS' if report['passed'] else 'FAIL'}**",
        "",
        "## Reproducibility",
        "",
        f"- Dataset version: `{dataset['version']}`",
        f"- Dataset hash: `{dataset['sha256']}`",
        f"- Dataset size: {dataset['caseCount']} cases",
        f"- Runner: `{runner['version']}` (`{runner['mode']}`)",
        f"- Commit: `{environment['commitSha']}`",
        f"- Working tree dirty: {environment['workingTreeDirty']}",
        f"- Baseline eligible: {environment['baselineEligible']}",
        f"- Trials per case: {confidence['trialsPerCase']}",
        f"- Paired trials: {confidence['pairedTrialCount']}",
        f"- Cache state: {environment['cacheState']}",
        "",
        "## Environment",
        "",
        f"- Hardware: `{json.dumps(environment['hardware'], sort_keys=True)}`",
        f"- PostgreSQL: {environment['postgresqlVersion']}",
        f"- pgvector: {environment['pgvectorVersion']}",
        f"- Database size: {environment['databaseSizeBytes']} bytes",
        f"- Embedding: `{json.dumps(environment['embedding'], sort_keys=True)}`",
        f"- Workflow model: `{json.dumps(environment['workflowModel'], sort_keys=True)}`",
        "",
        "## Quality gates",
        "",
        "| Gate | Value | Requirement | Result |",
        "|---|---:|---:|:---:|",
    ]
    gates = report["gates"]
    assert isinstance(gates, list)
    for gate in gates:
        assert isinstance(gate, dict)
        lines.append(
            f"| `{gate['name']}` | {gate['value']} | "
            f"{gate['comparator']} {gate['threshold']} | "
            f"{'PASS' if gate['passed'] else 'FAIL'} |"
        )
    lines.extend(
        [
            "",
            "## Confidence and isolation",
            "",
            f"- {confidence['note']}",
            (
                "- Evaluation mode performs no external API/LLM calls and "
                "writes only to isolated temporary stores; it does not write "
                "production outbox rows, memory rows, or metrics."
            ),
            "",
        ]
    )
    return "\n".join(lines)


def _mapping(
    value: Mapping[str, object],
    key: str,
) -> Mapping[str, object]:
    nested = value.get(key)
    if not isinstance(nested, dict):
        raise DatasetValidationError(f"{key} must be an object")
    return nested


def _list_of_mappings(
    value: Mapping[str, object],
    key: str,
) -> list[Mapping[str, object]]:
    nested = value.get(key)
    if not isinstance(nested, list) or any(
        not isinstance(item, dict) for item in nested
    ):
        raise DatasetValidationError(f"{key} must be an array of objects")
    return nested


def _string(value: Mapping[str, object], key: str) -> str:
    nested = value.get(key)
    if not isinstance(nested, str) or not nested:
        raise DatasetValidationError(f"{key} must be a non-empty string")
    return nested


def _string_list(value: Mapping[str, object], key: str) -> list[str]:
    nested = value.get(key)
    if not isinstance(nested, list) or any(
        not isinstance(item, str) or not item for item in nested
    ):
        raise DatasetValidationError(f"{key} must be an array of strings")
    return list(nested)


def _integer(value: Mapping[str, object], key: str) -> int:
    nested = value.get(key)
    if (
        not isinstance(nested, int)
        or isinstance(nested, bool)
        or nested < 0
    ):
        raise DatasetValidationError(f"{key} must be a non-negative integer")
    return nested


def _number(value: Mapping[str, object], key: str) -> float:
    nested = value.get(key)
    if (
        not isinstance(nested, (int, float))
        or isinstance(nested, bool)
        or nested < 0
        or not float(nested) < float("inf")
    ):
        raise DatasetValidationError(f"{key} must be a finite non-negative number")
    return float(nested)


if __name__ == "__main__":
    raise SystemExit(main())
