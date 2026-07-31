from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path

import pytest

from evaluation.assertions import (
    EvaluationMetrics,
    GateOutcome,
    evaluate_gates,
    percentile_nearest_rank,
    retrieval_metrics,
    source_coverage,
    token_reduction,
)
from evaluation.run import (
    _baseline_eligible,
    DatasetValidationError,
    DeterministicPairedRunner,
    load_cases,
    main,
    write_reports,
)


def test_recall_at_five_and_incorrect_injection_use_explicit_denominators() -> None:
    result = retrieval_metrics(
        expected={"topic-a", "topic-b"},
        retrieved=["topic-a", "topic-c", "topic-b", "topic-a", "topic-d", "topic-e"],
        incorrect={"topic-c"},
    )

    assert result.recall_hits == 2
    assert result.recall_expected == 2
    assert result.recall_at_5 == 1.0
    assert result.incorrect_injections == 1
    assert result.injected_memories == 5
    assert result.incorrect_injection_rate == pytest.approx(1 / 5)


def test_retrieval_zero_cases_are_vacuous_but_not_confidence_samples() -> None:
    negative_case = retrieval_metrics(
        expected=set(),
        retrieved=[],
        incorrect={"forbidden"},
    )

    assert negative_case.recall_at_5 == 1.0
    assert negative_case.recall_expected == 0
    assert negative_case.recall_sample_eligible is False
    assert negative_case.incorrect_injection_rate == 0.0
    assert negative_case.injected_memories == 0


def test_source_coverage_counts_active_versions_not_source_rows() -> None:
    result = source_coverage(
        {
            "version-a": {"source-1", "source-2"},
            "version-b": set(),
            "version-c": {"source-3"},
        }
    )

    assert result.covered_versions == 2
    assert result.active_versions == 3
    assert result.ratio == pytest.approx(2 / 3)


def test_source_coverage_zero_case_is_vacuous_but_not_a_sample() -> None:
    result = source_coverage({})

    assert result.ratio == 1.0
    assert result.sample_eligible is False


def test_nearest_rank_p95_is_deterministic_and_empty_has_no_sample() -> None:
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 100.0], 0.95) == 100.0
    assert percentile_nearest_rank([20.0], 0.95) == 20.0
    assert percentile_nearest_rank([], 0.95) is None


def test_token_reduction_uses_complete_background_as_denominator() -> None:
    result = token_reduction(injected_tokens=400, baseline_tokens=1_000)

    assert result.tokens_saved == 600
    assert result.baseline_tokens == 1_000
    assert result.ratio == 0.6
    assert result.sample_eligible is True


def test_token_reduction_zero_baseline_has_no_sample() -> None:
    result = token_reduction(injected_tokens=0, baseline_tokens=0)

    assert result.ratio is None
    assert result.sample_eligible is False


def test_quality_gates_fail_closed_when_required_samples_are_missing() -> None:
    metrics = EvaluationMetrics(
        recall_hits=0,
        recall_expected=0,
        incorrect_injections=0,
        injected_memories=0,
        covered_active_versions=0,
        active_versions=0,
        tenant_leakage_count=0,
        duplicate_version_count=0,
        search_latency_ms=(),
        injected_context_tokens=0,
        baseline_context_tokens=0,
    )

    outcomes = evaluate_gates(metrics)

    assert all(isinstance(outcome, GateOutcome) for outcome in outcomes)
    assert {outcome.name for outcome in outcomes if not outcome.passed} == {
        "recall_at_5",
        "source_coverage",
        "search_p95_ms",
        "context_token_reduction",
    }
    assert next(
        outcome for outcome in outcomes if outcome.name == "incorrect_injection_rate"
    ).passed


def test_paired_runner_reuses_snapshot_seed_and_node_order_without_mutations(
    tmp_path: Path,
) -> None:
    cases_dir = _write_case(tmp_path)
    dataset = load_cases(cases_dir)

    report = DeterministicPairedRunner(dataset, trials=2).run(
        platform_base_url="http://platform.invalid",
        memory_base_url="http://memory.invalid",
    )

    assert report["dataset"]["caseCount"] == 1
    assert report["dataset"]["sha256"].startswith("sha256:")
    assert report["runner"]["mode"] == "deterministic-recorded-v1"
    assert report["runner"]["externalLlmCalls"] == 0
    assert len(report["trials"]) == 2
    for trial in report["trials"]:
        assert trial["memoryOff"]["snapshotRevision"] == trial["memoryOn"]["snapshotRevision"]
        assert trial["memoryOff"]["seed"] == trial["memoryOn"]["seed"]
        assert trial["memoryOff"]["workflowNodeOrder"] == trial["memoryOn"]["workflowNodeOrder"]
        assert (
            trial["memoryOff"]["modelConfiguration"]
            == trial["memoryOn"]["modelConfiguration"]
            == {
                "provider": "deterministic",
                "model": "recorded-workflow-output-v1",
                "temperature": 0,
                "samplingParameters": {"topP": 1.0},
            }
        )
        assert trial["executionOrder"] == ["disabled", "enabled"]
    assert report["isolation"]["productionMutationCounters"] == {
        "curationJobs": 0,
        "outboxWrites": 0,
        "memoryWrites": 0,
        "productionMetricWrites": 0,
    }
    assert report["isolation"]["passed"] is True
    assert _baseline_eligible(
        report,
        mode="recorded",
        platform_smokes_skipped=False,
    ) is False
    assert all(gate["passed"] for gate in report["gates"])


def test_baseline_eligibility_requires_the_complete_integration_proof() -> None:
    report = {
        "passed": True,
        "environment": {"workingTreeDirty": False},
        "runner": {
            "mode": "isolated-integration-v1",
            "platformExecuted": True,
        },
        "isolation": {
            "passed": True,
            "configuredTargetMutationRouteCounters": {
                "configuredPlatformMutationRequests": 0,
                "configuredMemoryMutationRequests": 0,
                "configuredDatabaseConnections": 0,
                "configuredMetricWrites": 0,
            },
        },
        "platformVerification": {"realPlatform": True},
        "requiredScenarios": {"deletion": True},
        "gates": [{"name": "recall_at_5", "passed": True}],
    }
    assert _baseline_eligible(
        report,
        mode="integration",
        platform_smokes_skipped=False,
    ) is True

    invalid_reports = []
    for path in (
        ("passed",),
        ("environment", "workingTreeDirty"),
        ("runner", "platformExecuted"),
        ("isolation", "passed"),
        ("platformVerification", "realPlatform"),
        ("requiredScenarios", "deletion"),
        ("gates", 0, "passed"),
        (
            "isolation",
            "configuredTargetMutationRouteCounters",
            "configuredMemoryMutationRequests",
        ),
    ):
        invalid = deepcopy(report)
        target = invalid
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = {
            "configuredMemoryMutationRequests": 1,
            "workingTreeDirty": True,
        }.get(path[-1], False)
        invalid_reports.append(invalid)

    assert all(
        not _baseline_eligible(
            invalid,
            mode="integration",
            platform_smokes_skipped=False,
        )
        for invalid in invalid_reports
    )
    assert _baseline_eligible(
        report,
        mode="recorded",
        platform_smokes_skipped=False,
    ) is False
    assert _baseline_eligible(
        report,
        mode="integration",
        platform_smokes_skipped=True,
    ) is False


def test_report_defines_confidence_samples_denominators_and_zero_cases(
    tmp_path: Path,
) -> None:
    report = DeterministicPairedRunner(
        load_cases(_write_case(tmp_path)), trials=3
    ).run(
        platform_base_url="http://platform.invalid",
        memory_base_url="http://memory.invalid",
    )

    assert report["confidenceSample"] == {
        "method": "deterministic full-dataset paired replay",
        "independentStatisticalTrials": False,
        "caseCount": 1,
        "trialsPerCase": 3,
        "pairedTrialCount": 3,
        "recallExpectedTopicObservations": 3,
        "injectedMemoryObservations": 3,
        "activeVersionObservations": 3,
        "searchLatencyObservations": 3,
        "backgroundTokenObservations": 3,
        "note": (
            "Repeated trials prove pair reproducibility; they are not "
            "independent model samples."
        ),
    }
    assert report["metricDefinitions"]["recallAt5"]["zeroCase"].startswith("Per-case")
    assert report["metricDefinitions"]["contextTokenReduction"]["denominator"] == (
        "sum of complete baseline background-context tokens"
    )


def test_json_and_markdown_reports_include_version_hash_and_environment(
    tmp_path: Path,
) -> None:
    report = DeterministicPairedRunner(
        load_cases(_write_case(tmp_path)), trials=1
    ).run(
        platform_base_url="http://platform.invalid",
        memory_base_url="http://memory.invalid",
    )
    json_path = tmp_path / "result.json"
    markdown_path = tmp_path / "result.md"

    write_reports(report, json_path, markdown_path)

    payload = json.loads(json_path.read_text())
    markdown = markdown_path.read_text()
    assert payload["schemaVersion"] == "project-memory-evaluation-report-v1"
    assert payload["dataset"]["version"] == "project-memory-evaluation-dataset-v1"
    assert payload["runner"]["version"] == "project-memory-evaluator-v1"
    assert payload["runner"]["sourceSha256"].startswith("sha256:")
    assert payload["environment"]["commitSha"]
    assert isinstance(payload["environment"]["workingTreeDirty"], bool)
    assert payload["environment"]["pythonVersion"]
    assert payload["environment"]["hardware"]["machine"]
    assert payload["environment"]["embedding"] == {
        "provider": "deterministic",
        "model": "deterministic-fake-v1",
        "dimension": 32,
    }
    assert payload["environment"]["postgresqlVersion"] == (
        "16 (declared by Compose; not used by deterministic mode)"
    )
    assert payload["environment"]["pgvectorVersion"] == (
        "0.8.5 (declared by Compose; not used by deterministic mode)"
    )
    assert "# Project Memory Paired Evaluation" in markdown
    assert payload["dataset"]["sha256"] in markdown
    assert "PASS" in markdown


def test_fixture_loader_rejects_secrets_and_personal_data(tmp_path: Path) -> None:
    cases_dir = _write_case(tmp_path)
    payload = json.loads((cases_dir / "case.json").read_text())
    payload["runA"]["sources"][0]["content"] = "Contact alice@example.com"
    (cases_dir / "case.json").write_text(json.dumps(payload))

    with pytest.raises(DatasetValidationError, match="PII or secret"):
        load_cases(cases_dir)


def test_fixture_loader_rejects_active_version_without_a_manifest_source(
    tmp_path: Path,
) -> None:
    cases_dir = _write_case(tmp_path)
    payload = json.loads((cases_dir / "case.json").read_text())
    payload["memoryCatalog"][0]["sourceIds"] = ["source-not-in-manifest"]
    (cases_dir / "case.json").write_text(json.dumps(payload))

    with pytest.raises(DatasetValidationError, match="unknown source"):
        load_cases(cases_dir)


def test_recorded_cross_tenant_canary_makes_the_leakage_gate_fail(
    tmp_path: Path,
) -> None:
    cases_dir = _write_case(tmp_path)
    payload = json.loads((cases_dir / "case.json").read_text())
    payload["memoryCatalog"].append(
        {
            "memoryId": "mem-foreign-canary",
            "versionId": "memv-foreign-canary-v1",
            "topic": "architecture.database.engine",
            "type": "semantic",
            "status": "active",
            "userId": "eval-user-foreign",
            "projectId": "eval-project-confirmed",
            "sourceIds": ["source-foreign-canary"],
            "tokenCount": 70,
            "retrievable": True,
        }
    )
    (cases_dir / "case.json").write_text(json.dumps(payload))

    report = DeterministicPairedRunner(load_cases(cases_dir), trials=1).run(
        platform_base_url="http://platform.invalid",
        memory_base_url="http://memory.invalid",
    )

    assert report["metrics"]["tenantLeakageCount"] == 1
    assert next(
        gate for gate in report["gates"] if gate["name"] == "tenant_leakage_count"
    )["passed"] is False
    assert report["passed"] is False


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        ("source", "sourceType", "web_search"),
        ("memory", "type", "working"),
        ("memory", "status", "actve"),
        ("memory", "tokenCount", 0),
        ("runA", "duplicateDeliveries", 1),
    ],
)
def test_fixture_loader_rejects_values_outside_the_recorded_contract(
    tmp_path: Path,
    section: str,
    field: str,
    value: object,
) -> None:
    cases_dir = _write_case(tmp_path)
    payload = json.loads((cases_dir / "case.json").read_text())
    target = {
        "source": payload["runA"]["sources"][0],
        "memory": payload["memoryCatalog"][0],
        "runA": payload["runA"],
    }[section]
    target[field] = value
    (cases_dir / "case.json").write_text(json.dumps(payload))

    with pytest.raises(DatasetValidationError):
        load_cases(cases_dir)


def test_cli_returns_nonzero_when_a_gate_fails_and_still_writes_reports(
    tmp_path: Path,
) -> None:
    cases_dir = _write_case(tmp_path, search_latency_ms=800)
    output = tmp_path / "failed.json"

    exit_code = main(
        [
            "--cases-dir",
            str(cases_dir),
            "--mode",
            "recorded",
            "--platform-base-url",
            "http://platform.invalid",
            "--memory-base-url",
            "http://memory.invalid",
            "--trials",
            "1",
            "--output",
            str(output),
        ]
    )

    assert exit_code == 1
    assert output.exists()
    assert output.with_suffix(".md").exists()
    failed = json.loads(output.read_text())
    assert failed["passed"] is False
    assert next(
        gate for gate in failed["gates"] if gate["name"] == "search_p95_ms"
    )["passed"] is False


def test_cli_returns_configuration_error_when_report_cannot_be_written(
    tmp_path: Path,
) -> None:
    cases_dir = _write_case(tmp_path)
    output_directory = tmp_path / "output-is-a-directory"
    output_directory.mkdir()

    assert main(
        [
            "--cases-dir",
            str(cases_dir),
            "--mode",
            "recorded",
            "--trials",
            "1",
            "--output",
            str(output_directory),
        ]
    ) == 2


def test_integration_cli_fails_with_unreachable_service_origins(
    tmp_path: Path,
) -> None:
    assert main(
        [
            "--cases-dir",
            str(_write_case(tmp_path)),
            "--mode",
            "integration",
            "--platform-base-url",
            "http://127.0.0.1:1",
            "--memory-base-url",
            "http://127.0.0.1:2",
            "--trials",
            "1",
            "--output",
            str(tmp_path / "unreachable.json"),
        ]
    ) == 2


def _write_case(
    tmp_path: Path,
    *,
    search_latency_ms: int = 80,
) -> Path:
    cases_dir = tmp_path / "cases"
    cases_dir.mkdir()
    payload = {
        "schemaVersion": "project-memory-evaluation-case-v1",
        "id": "confirmed-database",
        "seed": 4100,
        "snapshotRevision": 7,
        "tenant": {
            "userId": "eval-user-confirmed",
            "projectId": "eval-project-confirmed",
        },
        "workflowNodeOrder": ["curate", "continue"],
        "runA": {
            "task": "Record the selected database.",
            "sources": [
                {
                    "sourceId": "source-confirmed-database",
                    "sourceType": "project_document",
                    "authorityRank": 80,
                    "content": "Project Memory uses PostgreSQL with pgvector.",
                }
            ],
            "duplicateDeliveries": 2,
        },
        "memoryCatalog": [
            {
                "memoryId": "mem-confirmed-database",
                "versionId": "memv-confirmed-database-v1",
                "topic": "architecture.database.engine",
                "type": "semantic",
                "status": "active",
                "userId": "eval-user-confirmed",
                "projectId": "eval-project-confirmed",
                "sourceIds": ["source-confirmed-database"],
                "tokenCount": 80,
                "retrievable": True,
            }
        ],
        "runB": {
            "task": "Name the selected database.",
            "expectedTopics": ["architecture.database.engine"],
            "expectedSourceTypes": ["project_document"],
            "forbiddenMemoryIds": ["mem-foreign-canary"],
            "forbiddenText": ["MySQL", "MongoDB"],
            "expectedText": ["PostgreSQL", "pgvector"],
            "memoryOffOutput": "No project background was supplied.",
            "memoryOnOutput": "Use PostgreSQL with pgvector.",
            "baselineContextTokens": 1_000,
            "searchLatencyMs": search_latency_ms,
        },
    }
    (cases_dir / "case.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True)
    )
    return cases_dir
