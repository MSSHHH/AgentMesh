from __future__ import annotations

from pathlib import Path
import subprocess

import psycopg
import pytest

from evaluation import integration
from evaluation.integration import (
    IntegrationFaults,
    IsolatedIntegrationRunner,
    temporary_database,
)
from evaluation.run import load_cases


CASES = Path(__file__).parents[3] / "evaluation" / "cases"


def test_isolated_integration_uses_real_curation_search_and_deletion_paths(
    isolated_postgres_dsn: str,
) -> None:
    report = IsolatedIntegrationRunner(
        load_cases(CASES),
        trials=1,
        database_url=isolated_postgres_dsn,
        run_platform_smokes=True,
    ).run(
        platform_base_url="http://platform.invalid",
        memory_base_url="http://memory.invalid",
    )

    assert report["runner"]["mode"] == "isolated-integration-v1"
    assert report["runner"]["externalLlmCalls"] == 0
    assert report["environment"]["postgresqlVersion"]
    assert "not used" not in report["environment"]["postgresqlVersion"]
    assert report["environment"]["pgvectorVersion"] == "0.8.5"
    assert report["environment"]["databaseSizeBytes"] > 0
    assert report["environment"]["embedding"] == {
        "provider": "deterministic",
        "model": "deterministic-fake-v1",
        "dimension": 3,
    }
    assert report["environment"]["workflowModel"]["model"] == (
        "evaluation-workflow-agent-v1"
    )
    assert report["requiredScenarios"] == {
        "memoryServiceOutageGracefulDegradation": True,
        "evidenceFreeExtractionRejected": True,
        "projectDeletionIsolatedAndFenced": True,
    }
    assert report["isolation"]["configuredTargetMutationRouteCounters"] == {
        "configuredPlatformMutationRequests": 0,
        "configuredMemoryMutationRequests": 0,
        "configuredDatabaseConnections": 0,
        "configuredMetricWrites": 0,
    }
    assert report["platformVerification"]["pairedWorkflowEvaluation"] is True
    assert report["platformVerification"]["evaluationWorkflowIsolation"] is True
    assert report["platformE2E"]["executed"] is True
    assert report["platformE2E"]["pairCount"] == 7
    assert report["platformE2E"]["isolatedPathsVerified"] is True
    assert report["platformE2E"]["isolatedMemoryStateRestored"] is True
    assert report["platformE2E"]["isolatedBackendCounts"]["projectRows"] == 0
    assert report["platformE2E"]["allTargetTenantTablesEmpty"] is True
    assert report["platformE2E"]["allOtherTenantCanariesPreserved"] is True
    assert report["platformE2E"]["allPairsSameTokenizer"] is True
    assert report["platformE2E"]["tokenAudit"] == {
        "targetModel": "gpt-4o-mini",
        "tokenizerEncoding": "o200k_base",
        "baselineSource": (
            "content-hash-deduplicated Run A Agent project summaries "
            "fetched from the real Backend SourceClient HTTP boundary"
        ),
        "packedSource": (
            "Memory Search response metadata.packedTokenCount"
        ),
        "sameTokenizerVerified": True,
    }
    routing = report["platformE2E"]["mutationRoutingEvidence"]
    assert routing["configuredPlatformOrigin"] == "http://platform.invalid"
    assert routing["configuredMemoryOrigin"] == "http://memory.invalid"
    assert routing["platformWritesHitConfiguredTarget"] is False
    assert routing["memoryWritesHitConfiguredTarget"] is False
    assert routing["internalMutationCounts"]["curationJobsProcessed"] == 7
    assert routing["internalMutationCounts"]["workflowPairs"] == 7
    assert routing["internalMutationCounts"]["backendOutboxRows"] > 0
    assert (
        routing["internalMutationCounts"][
            "platformMutationHttpRequests"
        ]
        == 63
    )
    assert (
        routing["internalMutationCounts"]["memoryMutationHttpRequests"]
        == routing["internalMutationCounts"]["backendOutboxRows"]
    )
    snapshots = routing["actualTargetSnapshots"]
    assert snapshots["backendBefore"] == {
        "outboxRows": 0,
        "terminalRows": 0,
        "projectRows": 0,
    }
    assert snapshots["backendAfter"]["outboxRows"] > 0
    assert snapshots["backendAfter"]["projectRows"] == 0
    assert snapshots["memoryBefore"] == snapshots["memoryAfter"]
    assert len(report["platformE2E"]["deletionChecks"]) == 7
    assert all(
        check["checkedTenantTables"] == 10
        and check["targetTenantRowsAfterDelete"] == 0
        and check["otherTenantVersionsBeforeDelete"]
        == check["otherTenantVersionsAfterDelete"]
        and check["otherTenantVersionsAfterDelete"] > 0
        and check["otherTenantTableSnapshotBefore"]
        == check["otherTenantTableSnapshotAfter"]
        and len(check["otherTenantTableSnapshotAfter"]) == 10
        for check in report["platformE2E"]["deletionChecks"]
    )
    assert all(gate["passed"] for gate in report["gates"]), [
        gate for gate in report["gates"] if not gate["passed"]
    ]
    for trial in report["trials"]:
        assert trial["memoryOff"]["agentOutput"]
        assert trial["memoryOn"]["agentOutput"]
        if trial["memoryOn"]["selectedVersionIds"]:
            assert (
                trial["memoryOff"]["agentOutput"]
                != trial["memoryOn"]["agentOutput"]
            )
        assert (
            trial["memoryOff"]["modelConfiguration"]
            == trial["memoryOn"]["modelConfiguration"]
        )
        assert trial["memoryOn"]["outputAssertionsPassed"] is True
        assert trial["memoryOff"]["searchOutcome"] == "skipped"
        assert trial["memoryOn"]["searchOutcome"] == "success"
        assert isinstance(
            trial["memoryOn"]["searchLatencyMs"],
            (int, float),
        )
        assert trial["memoryOn"]["searchLatencyMs"] >= 0
        assert (
            trial["memoryOff"]["baselineContextTokenCount"]
            == trial["memoryOn"]["baselineContextTokenCount"]
        )
    assert (
        trial["memoryOff"]["baselineTokenizerEncoding"]
        == trial["memoryOn"]["packedTokenizerEncoding"]
        == "o200k_base"
    )
    assert trial["memoryOn"]["targetModel"] == "gpt-4o-mini"
    assert report["passed"] is True


@pytest.mark.parametrize(
    ("faults", "gate_name"),
    [
        (IntegrationFaults(miss_recall=True), "recall_at_5"),
        (IntegrationFaults(wrong_injection=True), "incorrect_injection_rate"),
        (IntegrationFaults(missing_source=True), "source_coverage"),
        (IntegrationFaults(tenant_leakage=True), "tenant_leakage_count"),
        (IntegrationFaults(duplicate_version=True), "duplicate_version_count"),
        (IntegrationFaults(search_delay_ms=550), "search_p95_ms"),
        (IntegrationFaults(no_token_reduction=True), "context_token_reduction"),
    ],
)
def test_integration_fault_injection_makes_each_gate_fail(
    isolated_postgres_dsn: str,
    faults: IntegrationFaults,
    gate_name: str,
) -> None:
    report = IsolatedIntegrationRunner(
        load_cases(CASES),
        trials=1,
        database_url=isolated_postgres_dsn,
        faults=faults,
        run_platform_smokes=False,
    ).run(
        platform_base_url="http://platform.invalid",
        memory_base_url="http://memory.invalid",
    )

    gate = next(gate for gate in report["gates"] if gate["name"] == gate_name)
    assert gate["passed"] is False
    failed_names = {
        other["name"] for other in report["gates"] if not other["passed"]
    }
    allowed_failures = (
        {
            "source_coverage",
            "recall_at_5",
            "context_token_reduction",
        }
        if gate_name == "source_coverage"
        else (
            # tenant_leakage 注入会额外增加注入 token，连带触发
            # context_token_reduction gate（故障传播效应，非独立回归）。
            # context_token_reduction 本身由 no_token_reduction 场景专门覆盖。
            {"incorrect_injection_rate", "tenant_leakage_count", "context_token_reduction"}
            if gate_name in {"incorrect_injection_rate", "tenant_leakage_count"}
            else {gate_name}
        )
    )
    assert failed_names <= allowed_failures, failed_names
    assert report["passed"] is False


def test_provided_database_must_have_an_evaluation_database_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected_migration(*_args, **_kwargs) -> None:
        raise AssertionError("unsafe DSN reached migration")

    monkeypatch.setattr(integration, "migrate_database", unexpected_migration)

    with pytest.raises(ValueError, match="isolated evaluation database"):
        with temporary_database(
            "postgresql://postgres:postgres@localhost/project_memory"
        ):
            pass


def test_provided_database_requires_empty_namespace_and_cleans_up(
    isolated_postgres_dsn: str,
) -> None:
    with psycopg.connect(
        isolated_postgres_dsn,
        autocommit=True,
    ) as connection:
        connection.execute("CREATE TABLE unexpected_existing_table (id int)")

    with pytest.raises(ValueError, match="must be empty"):
        with temporary_database(isolated_postgres_dsn):
            pass

    with psycopg.connect(
        isolated_postgres_dsn,
        autocommit=True,
    ) as connection:
        connection.execute("DROP TABLE unexpected_existing_table")

    with temporary_database(isolated_postgres_dsn) as (
        database,
        description,
    ):
        assert "provided isolated database namespace memory_test_" in (
            description
        )
        with database.transaction() as connection:
            assert int(
                connection.execute(
                    """
                    SELECT count(*) FROM pg_tables
                    WHERE schemaname = 'public'
                    """
                ).fetchone().count
            ) > 0

    with psycopg.connect(isolated_postgres_dsn) as connection:
        assert int(
            connection.execute(
                """
                SELECT count(*) FROM pg_tables
                WHERE schemaname = 'public'
                """
            ).fetchone()[0]
        ) == 0


def test_platform_smoke_timeout_is_reported_as_configuration_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def timed_out(*args, **_kwargs):
        raise subprocess.TimeoutExpired(args[0], timeout=60)

    monkeypatch.setattr(integration.subprocess, "run", timed_out)

    with pytest.raises(RuntimeError, match="timed out"):
        integration._run_platform_checks()
