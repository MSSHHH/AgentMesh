from __future__ import annotations

import json
import logging
import math
from concurrent.futures import ThreadPoolExecutor

import pytest

from shrimpcrab.memory.metrics import (
    MetricRegistry,
    SafeJsonFormatter,
    SAFE_METRIC_LABELS,
    create_metrics,
    configure_json_logging,
    structured_log,
)
from shrimpcrab.memory.worker import calculate_curation_lag_seconds
from datetime import UTC, datetime


def test_required_operational_metrics_are_exported() -> None:
    registry = MetricRegistry()
    metrics = create_metrics(registry)

    metrics.curation_jobs.labels(status="completed").inc()
    metrics.curation_lag.observe(1.25)
    metrics.search_duration.labels(status="success").observe(0.04)
    metrics.search_degraded.labels(error_class="timeout").inc()
    metrics.candidates.labels(
        operation="insert", memory_type="semantic"
    ).inc()

    exposition = registry.render()
    for name in {
        "project_memory_outbox_delivery_total",
        "project_memory_curation_jobs_total",
        "project_memory_curation_lag_seconds",
        "project_memory_curation_stage_duration_seconds",
        "project_memory_search_duration_seconds",
        "project_memory_search_degraded_total",
        "project_memory_search_results",
        "project_memory_candidates_total",
        "project_memory_review_resolutions_total",
        "project_memory_reindex_versions_total",
        "project_memory_reindex_projects_total",
    }:
        assert name in exposition


def test_metric_labels_cannot_contain_tenant_or_content_identifiers() -> None:
    registry = MetricRegistry()
    create_metrics(registry)

    label_names = {
        label
        for collector in registry.collectors
        for label in collector.label_names
    }

    assert label_names <= SAFE_METRIC_LABELS
    assert label_names.isdisjoint(
        {
            "user_id",
            "project_id",
            "execution_id",
            "memory_id",
            "source_id",
            "content",
            "token",
        }
    )


def test_structured_log_redacts_secrets_and_source_content() -> None:
    raw = structured_log(
        "reindex_batch",
        status="completed",
        project_id="project-a",
        source_content="private design",
        service_token="super-secret",
        error_code="embedding_provider_error",
        error="provider body included a secret",
    )

    payload = json.loads(raw)
    assert payload == {
        "event": "reindex_batch",
        "error_code": "embedding_provider_error",
        "project_id_hash": payload["project_id_hash"],
        "status": "completed",
    }
    assert len(payload["project_id_hash"]) == 16
    assert "private design" not in raw
    assert "super-secret" not in raw
    assert "provider body" not in raw


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf, -1.0])
def test_counter_rejects_non_finite_or_negative_increments(value: float) -> None:
    metrics = create_metrics(MetricRegistry())

    with pytest.raises(ValueError):
        metrics.curation_jobs.labels(status="completed").inc(value)


def test_concurrent_update_and_render_produces_consistent_counter() -> None:
    registry = MetricRegistry()
    counter = create_metrics(registry).curation_jobs.labels(
        status="completed"
    )

    def update() -> None:
        for _ in range(1_000):
            counter.inc()
            registry.render()

    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(lambda _: update(), range(4)))

    assert (
        'project_memory_curation_jobs_total{status="completed"} 4000.0'
        in registry.render()
    )


def test_json_logging_formatter_emits_only_structured_message() -> None:
    logger = logging.getLogger("project_memory.test")
    configure_json_logging(level="INFO")

    assert logger.handlers == []
    formatter = logging.getLogger().handlers[0].formatter
    assert isinstance(formatter, SafeJsonFormatter)

    record = logging.LogRecord(
        "uvicorn.error",
        logging.ERROR,
        __file__,
        1,
        "raw URL /projects/tenant-secret",
        (),
        None,
    )
    rendered = formatter.format(record)

    assert json.loads(rendered) == {
        "event": "runtime_log",
        "operation": "uvicorn.error",
        "status": "error",
    }
    assert "tenant-secret" not in rendered


def test_curation_lag_uses_trusted_workflow_completion_time() -> None:
    completed = datetime(2026, 7, 26, 10, 0, tzinfo=UTC)

    assert calculate_curation_lag_seconds(
        workflow_completed_at=completed,
        now=datetime(2026, 7, 26, 10, 0, 7, tzinfo=UTC),
    ) == 7
