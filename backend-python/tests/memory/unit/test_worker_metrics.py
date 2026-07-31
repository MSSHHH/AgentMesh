from __future__ import annotations

from shrimpcrab.memory.worker import worker_metrics_payload


def test_worker_exposes_curation_metrics_on_separate_endpoint() -> None:
    content_type, body = worker_metrics_payload()

    assert content_type.startswith("text/plain; version=0.0.4")
    assert "project_memory_curation_jobs_total" in body
    assert "project_memory_curation_stage_duration_seconds" in body
