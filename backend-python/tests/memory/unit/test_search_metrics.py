from __future__ import annotations

from fastapi.testclient import TestClient
import pytest
import psycopg
from psycopg_pool import PoolTimeout

from shrimpcrab.memory.embedding_registry import EmbeddingGenerationUnavailable
from shrimpcrab.memory.main import ReadinessChecker, create_app
from shrimpcrab.memory.metrics import MetricRegistry, create_metrics
from shrimpcrab.memory.retrieval.packing import UnknownTokenizerProfile


class FailingSearch:
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def search(self, *_args, **_kwargs):
        raise self.error


def _payload() -> dict[str, object]:
    return {
        "userId": "user-a",
        "projectId": "project-a",
        "workflowTask": "continue",
        "node": {"id": "node-a", "role": "builder", "task": "build"},
        "types": ["semantic"],
        "maxTokens": 100,
        "availableInputTokens": 1000,
        "targetModel": "gpt-4o",
    }


def _client(error: Exception):
    registry = MetricRegistry()
    metrics = create_metrics(registry)
    app = create_app(
        retrieval_service=FailingSearch(error),
        service_token="token",
        readiness=ReadinessChecker([]),
        metric_registry=registry,
        metrics=metrics,
    )
    return TestClient(app), registry


@pytest.mark.parametrize(
    ("error", "status_code", "reason"),
    [
        (TimeoutError(), 504, "timeout"),
        (
            EmbeddingGenerationUnavailable(2),
            503,
            "embedding_generation_unavailable",
        ),
    ],
)
def test_actual_search_degradation_records_bounded_reason(
    error: Exception, status_code: int, reason: str
) -> None:
    client, registry = _client(error)

    response = client.post(
        "/internal/v1/memories/search",
        headers={"Authorization": "Bearer token"},
        json=_payload(),
    )

    assert response.status_code == status_code
    assert (
        f'project_memory_search_degraded_total{{error_class="{reason}"}} 1.0'
        in registry.render()
    )


def test_authentication_and_validation_rejection_are_not_degradation() -> None:
    client, registry = _client(UnknownTokenizerProfile("bad"))

    unauthorized = client.post(
        "/internal/v1/memories/search", json=_payload()
    )
    rejected = client.post(
        "/internal/v1/memories/search",
        headers={"Authorization": "Bearer token"},
        json=_payload(),
    )

    assert unauthorized.status_code == 401
    assert rejected.status_code == 422
    assert "project_memory_search_degraded_total{" not in registry.render()


@pytest.mark.parametrize(
    "error",
    [psycopg.OperationalError(), psycopg.InterfaceError(), PoolTimeout()],
)
def test_database_availability_failure_returns_bounded_degradation(
    error: Exception,
) -> None:
    client, registry = _client(error)

    response = client.post(
        "/internal/v1/memories/search",
        headers={"Authorization": "Bearer token"},
        json=_payload(),
    )

    assert response.status_code == 503
    assert response.json() == {
        "detail": "Project Memory retrieval is unavailable"
    }
    rendered = registry.render()
    assert (
        'project_memory_search_degraded_total'
        '{error_class="database_unavailable"} 1.0'
    ) in rendered
    assert (
        'project_memory_search_duration_seconds_count'
        '{status="degraded"} 1'
    ) in rendered


@pytest.mark.parametrize(
    "error", [psycopg.ProgrammingError(), psycopg.DataError()]
)
def test_database_contract_errors_are_not_misclassified_as_availability(
    error: Exception,
) -> None:
    client, registry = _client(error)

    with pytest.raises(type(error)):
        client.post(
            "/internal/v1/memories/search",
            headers={"Authorization": "Bearer token"},
            json=_payload(),
        )

    assert "database_unavailable" not in registry.render()
