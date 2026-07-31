from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi.testclient import TestClient

from shrimpcrab.memory.main import ReadinessChecker, create_app


class PassingDependency:
    name = "postgres"

    def check(self) -> None:
        return None


class FailingDependency:
    name = "migrations"

    def check(self) -> None:
        raise RuntimeError("secret database URL must not leak")


def test_liveness_does_not_depend_on_postgres_readiness() -> None:
    client = TestClient(
        create_app(readiness=ReadinessChecker([FailingDependency()]))
    )

    response = client.get("/live")

    assert response.status_code == 200
    assert response.json()["status"] == "alive"


def test_health_without_explicit_readiness_fails_closed() -> None:
    response = TestClient(create_app()).get("/health")

    assert response.status_code == 503
    assert response.json()["status"] == "not_ready"


def test_empty_readiness_checker_fails_closed() -> None:
    response = TestClient(
        create_app(readiness=ReadinessChecker([]))
    ).get("/ready")

    assert response.status_code == 503
    assert response.json()["status"] == "not_ready"


def test_readiness_reports_sanitized_dependency_failure() -> None:
    client = TestClient(
        create_app(
            readiness=ReadinessChecker(
                [PassingDependency(), FailingDependency()]
            )
        )
    )

    response = client.get("/ready")

    assert response.status_code == 503
    assert response.json() == {
        "status": "not_ready",
        "service": "project-memory",
        "checks": {"postgres": "ok", "migrations": "failed"},
    }
    assert "secret database URL" not in response.text


def test_metrics_endpoint_uses_prometheus_content_type() -> None:
    response = TestClient(create_app()).get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith(
        "text/plain; version=0.0.4"
    )
    assert "project_memory_curation_jobs_total" in response.text


def test_app_runs_supplied_lifespan_shutdown() -> None:
    events = []

    @asynccontextmanager
    async def lifespan(_app):
        events.append("started")
        try:
            yield
        finally:
            events.append("stopped")

    with TestClient(create_app(lifespan=lifespan)):
        assert events == ["started"]

    assert events == ["started", "stopped"]
