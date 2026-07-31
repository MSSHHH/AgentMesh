"""FastAPI application factory for the Project Memory service."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from contextlib import AbstractAsyncContextManager
from typing import Protocol

from fastapi import FastAPI
from fastapi.responses import JSONResponse, PlainTextResponse

from shrimpcrab.memory.api.health import health_router
from shrimpcrab.memory.api.jobs import (
    has_valid_service_token,
    is_jobs_api_path,
    jobs_router,
)
from shrimpcrab.memory.api.search import (
    is_search_api_path,
    search_router,
)
from shrimpcrab.memory.api.projects import (
    is_projects_api_path,
    projects_router,
)
from shrimpcrab.memory.api.reviews import (
    is_reviews_api_path,
    reviews_router,
)
from shrimpcrab.memory.config import API_VERSION
from shrimpcrab.memory.metrics import METRICS, REGISTRY, MetricRegistry
from shrimpcrab.memory.metrics import ProjectMemoryMetrics
from shrimpcrab.memory.repositories.jobs import JobRepository
from shrimpcrab.memory.repositories.reviews import (
    ProjectDeletionRepository,
    ReviewRepository,
)
from shrimpcrab.memory.retrieval.service import MemoryRetrievalService


class ReadinessDependency(Protocol):
    name: str

    def check(self) -> None: ...


class ReadinessChecker:
    def __init__(self, dependencies: Iterable[ReadinessDependency]) -> None:
        self._dependencies = tuple(dependencies)

    def check(self) -> dict[str, str]:
        results: dict[str, str] = {}
        for dependency in self._dependencies:
            try:
                dependency.check()
            except Exception:
                results[dependency.name] = "failed"
            else:
                results[dependency.name] = "ok"
        return results


def create_app(
    *,
    job_repository: JobRepository | None = None,
    retrieval_service: MemoryRetrievalService | None = None,
    review_repository: ReviewRepository | None = None,
    project_deletion_repository: ProjectDeletionRepository | None = None,
    service_token: str = "",
    search_timeout_seconds: float = 0.75,
    readiness: ReadinessChecker | None = None,
    metric_registry: MetricRegistry = REGISTRY,
    metrics: ProjectMemoryMetrics = METRICS,
    lifespan: Callable[
        [FastAPI], AbstractAsyncContextManager[None]
    ]
    | None = None,
) -> FastAPI:
    if search_timeout_seconds <= 0:
        raise ValueError("search timeout must be positive")
    app = FastAPI(
        title="ShrimpCrab Project Memory",
        version=API_VERSION,
        lifespan=lifespan,
    )
    app.state.job_repository = job_repository
    app.state.retrieval_service = retrieval_service
    app.state.review_repository = review_repository
    app.state.project_deletion_repository = project_deletion_repository
    app.state.service_token = service_token
    app.state.search_timeout_seconds = search_timeout_seconds
    app.state.readiness = readiness
    app.state.metrics = metrics

    @app.middleware("http")
    async def authenticate_internal_api(request, call_next):
        is_authenticated_path = is_jobs_api_path(
            request.url.path
        ) or is_search_api_path(request.url.path) or is_reviews_api_path(
            request.url.path
        ) or is_projects_api_path(request.url.path)
        if is_authenticated_path and not has_valid_service_token(
            request.headers.get("Authorization"),
            request.app.state.service_token,
        ):
            response = JSONResponse(
                status_code=401,
                content={"detail": "Unauthorized"},
                headers={"WWW-Authenticate": "Bearer"},
            )
        else:
            response = await call_next(request)
        if (
            request.method == "POST"
            and request.url.path == "/internal/v1/curation-jobs"
        ):
            metrics.outbox_delivery.labels(
                status=(
                    "accepted"
                    if response.status_code == 202
                    else "rejected"
                ),
                error_class=(
                    "none"
                    if response.status_code == 202
                    else f"http_{response.status_code}"
                ),
            ).inc()
        return response

    app.include_router(health_router)
    app.include_router(jobs_router)
    app.include_router(search_router)
    app.include_router(reviews_router)
    app.include_router(projects_router)

    @app.get("/metrics", include_in_schema=False)
    def metrics_endpoint() -> PlainTextResponse:
        return PlainTextResponse(
            metric_registry.render(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    return app
