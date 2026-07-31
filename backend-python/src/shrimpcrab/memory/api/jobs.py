"""Authenticated internal curation-job HTTP API."""

from __future__ import annotations

import secrets
from uuid import UUID

from fastapi import (
    APIRouter,
    Header,
    HTTPException,
    Query,
    Request,
    status,
)

from shrimpcrab.memory.contracts import (
    CurationJobRequest,
    CurationJobResponse,
)
from shrimpcrab.memory.repositories.jobs import (
    IdempotencyConflictError,
    JobRepository,
)
from shrimpcrab.memory.repositories.reviews import ProjectDeletedError


def _repository(request: Request) -> JobRepository:
    repository = getattr(request.app.state, "job_repository", None)
    if repository is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE
        )
    return repository


JOBS_API_PATH = "/internal/v1/curation-jobs"


def is_jobs_api_path(path: str) -> bool:
    return path == JOBS_API_PATH or path.startswith(f"{JOBS_API_PATH}/")


def has_valid_service_token(
    authorization: str | None,
    expected_token: str,
) -> bool:
    supplied_token = ""
    if authorization and authorization.startswith("Bearer "):
        supplied_token = authorization.removeprefix("Bearer ")
    matches = secrets.compare_digest(supplied_token, expected_token)
    return bool(expected_token) and bool(supplied_token) and matches


jobs_router = APIRouter(prefix=JOBS_API_PATH)


@jobs_router.post(
    "",
    response_model=CurationJobResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def accept_job(
    body: CurationJobRequest,
    request: Request,
    idempotency_key: str = Header(alias="Idempotency-Key"),
) -> CurationJobResponse:
    try:
        job = _repository(request).accept(idempotency_key, body)
    except IdempotencyConflictError as error:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(error),
        ) from None
    except ProjectDeletedError:
        raise HTTPException(status_code=status.HTTP_410_GONE) from None
    return CurationJobResponse(
        job_id=str(job.id),
        status=job.status,
        user_id=job.user_id,
        project_id=job.project_id,
        execution_id=job.execution_id,
        curator_version=job.curator_version,
    )


@jobs_router.get(
    "/{job_id}",
    response_model=CurationJobResponse,
)
def inspect_job(
    job_id: UUID,
    request: Request,
    user_id: str = Query(alias="userId", min_length=1),
    project_id: str = Query(alias="projectId", min_length=1),
) -> CurationJobResponse:
    job = _repository(request).get(
        job_id,
        user_id=user_id,
        project_id=project_id,
    )
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND)
    return CurationJobResponse(
        job_id=str(job.id),
        status=job.status,
        user_id=job.user_id,
        project_id=job.project_id,
        execution_id=job.execution_id,
        curator_version=job.curator_version,
    )
