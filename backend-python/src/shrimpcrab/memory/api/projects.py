"""Authenticated internal idempotent Project-memory deletion API."""

from __future__ import annotations

from fastapi import APIRouter, Header, HTTPException, Request, Response, status

from shrimpcrab.memory.contracts import ProjectMemoryDeletionRequest
from shrimpcrab.memory.repositories.reviews import (
    ProjectDeletionConflictError,
    ProjectDeletionRepository,
)


PROJECTS_API_PREFIX = "/internal/v1/projects"
projects_router = APIRouter(prefix=PROJECTS_API_PREFIX)


def is_projects_api_path(path: str) -> bool:
    return path.startswith(f"{PROJECTS_API_PREFIX}/") and path.endswith(
        "/memories"
    )


def _repository(request: Request) -> ProjectDeletionRepository:
    repository = getattr(
        request.app.state, "project_deletion_repository", None
    )
    if repository is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE
        )
    return repository


@projects_router.delete("/{project_id}/memories", status_code=204)
def delete_project_memories(
    project_id: str,
    body: ProjectMemoryDeletionRequest,
    request: Request,
    idempotency_key: str = Header(alias="Idempotency-Key"),
) -> Response:
    if project_id != body.project_id:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="path projectId must match request body",
        )
    try:
        _repository(request).delete(
            idempotency_key=idempotency_key,
            request=body,
        )
    except ProjectDeletionConflictError as error:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(error),
        ) from None
    return Response(status_code=status.HTTP_204_NO_CONTENT)
