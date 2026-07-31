"""Authenticated internal review-list and resolution API."""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request, status

from shrimpcrab.memory.contracts import (
    ReviewItemResponse,
    ReviewListResponse,
    ReviewResolutionRequest,
    ReviewResolutionResponse,
)
from shrimpcrab.memory.repositories.reviews import (
    ProjectDeletedError,
    ReviewConflictError,
    ReviewNotFoundError,
    ReviewRepository,
)
from shrimpcrab.memory.metrics import METRICS


REVIEWS_API_PATH = "/internal/v1/reviews"
reviews_router = APIRouter(prefix=REVIEWS_API_PATH)


def is_reviews_api_path(path: str) -> bool:
    return path == REVIEWS_API_PATH or path.startswith(
        f"{REVIEWS_API_PATH}/"
    )


def _repository(request: Request) -> ReviewRepository:
    repository = getattr(request.app.state, "review_repository", None)
    if repository is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE
        )
    return repository


@reviews_router.get("", response_model=ReviewListResponse)
def list_reviews(
    request: Request,
    user_id: str = Query(alias="userId", min_length=1),
    project_id: str = Query(alias="projectId", min_length=1),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
) -> ReviewListResponse:
    try:
        return _repository(request).list_pending(
            user_id=user_id,
            project_id=project_id,
            limit=limit,
            offset=offset,
        )
    except ProjectDeletedError:
        raise HTTPException(status_code=status.HTTP_410_GONE) from None


@reviews_router.get("/{review_id}", response_model=ReviewItemResponse)
def get_review(
    review_id: UUID,
    request: Request,
    user_id: str = Query(alias="userId", min_length=1),
    project_id: str = Query(alias="projectId", min_length=1),
) -> ReviewItemResponse:
    try:
        return _repository(request).get(
            review_id, user_id=user_id, project_id=project_id
        )
    except ReviewNotFoundError:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND) from None
    except ProjectDeletedError:
        raise HTTPException(status_code=status.HTTP_410_GONE) from None


@reviews_router.post(
    "/{review_id}/resolve",
    response_model=ReviewResolutionResponse,
)
def resolve_review(
    review_id: UUID,
    body: ReviewResolutionRequest,
    request: Request,
) -> ReviewResolutionResponse:
    try:
        response = _repository(request).resolve(review_id, body)
        METRICS.review_resolutions.labels(
            operation=body.resolution
        ).inc()
        return response
    except ReviewNotFoundError:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND) from None
    except ReviewConflictError as error:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(error),
        ) from None
    except ProjectDeletedError:
        raise HTTPException(status_code=status.HTTP_410_GONE) from None
