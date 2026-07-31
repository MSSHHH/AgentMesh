"""Authenticated Project Memory hybrid-search API."""

from __future__ import annotations

import asyncio
from time import perf_counter

from fastapi import APIRouter, HTTPException, Request, status
import psycopg
from psycopg_pool import PoolTimeout

from shrimpcrab.memory.contracts import (
    MemorySearchRequest,
    MemorySearchResponse,
)
from shrimpcrab.memory.curation.embedding import EmbeddingError
from shrimpcrab.memory.embedding_registry import (
    EmbeddingGenerationUnavailable,
)
from shrimpcrab.memory.repositories.search import EmbeddingGenerationMismatch
from shrimpcrab.memory.repositories.reviews import ProjectDeletedError
from shrimpcrab.memory.retrieval.packing import (
    TokenizerUnavailable,
    UnknownTokenizerProfile,
)
from shrimpcrab.memory.retrieval.service import MemoryRetrievalService


SEARCH_API_PATH = "/internal/v1/memories/search"
search_router = APIRouter()


def is_search_api_path(path: str) -> bool:
    return path == SEARCH_API_PATH


def _service(request: Request) -> MemoryRetrievalService:
    service = getattr(request.app.state, "retrieval_service", None)
    if service is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE
        )
    return service


@search_router.post(
    SEARCH_API_PATH,
    response_model=MemorySearchResponse,
)
async def search_memories(
    body: MemorySearchRequest,
    request: Request,
) -> MemorySearchResponse:
    timeout_seconds = request.app.state.search_timeout_seconds
    started_at = perf_counter()
    try:
        async with asyncio.timeout(timeout_seconds):
            response = await _service(request).search(
                body,
                deadline_seconds=timeout_seconds,
            )
        _record_search(request, started_at, status_name="success")
        return response
    except TimeoutError:
        _record_search(
            request,
            started_at,
            status_name="degraded",
            degraded_reason="timeout",
        )
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail="Project Memory search timed out",
        ) from None
    except UnknownTokenizerProfile:
        _record_search(request, started_at, status_name="rejected")
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Unsupported target tokenizer",
        ) from None
    except TokenizerUnavailable:
        _record_search(
            request,
            started_at,
            status_name="degraded",
            degraded_reason="tokenizer_unavailable",
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Project Memory retrieval is unavailable",
        ) from None
    except EmbeddingGenerationUnavailable:
        _record_search(
            request,
            started_at,
            status_name="degraded",
            degraded_reason="embedding_generation_unavailable",
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Project Memory retrieval is unavailable",
        ) from None
    except (EmbeddingError, EmbeddingGenerationMismatch):
        _record_search(
            request,
            started_at,
            status_name="degraded",
            degraded_reason="embedding_provider_error",
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Project Memory retrieval is unavailable",
        ) from None
    except (
        psycopg.OperationalError,
        psycopg.InterfaceError,
        PoolTimeout,
    ):
        _record_search(
            request,
            started_at,
            status_name="degraded",
            degraded_reason="database_unavailable",
        )
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Project Memory retrieval is unavailable",
        ) from None
    except ProjectDeletedError:
        _record_search(request, started_at, status_name="rejected")
        raise HTTPException(status_code=status.HTTP_410_GONE) from None


def _record_search(
    request: Request,
    started_at: float,
    *,
    status_name: str,
    degraded_reason: str | None = None,
) -> None:
    metrics = request.app.state.metrics
    metrics.search_duration.labels(status=status_name).observe(
        max(0.0, perf_counter() - started_at)
    )
    if degraded_reason is not None:
        metrics.search_degraded.labels(
            error_class=degraded_reason
        ).inc()
