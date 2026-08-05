"""Adapters from shared backend configuration to the memory subsystem."""

from __future__ import annotations

import asyncio
from typing import Any

from shrimpcrab.config import Settings as BackendSettings
from shrimpcrab.memory.config import Settings as ProjectMemorySettings
from shrimpcrab.memory.contracts import MemorySearchRequest, MemorySearchResponse


def settings_from_backend(
    backend: BackendSettings,
    memory: ProjectMemorySettings | None = None,
) -> ProjectMemorySettings:
    """Reuse the canonical PostgreSQL DSN while honoring memory-specific env."""

    configured = memory or ProjectMemorySettings()
    database_url = configured.database_url or _sync_psycopg_dsn(
        backend.database.dsn.get_secret_value()
    )
    service_token = (
        configured.service_token
        or backend.memory.service_token.get_secret_value()
    )
    return configured.model_copy(
        update={"database_url": database_url, "service_token": service_token}
    )


def _sync_psycopg_dsn(value: str) -> str:
    if value.startswith("postgresql+psycopg://"):
        return "postgresql://" + value.removeprefix("postgresql+psycopg://")
    return value


class LazyMemoryRetrieval:
    """Initialize the synchronous memory runtime on first bounded retrieval."""

    def __init__(self, backend: BackendSettings) -> None:
        self._backend = backend
        self._lock = asyncio.Lock()
        self._runtime: Any = None
        self._service: Any = None

    async def search(
        self,
        request: MemorySearchRequest,
        *,
        deadline_seconds: float = 0.75,
    ) -> MemorySearchResponse:
        await self._ensure()
        return await self._service.search(
            request, deadline_seconds=deadline_seconds
        )

    async def _ensure(self) -> None:
        if self._service is not None:
            return
        async with self._lock:
            if self._service is not None:
                return
            from shrimpcrab.memory.repositories.search import SearchRepository
            from shrimpcrab.memory.retrieval.service import MemoryRetrievalService
            from shrimpcrab.memory.retrieval.selector import (
                selector_from_settings,
            )
            from shrimpcrab.memory.runtime import build_runtime

            configured = settings_from_backend(self._backend)
            configured.require_selector_runtime()
            runtime = await asyncio.to_thread(build_runtime, configured)
            self._runtime = runtime
            self._service = MemoryRetrievalService(
                SearchRepository(
                    runtime.database,
                    default_embedding_generation=(
                        configured.new_project_embedding_generation
                    ),
                ),
                runtime.embeddings,
                selector=selector_from_settings(configured),
                selector_max_selected=configured.selector_max_selected,
                mode=configured.retrieval_mode,
            )

    def close(self) -> None:
        if self._runtime is not None:
            self._runtime.close()
