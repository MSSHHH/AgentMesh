"""Auto-dream consolidation runner (Claude Code style, four phases)."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
import logging
from time import monotonic
from typing import Sequence
from uuid import uuid4

from shrimpcrab.memory.consolidation.models import (
    ConsolidationOperation,
    EmbeddingInput,
)
from shrimpcrab.memory.consolidation.planner import DreamPlanner
from shrimpcrab.memory.consolidation.repository import (
    ConsolidationRepository,
)
from shrimpcrab.memory.embedding_registry import (
    EmbeddingGenerationUnavailable,
)
from shrimpcrab.memory.embedding_registry import EmbeddingProviderRegistry
from shrimpcrab.memory.metrics import METRICS, structured_log
from shrimpcrab.memory.repositories.search import TenantScope


logger = logging.getLogger("project_memory.dream")


class DreamRunner:
    """Gate, orchestrate, and apply auto-dream consolidation per Project."""

    def __init__(
        self,
        repository: ConsolidationRepository,
        planner: DreamPlanner,
        embeddings: EmbeddingProviderRegistry,
        *,
        enabled: bool = True,
        min_interval_hours: int = 24,
        min_executions: int = 5,
        drift_days: int = 30,
        batch_limit: int = 200,
        max_operations: int = 50,
        poll_seconds: float = 300.0,
        default_embedding_generation: int = 1,
    ) -> None:
        if min_interval_hours < 1 or min_executions < 1 or drift_days < 1:
            raise ValueError("dream gates must be positive")
        if batch_limit < 1 or max_operations < 1 or poll_seconds < 0:
            raise ValueError("dream limits and poll interval must be positive")
        self._repository = repository
        self._planner = planner
        self._embeddings = embeddings
        self._enabled = enabled
        self._min_interval_hours = min_interval_hours
        self._min_executions = min_executions
        self._drift_days = drift_days
        self._batch_limit = batch_limit
        self._max_operations = max_operations
        self._poll_seconds = poll_seconds
        self._default_embedding_generation = default_embedding_generation
        self._last_attempt = 0.0

    async def maybe_consolidate(
        self,
        *,
        now: datetime | None = None,
    ) -> None:
        """Run due-project passes, throttled by the poll interval."""

        if not self._enabled:
            return
        current = monotonic()
        if current - self._last_attempt < self._poll_seconds:
            return
        self._last_attempt = current
        stamp = now or datetime.now(UTC)
        due = await asyncio.to_thread(
            self._repository.due_projects,
            now=stamp,
            min_interval_hours=self._min_interval_hours,
            min_executions=self._min_executions,
            limit=self._batch_limit,
        )
        for scope in due:
            try:
                await self.consolidate_project(scope, now=stamp)
            except Exception as error:
                METRICS.dream_runs.labels(status="failed").inc()
                logger.warning(
                    structured_log(
                        "dream_project_failed",
                        user_id=scope.user_id,
                        project_id=scope.project_id,
                        error_class=type(error).__name__,
                    )
                )

    async def consolidate_project(
        self,
        scope: TenantScope,
        *,
        now: datetime | None = None,
    ) -> None:
        stamp = now or datetime.now(UTC)
        snapshot = await asyncio.to_thread(
            self._repository.snapshot,
            scope,
            limit=self._batch_limit,
        )
        signals = await asyncio.to_thread(
            self._repository.gather_drift,
            scope,
            snapshot=snapshot,
            drift_days=self._drift_days,
            now=stamp,
        )
        plan = await self._planner.plan(
            project_context=(
                f"Project {scope.project_id} has {len(snapshot)} active "
                f"memories; {len(signals)} drift signals detected."
            ),
            memories=snapshot,
            signals=signals,
            max_operations=self._max_operations,
        )
        operations, embeddings = await self._resolve_operations(
            scope,
            plan.operations,
            stamp=stamp,
        )
        result = await asyncio.to_thread(
            self._repository.apply_plan,
            scope,
            operations,
            embeddings,
            now=stamp,
        )
        METRICS.dream_runs.labels(status="completed").inc()
        for operation in operations:
            METRICS.dream_operations.labels(
                operation=operation.op, status="applied"
            ).inc()
        logger.info(
            structured_log(
                "dream_project_completed",
                user_id=scope.user_id,
                project_id=scope.project_id,
                applied=result.applied,
                skipped=result.skipped,
                revision=result.project_revision,
            )
        )

    async def _resolve_operations(
        self,
        scope: TenantScope,
        operations: Sequence[ConsolidationOperation],
        *,
        stamp: datetime,
    ) -> tuple[tuple[ConsolidationOperation, ...], dict[str, EmbeddingInput]]:
        if not operations:
            return (), {}
        state = await asyncio.to_thread(self._repository.state, scope)
        generation = state.embedding_generation
        try:
            provider = self._embeddings.require(generation)
        except EmbeddingGenerationUnavailable:
            return tuple(operations), {}
        resolved: list[ConsolidationOperation] = []
        embeddings: dict[str, EmbeddingInput] = {}
        for operation in operations:
            if operation.op not in {"merge", "supersede"}:
                resolved.append(operation)
                continue
            if not operation.content.strip():
                continue
            try:
                vectors = await provider.embed_texts([operation.content])
            except Exception:
                METRICS.dream_operations.labels(
                    operation=operation.op, status="embedding_failed"
                ).inc()
                continue
            if (
                not isinstance(vectors, list)
                or not vectors
                or not isinstance(vectors[0], (list, tuple))
            ):
                METRICS.dream_operations.labels(
                    operation=operation.op, status="embedding_failed"
                ).inc()
                continue
            new_version_id = operation.new_version_id or str(uuid4())
            embeddings[new_version_id] = EmbeddingInput(
                generation=generation,
                model=provider.model,
                dimension=provider.dimension,
                vector=tuple(float(value) for value in vectors[0]),
            )
            resolved.append(
                replace(operation, new_version_id=new_version_id)
            )
        return tuple(resolved), embeddings
