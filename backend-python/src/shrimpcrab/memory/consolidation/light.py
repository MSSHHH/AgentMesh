"""Lightweight Claude Code-style auto-dream consolidation.

Periodic, gate-controlled, deterministic pass: archive duplicate active
versions under the same topic (keep the newest) so the memory store stays
convergent. No LLM planning, no drift signals, no content rewriting, and
no embedding generation - this is the cheap always-on maintenance loop.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import logging
from time import monotonic

from shrimpcrab.memory.consolidation.repository import (
    ConsolidationRepository,
)
from shrimpcrab.memory.metrics import METRICS, structured_log
from shrimpcrab.memory.repositories.search import TenantScope


logger = logging.getLogger("project_memory.dream_light")


class LightDreamRunner:
    """Gate, deduplicate, and mark projects consolidated (no LLM)."""

    def __init__(
        self,
        repository: ConsolidationRepository,
        *,
        enabled: bool = True,
        min_interval_hours: int = 24,
        min_executions: int = 5,
        poll_seconds: float = 300.0,
    ) -> None:
        if min_interval_hours < 1 or min_executions < 1:
            raise ValueError("dream gates must be positive")
        self._repository = repository
        self._enabled = enabled
        self._min_interval_hours = min_interval_hours
        self._min_executions = min_executions
        self._poll_seconds = poll_seconds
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
        )
        for scope in due:
            try:
                await self.consolidate_project(scope, now=stamp)
            except Exception as error:
                METRICS.dream_runs.labels(status="failed").inc()
                logger.warning(
                    structured_log(
                        "dream_light_project_failed",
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
        archived = await asyncio.to_thread(
            self._dedupe_project,
            scope,
            stamp=stamp,
        )
        METRICS.dream_runs.labels(status="completed").inc()
        if archived:
            METRICS.dream_operations.labels(
                operation="archive", status="applied"
            ).inc(archived)
        logger.info(
            structured_log(
                "dream_light_project_completed",
                user_id=scope.user_id,
                project_id=scope.project_id,
                archived=archived,
            )
        )

    def _dedupe_project(
        self,
        scope: TenantScope,
        *,
        stamp: datetime,
    ) -> int:
        with self._repository._database.transaction() as connection:
            # 1) 归档同 topic 多条 active 中的非最新版本（历史可追溯）
            archived = connection.execute(
                """
                WITH ranked AS (
                  SELECT v.id AS version_id,
                         e.topic_key,
                         ROW_NUMBER() OVER (
                           PARTITION BY e.topic_key
                           ORDER BY v.valid_from DESC, v.id DESC
                         ) AS rn
                  FROM memory_versions AS v
                  JOIN memory_entries AS e
                    ON e.id = v.memory_id
                   AND e.user_id = v.user_id
                   AND e.project_id = v.project_id
                  WHERE e.user_id = %(user_id)s
                    AND e.project_id = %(project_id)s
                    AND e.status = 'active'
                    AND v.valid_to IS NULL
                )
                UPDATE memory_versions AS v
                SET valid_to = %(stamp)s
                FROM ranked AS r
                WHERE v.id = r.version_id
                  AND r.rn > 1
                """,
                {
                    "user_id": scope.user_id,
                    "project_id": scope.project_id,
                    "stamp": stamp,
                },
            ).rowcount
            # 2) 收敛 entry.current_version_id 到最新 active 版本
            connection.execute(
                """
                WITH latest AS (
                  SELECT e.id AS memory_id,
                         v.id AS version_id,
                         ROW_NUMBER() OVER (
                           PARTITION BY e.id
                           ORDER BY v.valid_from DESC, v.id DESC
                         ) AS rn
                  FROM memory_versions AS v
                  JOIN memory_entries AS e
                    ON e.id = v.memory_id
                   AND e.user_id = v.user_id
                   AND e.project_id = v.project_id
                  WHERE e.user_id = %(user_id)s
                    AND e.project_id = %(project_id)s
                    AND e.status = 'active'
                    AND v.valid_to IS NULL
                )
                UPDATE memory_entries AS e
                SET current_version_id = latest.version_id,
                    updated_at = now()
                FROM latest
                WHERE e.id = latest.memory_id
                  AND latest.rn = 1
                  AND e.current_version_id IS DISTINCT FROM
                      latest.version_id
                """,
                {
                    "user_id": scope.user_id,
                    "project_id": scope.project_id,
                },
            )
            # 3) 标记 consolidated，避免下一轮重复处理
            connection.execute(
                """
                UPDATE project_memory_state
                SET last_consolidated_at = %(stamp)s,
                    updated_at = now()
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "user_id": scope.user_id,
                    "project_id": scope.project_id,
                    "stamp": stamp,
                },
            )
        return int(archived)
