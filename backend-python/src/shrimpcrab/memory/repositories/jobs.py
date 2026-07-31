"""Durable curation-job persistence and lease transitions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from shrimpcrab.memory.contracts import (
    CurationJobRequest,
    curation_job_idempotency_key,
)
from shrimpcrab.memory.db import Database, lock_project_write
from shrimpcrab.memory.repositories.reviews import ProjectDeletedError


DEFAULT_LEASE_SECONDS = 60
HEARTBEAT_INTERVAL_SECONDS = 20
MAX_JOB_ATTEMPTS = 5
INITIAL_RETRY_DELAY_SECONDS = 5
MAX_RETRY_DELAY_SECONDS = 300


@dataclass(frozen=True)
class MemoryJob:
    id: UUID
    idempotency_key: str
    user_id: str
    project_id: str
    execution_id: str
    workflow_completed_at: datetime
    curator_version: str
    manifest: dict[str, Any]
    status: str
    stage: str
    stage_timings: dict[str, Any]
    extraction_checkpoint: dict[str, Any] | None
    attempt_count: int
    available_at: datetime
    lease_owner: str | None
    lease_expires_at: datetime | None
    last_error_code: str | None
    last_error_message: str | None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None

    @classmethod
    def from_row(cls, row: Any) -> "MemoryJob":
        return cls(**row._asdict())


class IdempotencyConflictError(ValueError):
    """The logical job already exists with different request data."""


class JobRepository:
    def __init__(
        self,
        database: Database,
        *,
        max_attempts: int = MAX_JOB_ATTEMPTS,
        retry_initial_seconds: int = INITIAL_RETRY_DELAY_SECONDS,
        retry_max_seconds: int = MAX_RETRY_DELAY_SECONDS,
    ) -> None:
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        if (
            retry_initial_seconds <= 0
            or retry_max_seconds <= 0
            or retry_initial_seconds > retry_max_seconds
        ):
            raise ValueError("retry delay bounds are invalid")
        self._database = database
        self._max_attempts = max_attempts
        self._retry_initial_seconds = retry_initial_seconds
        self._retry_max_seconds = retry_max_seconds

    def accept(
        self, idempotency_key: str, request: CurationJobRequest
    ) -> MemoryJob:
        expected_key = curation_job_idempotency_key(request)
        if idempotency_key != expected_key:
            raise IdempotencyConflictError(
                "idempotency key does not match project, execution, and curator"
            )
        manifest = request.model_dump(mode="json", by_alias=True)
        with self._database.transaction() as connection:
            lock_project_write(
                connection, request.user_id, request.project_id
            )
            deleted = connection.execute(
                """
                SELECT 1
                FROM project_memory_deletions
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                },
            ).fetchone()
            if deleted is not None:
                raise ProjectDeletedError(
                    "Project memory has been deleted"
                )
            row = connection.execute(
                """
                INSERT INTO memory_jobs (
                  id, idempotency_key, user_id, project_id, execution_id,
                  workflow_completed_at, curator_version, manifest,
                  status, stage
                ) VALUES (
                  %(id)s, %(idempotency_key)s, %(user_id)s, %(project_id)s,
                  %(execution_id)s, %(workflow_completed_at)s,
                  %(curator_version)s, %(manifest)s,
                  'pending', 'accepted'
                )
                ON CONFLICT (idempotency_key)
                DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
                WHERE memory_jobs.user_id = EXCLUDED.user_id
                  AND memory_jobs.project_id = EXCLUDED.project_id
                  AND memory_jobs.execution_id = EXCLUDED.execution_id
                  AND memory_jobs.curator_version = EXCLUDED.curator_version
                  AND memory_jobs.manifest = EXCLUDED.manifest
                RETURNING *
                """,
                {
                    "id": uuid4(),
                    "idempotency_key": idempotency_key,
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                    "execution_id": request.execution_id,
                    "workflow_completed_at": (
                        request.workflow_completed_at
                    ),
                    "curator_version": request.curator_version,
                    "manifest": Jsonb(manifest),
                },
            ).fetchone()
        if row is None:
            raise IdempotencyConflictError(
                "idempotency key belongs to a different logical request"
            )
        return MemoryJob.from_row(row)

    def get(
        self,
        job_id: UUID,
        *,
        user_id: str,
        project_id: str,
    ) -> MemoryJob | None:
        with self._database.transaction() as connection:
            row = connection.execute(
                """
                SELECT id, idempotency_key, user_id, project_id,
                       execution_id, workflow_completed_at,
                       curator_version, manifest, status,
                       stage, stage_timings, extraction_checkpoint,
                       attempt_count, available_at,
                       lease_owner, lease_expires_at, last_error_code,
                       last_error_message, created_at, updated_at,
                       completed_at
                FROM memory_jobs
                WHERE id = %(job_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "job_id": job_id,
                    "user_id": user_id,
                    "project_id": project_id,
                },
            ).fetchone()
        return None if row is None else MemoryJob.from_row(row)

    def start_stage(
        self,
        job_id: UUID,
        worker_id: str,
        stage: str,
    ) -> bool:
        with self._database.transaction() as connection:
            if not _lock_job_project_write(connection, job_id):
                return False
            row = connection.execute(
                """
                UPDATE memory_jobs
                SET stage = %(stage)s,
                    stage_timings = stage_timings || jsonb_build_object(
                      CAST(%(stage)s AS text),
                      jsonb_build_object('startedAt', clock_timestamp())
                    ),
                    updated_at = now()
                WHERE id = %(job_id)s
                  AND status = 'processing'
                  AND lease_owner = %(worker_id)s
                  AND lease_expires_at >= now()
                RETURNING id
                """,
                {
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "stage": stage,
                },
            ).fetchone()
        return row is not None

    def finish_stage(
        self,
        job_id: UUID,
        worker_id: str,
        stage: str,
        *,
        duration_ms: float,
    ) -> bool:
        with self._database.transaction() as connection:
            if not _lock_job_project_write(connection, job_id):
                return False
            row = connection.execute(
                """
                UPDATE memory_jobs
                SET stage_timings = stage_timings || jsonb_build_object(
                      CAST(%(stage)s AS text),
                      coalesce(
                        stage_timings -> CAST(%(stage)s AS text),
                        '{}'::jsonb
                      )
                        || jsonb_build_object(
                          'durationMs', %(duration_ms)s,
                          'completedAt', clock_timestamp()
                        )
                    ),
                    updated_at = now()
                WHERE id = %(job_id)s
                  AND status = 'processing'
                  AND lease_owner = %(worker_id)s
                  AND lease_expires_at >= now()
                RETURNING id
                """,
                {
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "stage": stage,
                    "duration_ms": max(duration_ms, 0.0),
                },
            ).fetchone()
        return row is not None

    def claim(
        self,
        worker_id: str,
        *,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
    ) -> MemoryJob | None:
        _require_positive_lease(lease_seconds)
        with self._database.transaction() as connection:
            connection.execute(
                """
                UPDATE memory_jobs
                SET status = 'dead_letter',
                    stage = 'dead_letter',
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    completed_at = now(),
                    updated_at = now()
                WHERE status IN (
                  'pending', 'retry_scheduled', 'processing'
                )
                  AND attempt_count >= %(max_attempts)s
                  AND (
                    lease_expires_at IS NULL
                    OR lease_expires_at < now()
                  )
                """,
                {"max_attempts": self._max_attempts},
            )
            row = connection.execute(
                """
                WITH next_job AS (
                  SELECT id
                  FROM memory_jobs
                  WHERE status IN (
                    'pending', 'retry_scheduled', 'processing'
                  )
                    AND available_at <= now()
                    AND (
                      lease_expires_at IS NULL
                      OR lease_expires_at < now()
                    )
                    AND attempt_count < %(max_attempts)s
                  ORDER BY created_at
                  FOR UPDATE SKIP LOCKED
                  LIMIT 1
                )
                UPDATE memory_jobs
                SET status = 'processing',
                    lease_owner = %(worker_id)s,
                    lease_expires_at = now()
                      + make_interval(secs => %(lease_seconds)s),
                    attempt_count = attempt_count + 1,
                    updated_at = now()
                WHERE id = (SELECT id FROM next_job)
                RETURNING *
                """,
                {
                    "worker_id": worker_id,
                    "lease_seconds": lease_seconds,
                    "max_attempts": self._max_attempts,
                },
            ).fetchone()
        return None if row is None else MemoryJob.from_row(row)

    def heartbeat(
        self,
        job_id: UUID,
        worker_id: str,
        *,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
    ) -> MemoryJob | None:
        _require_positive_lease(lease_seconds)
        with self._database.transaction() as connection:
            if not _lock_job_project_write(connection, job_id):
                return None
            row = connection.execute(
                """
                UPDATE memory_jobs
                SET lease_expires_at = now()
                      + make_interval(secs => %(lease_seconds)s),
                    updated_at = now()
                WHERE id = %(job_id)s
                  AND status = 'processing'
                  AND lease_owner = %(worker_id)s
                  AND lease_expires_at >= now()
                RETURNING *
                """,
                {
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "lease_seconds": lease_seconds,
                },
            ).fetchone()
        return None if row is None else MemoryJob.from_row(row)

    def complete(
        self,
        job_id: UUID,
        worker_id: str,
        *,
        commit_started_at: datetime | None = None,
    ) -> MemoryJob | None:
        with self._database.transaction() as connection:
            if not _lock_job_project_write(connection, job_id):
                return None
            row = connection.execute(
                """
                UPDATE memory_jobs
                SET status = 'completed',
                    stage = 'completed',
                    stage_timings = CASE
                      WHEN CAST(
                        %(commit_started_at)s AS timestamptz
                      ) IS NULL
                      THEN stage_timings
                      ELSE stage_timings || jsonb_build_object(
                        'commit',
                        coalesce(
                          stage_timings -> 'commit', '{}'::jsonb
                        ) || jsonb_build_object(
                          'durationMs',
                          extract(
                            epoch FROM (
                              clock_timestamp() - CAST(
                                %(commit_started_at)s AS timestamptz
                              )
                            )
                          ) * 1000,
                          'completedAt', clock_timestamp()
                        )
                      )
                    END,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    completed_at = now(),
                    updated_at = now()
                WHERE id = %(job_id)s
                  AND status = 'processing'
                  AND lease_owner = %(worker_id)s
                  AND lease_expires_at >= now()
                RETURNING *
                """,
                {
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "commit_started_at": commit_started_at,
                },
            ).fetchone()
        return None if row is None else MemoryJob.from_row(row)

    def fail(
        self,
        job_id: UUID,
        worker_id: str,
        *,
        error_code: str,
        error_message: str,
        retryable: bool = False,
    ) -> MemoryJob | None:
        with self._database.transaction() as connection:
            if not _lock_job_project_write(connection, job_id):
                return None
            current = connection.execute(
                """
                SELECT attempt_count
                FROM memory_jobs
                WHERE id = %(job_id)s
                  AND status = 'processing'
                  AND lease_owner = %(worker_id)s
                  AND lease_expires_at >= now()
                FOR UPDATE
                """,
                {"job_id": job_id, "worker_id": worker_id},
            ).fetchone()
            if current is None:
                return None
            should_retry = (
                retryable and current.attempt_count < self._max_attempts
            )
            status = (
                "retry_scheduled" if should_retry else "dead_letter"
            )
            retry_delay = (
                retry_delay_seconds(
                    current.attempt_count,
                    initial_seconds=self._retry_initial_seconds,
                    maximum_seconds=self._retry_max_seconds,
                )
                if should_retry
                else 0
            )
            row = connection.execute(
                """
                UPDATE memory_jobs
                SET status = %(status)s,
                    stage = %(status)s,
                    available_at = CASE
                      WHEN %(status)s = 'retry_scheduled'
                      THEN now() + make_interval(secs => %(retry_delay)s)
                      ELSE available_at
                    END,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    last_error_code = %(error_code)s,
                    last_error_message = %(error_message)s,
                    completed_at = CASE
                      WHEN %(status)s = 'dead_letter' THEN now()
                      ELSE NULL
                    END,
                    updated_at = now()
                WHERE id = %(job_id)s
                  AND status = 'processing'
                  AND lease_owner = %(worker_id)s
                  AND lease_expires_at >= now()
                RETURNING *
                """,
                {
                    "job_id": job_id,
                    "worker_id": worker_id,
                    "status": status,
                    "retry_delay": retry_delay,
                    "error_code": error_code,
                    "error_message": error_message,
                },
            ).fetchone()
        return None if row is None else MemoryJob.from_row(row)


def _lock_job_project_write(connection: Any, job_id: UUID) -> bool:
    """Acquire the Project fence before any worker-owned job row lock."""

    scope = connection.execute(
        """
        SELECT user_id, project_id
        FROM memory_jobs
        WHERE id = %(job_id)s
        """,
        {"job_id": job_id},
    ).fetchone()
    if scope is None:
        return False
    lock_project_write(connection, scope.user_id, scope.project_id)
    return True


def _require_positive_lease(lease_seconds: int) -> None:
    if lease_seconds <= 0:
        raise ValueError("lease_seconds must be positive")


def retry_delay_seconds(
    attempt_count: int,
    *,
    initial_seconds: int = INITIAL_RETRY_DELAY_SECONDS,
    maximum_seconds: int = MAX_RETRY_DELAY_SECONDS,
) -> int:
    """Return the bounded retry delay after the given failed attempt."""

    if (
        attempt_count <= 0
        or initial_seconds <= 0
        or maximum_seconds <= 0
        or initial_seconds > maximum_seconds
    ):
        raise ValueError("attempt count and retry bounds must be positive")
    if attempt_count >= maximum_seconds.bit_length() + 1:
        return maximum_seconds
    return min(
        initial_seconds * (2 ** (attempt_count - 1)),
        maximum_seconds,
    )
