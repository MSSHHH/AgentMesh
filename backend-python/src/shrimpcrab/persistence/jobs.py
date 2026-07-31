"""Durable background-job queue with exclusive expiring leases."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.durability_models import BackgroundJob
from shrimpcrab.principal import Principal


class JobStatus(StrEnum):
    QUEUED = "queued"
    RETRY = "retry"
    LEASED = "leased"
    COMPLETED = "completed"
    DEAD = "dead"


class FailureClass(StrEnum):
    RETRYABLE = "retryable"
    NON_RETRYABLE = "non-retryable"


class LostLeaseError(RuntimeError):
    """The caller no longer owns the job activation."""


@dataclass(frozen=True, slots=True)
class JobLease:
    """Opaque proof that one worker owns one job activation."""

    job_id: str
    token: str
    attempt: int
    expires_at: datetime


class JobRepository:
    """PostgreSQL queue operations; the caller owns transaction boundaries."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def enqueue(
        self,
        principal: Principal,
        *,
        queue: str,
        kind: str,
        payload: dict[str, Any],
        priority: int = 0,
        max_attempts: int = 3,
        available_at: datetime | None = None,
    ) -> BackgroundJob:
        if not queue or not kind:
            raise ValueError("queue and kind are required")
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        job = BackgroundJob(
            id=uuid.uuid4().hex,
            tenant_id=principal.user_id,
            queue=queue,
            kind=kind,
            payload=payload,
            status=JobStatus.QUEUED,
            priority=priority,
            available_at=available_at or datetime.now(UTC),
            attempt=0,
            max_attempts=max_attempts,
            recovery_count=0,
        )
        self.session.add(job)
        await self.session.flush()
        return job

    async def acquire(
        self,
        *,
        queue: str,
        worker_id: str,
        limit: int,
        lease_seconds: int,
    ) -> list[JobLease]:
        if limit < 1 or lease_seconds < 1:
            raise ValueError("limit and lease_seconds must be positive")
        now = datetime.now(UTC)
        jobs = (
            await self.session.scalars(
                select(BackgroundJob)
                .where(
                    BackgroundJob.queue == queue,
                    BackgroundJob.status.in_((JobStatus.QUEUED, JobStatus.RETRY)),
                    BackgroundJob.available_at <= now,
                )
                .order_by(
                    BackgroundJob.priority.desc(),
                    BackgroundJob.available_at,
                    BackgroundJob.id,
                )
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        ).all()
        leases: list[JobLease] = []
        for job in jobs:
            token = uuid.uuid4().hex
            expires_at = now + timedelta(seconds=lease_seconds)
            job.status = JobStatus.LEASED
            job.attempt += 1
            job.lease_owner = worker_id
            job.lease_token = token
            job.lease_expires_at = expires_at
            job.heartbeat_at = now
            leases.append(JobLease(job.id, token, job.attempt, expires_at))
        await self.session.flush()
        return leases

    async def heartbeat(self, lease: JobLease, *, lease_seconds: int) -> JobLease:
        job = await self._locked_lease(lease)
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=lease_seconds)
        job.heartbeat_at = now
        job.lease_expires_at = expires_at
        await self.session.flush()
        return JobLease(job.id, lease.token, job.attempt, expires_at)

    async def complete(self, lease: JobLease, *, result: dict[str, Any]) -> None:
        job = await self._locked_lease(lease)
        now = datetime.now(UTC)
        job.status = JobStatus.COMPLETED
        job.result = result
        job.completed_at = now
        self._clear_lease(job)
        await self.session.flush()

    async def fail(
        self,
        lease: JobLease,
        *,
        classification: FailureClass,
        error_code: str,
        error_detail: str,
        retry_delay_seconds: int = 0,
    ) -> JobStatus:
        job = await self._locked_lease(lease)
        job.error_code = error_code
        job.error_detail = error_detail
        now = datetime.now(UTC)
        if classification is FailureClass.RETRYABLE and job.attempt < job.max_attempts:
            job.status = JobStatus.RETRY
            job.available_at = now + timedelta(seconds=retry_delay_seconds)
        else:
            job.status = JobStatus.DEAD
            job.completed_at = now
        self._clear_lease(job)
        await self.session.flush()
        return JobStatus(job.status)

    async def recover_expired(self, *, queue: str, limit: int = 100) -> tuple[int, int]:
        now = datetime.now(UTC)
        jobs = (
            await self.session.scalars(
                select(BackgroundJob)
                .where(
                    BackgroundJob.queue == queue,
                    BackgroundJob.status == JobStatus.LEASED,
                    BackgroundJob.lease_expires_at <= now,
                )
                .order_by(BackgroundJob.lease_expires_at, BackgroundJob.id)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        ).all()
        retried = 0
        dead = 0
        for job in jobs:
            job.recovery_count += 1
            job.error_code = "lease-expired"
            if job.attempt < job.max_attempts:
                job.status = JobStatus.RETRY
                job.available_at = now
                retried += 1
            else:
                job.status = JobStatus.DEAD
                job.completed_at = now
                dead += 1
            self._clear_lease(job)
        await self.session.flush()
        return retried, dead

    async def _locked_lease(self, lease: JobLease) -> BackgroundJob:
        job = await self.session.scalar(
            select(BackgroundJob).where(BackgroundJob.id == lease.job_id).with_for_update()
        )
        now = datetime.now(UTC)
        if (
            job is None
            or job.status != JobStatus.LEASED
            or job.lease_token != lease.token
            or job.lease_expires_at is None
            or job.lease_expires_at <= now
        ):
            raise LostLeaseError("job lease is absent, stale, or expired")
        return job

    @staticmethod
    def _clear_lease(job: BackgroundJob) -> None:
        job.lease_owner = None
        job.lease_token = None
        job.lease_expires_at = None
        job.heartbeat_at = None
