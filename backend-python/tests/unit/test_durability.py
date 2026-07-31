"""Outbox and job input-boundary tests."""

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.durability_models import BackgroundJob
from shrimpcrab.persistence.jobs import (
    FailureClass,
    JobLease,
    JobRepository,
    JobStatus,
    LostLeaseError,
)
from shrimpcrab.persistence.models import Base
from shrimpcrab.persistence.outbox import OutboxWriter
from shrimpcrab.principal import Principal


class ScalarRows:
    """Small SQLAlchemy ScalarResult test double."""

    def __init__(self, rows: list[Any]) -> None:
        self.rows = rows

    def all(self) -> list[Any]:
        return self.rows


@pytest.mark.unit
def test_durable_dispatch_queries_have_partial_indexes() -> None:
    jobs = Base.metadata.tables["workflow_runtime.background_jobs"]
    outbox = Base.metadata.tables["control_plane.outbox_events"]

    assert {
        "ix_background_jobs_available",
        "ix_background_jobs_lease_expiry",
        "ix_background_jobs_tenant_created",
    } == {index.name for index in jobs.indexes}
    assert "ix_outbox_available_unpublished" in {
        index.name for index in outbox.indexes
    }


def session_double() -> Any:
    session = AsyncMock(spec=AsyncSession)
    session.add = Mock()
    session.flush = AsyncMock()
    session.delete = AsyncMock()
    return session


def job(*, attempt: int = 0, max_attempts: int = 3) -> BackgroundJob:
    now = datetime.now(UTC)
    return BackgroundJob(
        id=f"job-{attempt}-{max_attempts}",
        tenant_id="fixture-user",
        queue="workflow",
        kind="fixture",
        payload={},
        status=JobStatus.QUEUED,
        priority=0,
        available_at=now,
        attempt=attempt,
        max_attempts=max_attempts,
        recovery_count=0,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outbox_requires_complete_event_identity() -> None:
    with pytest.raises(ValueError, match="required"):
        await OutboxWriter().enqueue(
            AsyncMock(spec=AsyncSession),
            Principal("fixture-user"),
            aggregate_type="project",
            aggregate_id="",
            topic="project.changed",
            payload={},
            dedupe_key="fixture",
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outbox_stages_event_without_committing() -> None:
    session = session_double()

    event = await OutboxWriter().enqueue(
        session,
        Principal("fixture-user"),
        aggregate_type="project",
        aggregate_id="project-one",
        topic="project.created",
        payload={"id": "project-one"},
        dedupe_key="project-created:project-one",
        headers={"trace": "fixture"},
    )

    assert event.tenant_id == "fixture-user"
    assert event.headers == {"trace": "fixture"}
    session.add.assert_called_once_with(event)
    session.flush.assert_awaited_once()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_job_enqueue_validates_kind_and_attempts() -> None:
    repository = JobRepository(AsyncMock(spec=AsyncSession))
    principal = Principal("fixture-user")

    with pytest.raises(ValueError, match="queue and kind"):
        await repository.enqueue(principal, queue="", kind="fixture", payload={})
    with pytest.raises(ValueError, match="max_attempts"):
        await repository.enqueue(
            principal,
            queue="workflow",
            kind="fixture",
            payload={},
            max_attempts=0,
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_job_enqueue_and_skip_locked_acquire() -> None:
    session = session_double()
    repository = JobRepository(session)
    principal = Principal("fixture-user")

    enqueued = await repository.enqueue(
        principal,
        queue="workflow",
        kind="fixture",
        payload={"ok": True},
        priority=2,
    )
    assert enqueued.status == JobStatus.QUEUED
    session.scalars.return_value = ScalarRows([enqueued])

    leases = await repository.acquire(
        queue="workflow",
        worker_id="worker-one",
        limit=1,
        lease_seconds=30,
    )

    assert len(leases) == 1
    assert enqueued.status == JobStatus.LEASED
    assert enqueued.lease_owner == "worker-one"
    assert enqueued.attempt == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_job_acquire_validates_limits() -> None:
    repository = JobRepository(AsyncMock(spec=AsyncSession))

    with pytest.raises(ValueError, match="positive"):
        await repository.acquire(queue="workflow", worker_id="worker", limit=0, lease_seconds=1)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_heartbeat_completion_and_stale_lease() -> None:
    session = session_double()
    repository = JobRepository(session)
    leased_job = job(attempt=1)
    leased_job.status = JobStatus.LEASED
    leased_job.lease_token = "token"
    leased_job.lease_expires_at = datetime.now(UTC) + timedelta(seconds=10)
    lease = JobLease(
        leased_job.id,
        "token",
        1,
        leased_job.lease_expires_at,
    )
    repository._locked_lease = AsyncMock(return_value=leased_job)  # type: ignore[method-assign]

    renewed = await repository.heartbeat(lease, lease_seconds=60)
    assert renewed.expires_at > lease.expires_at
    await repository.complete(renewed, result={"ok": True})
    assert str(leased_job.status) == JobStatus.COMPLETED.value
    assert leased_job.lease_token is None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_completion_rejects_a_stale_lease() -> None:
    repository = JobRepository(session_double())
    repository._locked_lease = AsyncMock(side_effect=LostLeaseError)  # type: ignore[method-assign]
    lease = JobLease(
        "stale-job",
        "stale-token",
        1,
        datetime.now(UTC) + timedelta(seconds=30),
    )

    with pytest.raises(LostLeaseError):
        await repository.complete(lease, result={})


@pytest.mark.unit
@pytest.mark.asyncio
async def test_failure_classification_retries_then_dead_letters() -> None:
    session = session_double()
    repository = JobRepository(session)
    retry_job = job(attempt=1, max_attempts=3)
    retry_job.status = JobStatus.LEASED
    retry_job.lease_token = "retry-token"
    retry_job.lease_expires_at = datetime.now(UTC) + timedelta(seconds=30)
    retry_lease = JobLease(retry_job.id, "retry-token", 1, retry_job.lease_expires_at)
    repository._locked_lease = AsyncMock(return_value=retry_job)  # type: ignore[method-assign]

    assert (
        await repository.fail(
            retry_lease,
            classification=FailureClass.RETRYABLE,
            error_code="temporary",
            error_detail="retry",
            retry_delay_seconds=2,
        )
        is JobStatus.RETRY
    )

    dead_job = job(attempt=3, max_attempts=3)
    dead_job.status = JobStatus.LEASED
    dead_job.lease_token = "dead-token"
    dead_job.lease_expires_at = datetime.now(UTC) + timedelta(seconds=30)
    dead_lease = JobLease(dead_job.id, "dead-token", 3, dead_job.lease_expires_at)
    repository._locked_lease = AsyncMock(return_value=dead_job)  # type: ignore[method-assign]
    assert (
        await repository.fail(
            dead_lease,
            classification=FailureClass.RETRYABLE,
            error_code="exhausted",
            error_detail="dead",
        )
        is JobStatus.DEAD
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_expired_lease_recovery_retries_or_dead_letters() -> None:
    session = session_double()
    repository = JobRepository(session)
    retry_job = job(attempt=1, max_attempts=3)
    retry_job.status = JobStatus.LEASED
    retry_job.lease_token = "retry"
    retry_job.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    dead_job = job(attempt=3, max_attempts=3)
    dead_job.status = JobStatus.LEASED
    dead_job.lease_token = "dead"
    dead_job.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    session.scalars.return_value = ScalarRows([retry_job, dead_job])

    assert await repository.recover_expired(queue="workflow") == (1, 1)
    assert retry_job.status == JobStatus.RETRY
    assert dead_job.status == JobStatus.DEAD
    assert retry_job.recovery_count == 1
    assert dead_job.recovery_count == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_locked_lease_rejects_missing_and_expired_jobs() -> None:
    session = session_double()
    repository = JobRepository(session)
    missing_lease = JobLease("missing", "token", 1, datetime.now(UTC))
    session.scalar.return_value = None
    with pytest.raises(LostLeaseError):
        await repository._locked_lease(missing_lease)

    expired = job(attempt=1)
    expired.status = JobStatus.LEASED
    expired.lease_token = "token"
    expired.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    session.scalar.return_value = expired
    with pytest.raises(LostLeaseError):
        await repository._locked_lease(missing_lease)
