from __future__ import annotations

from datetime import timedelta

import pytest

import shrimpcrab.memory.repositories.jobs as jobs
from shrimpcrab.memory.contracts import (
    CurationJobRequest,
    curation_job_idempotency_key,
)


def test_duplicate_idempotency_key_returns_same_job(
    job_repo, curation_request
) -> None:
    first = job_repo.accept(
        "project_contract:wf_contract:curator-v1", curation_request
    )
    second = job_repo.accept(
        "project_contract:wf_contract:curator-v1", curation_request
    )
    assert first.id == second.id


def test_accept_rejects_caller_key_that_does_not_match_request(
    job_repo, curation_request
) -> None:
    with pytest.raises(ValueError, match="idempotency"):
        job_repo.accept("caller-controlled", curation_request)


def test_duplicate_accept_rejects_different_tenant(
    job_repo, curation_request
) -> None:
    key = curation_job_idempotency_key(curation_request)
    first = job_repo.accept(key, curation_request)
    conflicting = curation_request.model_copy(
        update={"user_id": "other-user"}
    )
    with pytest.raises(ValueError, match="logical request"):
        job_repo.accept(key, conflicting)
    assert first.user_id == curation_request.user_id


def test_duplicate_accept_rejects_changed_manifest(
    job_repo, curation_request
) -> None:
    key = curation_job_idempotency_key(curation_request)
    job_repo.accept(key, curation_request)
    changed_source = curation_request.sources[0].model_copy(
        update={"content_hash": "sha256:" + ("b" * 64)}
    )
    conflicting = curation_request.model_copy(
        update={"sources": [changed_source]}
    )
    with pytest.raises(ValueError, match="logical request"):
        job_repo.accept(key, conflicting)


def test_expired_lease_can_be_reclaimed(
    job_repo, frozen_clock, curation_request
) -> None:
    accepted = job_repo.accept(
        "project_contract:wf_contract:curator-v1", curation_request
    )
    first = job_repo.claim("worker-a", lease_seconds=60)
    frozen_clock.advance(seconds=61)
    second = job_repo.claim("worker-b", lease_seconds=60)
    assert first is not None
    assert second is not None
    assert first.id == accepted.id
    assert second.id == accepted.id
    assert second.lease_owner == "worker-b"
    assert second.attempt_count == 2


def test_claim_skips_job_with_live_lease(job_repo, curation_request) -> None:
    job_repo.accept("project_contract:wf_contract:curator-v1", curation_request)
    assert job_repo.claim("worker-a", lease_seconds=60) is not None
    assert job_repo.claim("worker-b", lease_seconds=60) is None


def test_claim_and_heartbeat_default_to_sixty_seconds(
    job_repo, curation_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(curation_request), curation_request
    )
    claimed = job_repo.claim("worker-a")
    assert claimed is not None
    assert claimed.lease_expires_at - claimed.updated_at == timedelta(
        seconds=60
    )

    heartbeat = job_repo.heartbeat(accepted.id, "worker-a")
    assert heartbeat is not None
    assert heartbeat.lease_expires_at - heartbeat.updated_at == timedelta(
        seconds=60
    )
    assert jobs.HEARTBEAT_INTERVAL_SECONDS == 20
    assert jobs.MAX_JOB_ATTEMPTS == 5


def test_heartbeat_requires_current_lease_owner(job_repo, curation_request) -> None:
    accepted = job_repo.accept(
        "project_contract:wf_contract:curator-v1", curation_request
    )
    claimed = job_repo.claim("worker-a", lease_seconds=60)
    assert claimed is not None

    assert (
        job_repo.heartbeat(accepted.id, "worker-b", lease_seconds=120) is None
    )
    refreshed = job_repo.heartbeat(
        accepted.id, "worker-a", lease_seconds=120
    )
    assert refreshed is not None
    assert refreshed.lease_owner == "worker-a"
    assert refreshed.lease_expires_at > claimed.lease_expires_at


def test_complete_transitions_owned_job_to_terminal_state(
    job_repo, curation_request
) -> None:
    accepted = job_repo.accept(
        "project_contract:wf_contract:curator-v1", curation_request
    )
    job_repo.claim("worker-a", lease_seconds=60)

    assert job_repo.complete(accepted.id, "worker-b") is None
    completed = job_repo.complete(accepted.id, "worker-a")
    assert completed is not None
    assert completed.status == "completed"
    assert completed.stage == "completed"
    assert completed.completed_at is not None
    assert completed.lease_owner is None
    assert completed.lease_expires_at is None


def test_retryable_failure_uses_internal_exponential_backoff(
    job_repo, database, curation_request: CurationJobRequest
) -> None:
    accepted = job_repo.accept(
        "project_contract:wf_contract:curator-v1", curation_request
    )
    job_repo.claim("worker-a")

    retry = job_repo.fail(
        accepted.id,
        "worker-a",
        error_code="provider_timeout",
        error_message="provider timed out",
        retryable=True,
    )
    assert retry is not None
    assert retry.status == "retry_scheduled"
    assert retry.available_at - retry.updated_at == timedelta(seconds=5)
    assert retry.last_error_code == "provider_timeout"
    assert retry.lease_owner is None

    with database.transaction() as connection:
        connection.execute(
            "UPDATE memory_jobs SET available_at = now() WHERE id = %s",
            (accepted.id,),
        )
    job_repo.claim("worker-b")
    second_retry = job_repo.fail(
        accepted.id,
        "worker-b",
        error_code="provider_timeout",
        error_message="provider timed out again",
        retryable=True,
    )
    assert second_retry is not None
    assert second_retry.available_at - second_retry.updated_at == timedelta(
        seconds=10
    )


def test_retry_backoff_is_capped_at_five_minutes() -> None:
    assert jobs.retry_delay_seconds(1) == 5
    assert jobs.retry_delay_seconds(2) == 10
    assert jobs.retry_delay_seconds(8) == 300
    assert jobs.retry_delay_seconds(100) == 300


def test_fifth_failed_attempt_becomes_dead_letter(
    job_repo, database, curation_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(curation_request), curation_request
    )
    with database.transaction() as connection:
        connection.execute(
            "UPDATE memory_jobs SET attempt_count = 4 WHERE id = %s",
            (accepted.id,),
        )
    claimed = job_repo.claim("worker-a")
    assert claimed is not None
    assert claimed.attempt_count == 5
    dead_letter = job_repo.fail(
        accepted.id,
        "worker-a",
        error_code="provider_timeout",
        error_message="attempts exhausted",
        retryable=True,
    )
    assert dead_letter is not None
    assert dead_letter.status == "dead_letter"
    assert dead_letter.completed_at is not None


def test_expired_fifth_attempt_is_dead_lettered_not_reclaimed(
    job_repo, database, frozen_clock, curation_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(curation_request), curation_request
    )
    with database.transaction() as connection:
        connection.execute(
            "UPDATE memory_jobs SET attempt_count = 4 WHERE id = %s",
            (accepted.id,),
        )
    assert job_repo.claim("worker-a") is not None
    frozen_clock.advance(seconds=61)
    assert job_repo.claim("worker-b") is None
    with database.transaction() as connection:
        row = connection.execute(
            "SELECT status, completed_at FROM memory_jobs WHERE id = %s",
            (accepted.id,),
        ).fetchone()
    assert row.status == "dead_letter"
    assert row.completed_at is not None


def test_non_retryable_failure_becomes_dead_letter(
    job_repo, curation_request: CurationJobRequest
) -> None:
    terminal_request = curation_request.model_copy(
        update={"execution_id": "wf_dead_letter"}
    )
    terminal = job_repo.accept(
        curation_job_idempotency_key(terminal_request), terminal_request
    )
    job_repo.claim("worker-b")

    dead_letter = job_repo.fail(
        terminal.id,
        "worker-b",
        error_code="invalid_source",
        error_message="source hash mismatch",
        retryable=False,
    )
    assert dead_letter is not None
    assert dead_letter.status == "dead_letter"
    assert dead_letter.completed_at is not None
