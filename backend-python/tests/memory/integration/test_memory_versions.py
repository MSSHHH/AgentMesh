from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from psycopg import errors, sql

from shrimpcrab.memory.contracts import CurationJobRequest, SourceManifestItem
from shrimpcrab.memory.domain.models import MemoryCandidate
from shrimpcrab.memory.repositories.jobs import JobRepository, MemoryJob
from shrimpcrab.memory.repositories.memories import MemoryRepository


@pytest.fixture
def memory_repo(database) -> MemoryRepository:
    with database.transaction() as connection:
        connection.execute(
            "TRUNCATE memory_jobs, memory_entries, project_memory_state CASCADE"
        )
    return MemoryRepository(database)


def create_claimed_job(
    database,
    *,
    execution_id: str,
    worker_id: str = "worker-1",
    curator_version: str = "curator-v1",
) -> MemoryJob:
    request = CurationJobRequest(
        schema_version="1.0",
        user_id="user-memory",
        project_id="project-memory",
        execution_id=execution_id,
        execution_status="succeeded",
        workflow_completed_at=datetime(2026, 7, 26, tzinfo=UTC),
        curator_version=curator_version,
        total_content_size_bytes=8,
        sources=[
            SourceManifestItem(
                source_id=f"source-{execution_id}",
                source_type="project_document",
                logical_path="docs/architecture.md",
                content_hash="sha256:" + ("a" * 64),
                content_size_bytes=8,
                authority_rank=80,
                observed_at=datetime(2026, 7, 26, tzinfo=UTC),
            )
        ],
    )
    repository = JobRepository(database)
    repository.accept(
        f"project-memory:{execution_id}:{curator_version}", request
    )
    claimed = repository.claim(worker_id)
    assert claimed is not None
    return claimed


def persist_candidate(
    database,
    job: MemoryJob,
    *,
    content: str,
    authority_rank: int,
    source_authority_rank: int | None = None,
    source_authority_ranks: tuple[int, ...] | None = None,
    memory_type: str = "semantic",
    topic_key: str = "architecture.database.engine",
    persisted_execution_id: str | None = None,
    caller_execution_id: str | None = None,
    source_execution_id: str | None = None,
    source_type: str = "project_document",
    source_id: UUID | None = None,
    source_ids: tuple[UUID, ...] | None = None,
    candidate_id: UUID | None = None,
) -> MemoryCandidate:
    persisted_candidate_id = candidate_id or uuid4()
    trusted_execution_id = persisted_execution_id or job.execution_id
    trusted_source_execution_id = source_execution_id or job.execution_id
    authority_ranks = source_authority_ranks or (
        authority_rank
        if source_authority_rank is None
        else source_authority_rank,
    )
    persisted_source_ids = source_ids or (
        (source_id or uuid4(),)
        if len(authority_ranks) == 1
        else tuple(uuid4() for _ in authority_ranks)
    )
    if len(persisted_source_ids) != len(authority_ranks):
        raise ValueError("source IDs and authority ranks must align")
    with database.transaction() as connection:
        for persisted_source_id, persisted_authority in zip(
            persisted_source_ids, authority_ranks, strict=True
        ):
            connection.execute(
                """
                INSERT INTO memory_sources (
                  id, user_id, project_id, source_type, execution_id,
                  logical_path, content_hash, evidence_excerpt, observed_at,
                  authority_rank
                ) VALUES (
                  %(id)s, %(user_id)s, %(project_id)s, %(source_type)s,
                  %(execution_id)s, 'docs/architecture.md', %(content_hash)s,
                  %(content)s, now(), %(authority_rank)s
                )
                """,
                {
                    "id": persisted_source_id,
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                    "source_type": source_type,
                    "execution_id": trusted_source_execution_id,
                    "content_hash": "sha256:" + ("b" * 64),
                    "content": content,
                    "authority_rank": persisted_authority,
                },
            )
        connection.execute(
            """
            INSERT INTO memory_candidates (
              id, user_id, project_id, job_id, type, topic_key,
              normalized_content, structured_value, confidence,
              proposed_operation, status, execution_id
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, %(job_id)s, %(type)s,
              %(topic_key)s, %(content)s, '{}', 0.9, 'AUTO', 'pending',
              %(execution_id)s
            )
            """,
            {
                "id": persisted_candidate_id,
                "user_id": job.user_id,
                "project_id": job.project_id,
                "job_id": job.id,
                "type": memory_type,
                "topic_key": topic_key,
                "content": content,
                "execution_id": trusted_execution_id,
            },
        )
        for source_order, persisted_source_id in enumerate(
            persisted_source_ids
        ):
            connection.execute(
                """
                INSERT INTO memory_candidate_sources (
                  user_id, project_id, candidate_id, source_id,
                  execution_id, source_order
                ) VALUES (
                  %(user_id)s, %(project_id)s, %(candidate_id)s,
                  %(source_id)s, %(execution_id)s, %(source_order)s
                )
                """,
                {
                    "user_id": job.user_id,
                    "project_id": job.project_id,
                    "candidate_id": persisted_candidate_id,
                    "source_id": persisted_source_id,
                    "execution_id": trusted_execution_id,
                    "source_order": source_order,
                },
            )
    return MemoryCandidate(
        id=persisted_candidate_id,
        job_id=job.id,
        user_id=job.user_id,
        project_id=job.project_id,
        type=memory_type,
        topic_key=topic_key,
        content=content,
        structured_value={},
        confidence=0.9,
        authority_rank=authority_rank,
        source_ids=persisted_source_ids,
        execution_id=caller_execution_id or trusted_execution_id,
    )


def commit_candidate(
    repository: MemoryRepository,
    job: MemoryJob,
    candidate: MemoryCandidate,
    *,
    relation: str,
):
    match = repository.match_candidate(
        job,
        candidate,
        relation=relation,
    )
    return repository.commit_decision(
        job,
        candidate,
        relation=match.relation,
        match_snapshot=match,
        embedding=[0.1, 0.2, 0.3],
        embedding_model="deterministic-fake-v1",
        embedding_generation=1,
    )


def test_supersede_preserves_old_version_and_increments_revision(
    database, memory_repo: MemoryRepository
) -> None:
    first_job = create_claimed_job(database, execution_id="wf-first")
    first_candidate = persist_candidate(
        database,
        first_job,
        content="Database is SQLite",
        authority_rank=60,
    )
    first = commit_candidate(memory_repo,
        first_job,
        first_candidate,
        relation="none",
    )
    second_job = create_claimed_job(database, execution_id="wf-second")
    second_candidate = persist_candidate(
        database,
        second_job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )

    second = commit_candidate(memory_repo,
        second_job,
        second_candidate,
        relation="contradicts",
    )

    assert second.project_revision == first.project_revision + 1
    assert first.version_id is not None
    assert second.version_id is not None
    old_version = memory_repo.get_version(
        first.version_id, first_job.user_id, first_job.project_id
    )
    entry = memory_repo.get_entry(
        first.memory_id, first_job.user_id, first_job.project_id
    )
    assert old_version.valid_to is not None
    assert entry.current_version_id == second.version_id
    assert old_version.content == "Database is SQLite"


def test_commit_links_sources_and_finishes_candidate_and_job_atomically(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-atomic")
    candidate = persist_candidate(
        database,
        job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )

    committed = commit_candidate(memory_repo,
        job,
        candidate,
        relation="none",
    )

    with database.transaction() as connection:
        linked_source_ids = {
            row.source_id
            for row in connection.execute(
                """
                SELECT source_id
                FROM memory_version_sources
                WHERE version_id = %s
                """,
                (committed.version_id,),
            ).fetchall()
        }
        persisted_candidate = connection.execute(
            "SELECT status, decision FROM memory_candidates WHERE id = %s",
            (candidate.id,),
        ).fetchone()
        persisted_job = connection.execute(
            "SELECT status, stage FROM memory_jobs WHERE id = %s",
            (job.id,),
        ).fetchone()
    assert linked_source_ids == set(candidate.source_ids)
    assert persisted_candidate.status == "accepted"
    assert persisted_candidate.decision == "INSERT"
    assert persisted_job.status == "completed"
    assert persisted_job.stage == "completed"


def test_multi_source_insert_links_every_persisted_source(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-multi-source")
    candidate = persist_candidate(
        database,
        job,
        content="Database is PostgreSQL",
        authority_rank=100,
        source_authority_ranks=(60, 80),
    )

    committed = commit_candidate(memory_repo,
        job,
        candidate,
        relation="none",
    )

    with database.transaction() as connection:
        linked_sources = connection.execute(
            """
            SELECT source_id
            FROM memory_version_sources
            WHERE version_id = %s
            ORDER BY source_id
            """,
            (committed.version_id,),
        ).fetchall()
        stored_version = connection.execute(
            """
            SELECT authority_rank
            FROM memory_versions
            WHERE id = %s
            """,
            (committed.version_id,),
        ).fetchone()
    assert {row.source_id for row in linked_sources} == set(
        candidate.source_ids
    )
    assert len(linked_sources) == 2
    assert stored_version.authority_rank == 80


def test_multi_source_hydration_uses_persisted_stable_order(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(
        database, execution_id="wf-multi-source-order"
    )
    candidate = persist_candidate(
        database,
        job,
        content="Database might be PostgreSQL",
        authority_rank=100,
        source_authority_ranks=(40, 40),
    )

    result = commit_candidate(memory_repo,
        job,
        candidate,
        relation="none",
    )

    with database.transaction() as connection:
        review = connection.execute(
            """
            SELECT evidence
            FROM memory_review_items
            WHERE candidate_id = %s
            """,
            (candidate.id,),
        ).fetchone()
    assert result.operation == "REVIEW"
    assert review.evidence == [
        str(candidate.source_ids[0]),
        str(candidate.source_ids[1]),
    ]


def test_missing_persisted_candidate_source_is_rejected(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-missing-source")
    candidate = persist_candidate(
        database,
        job,
        content="Database is PostgreSQL",
        authority_rank=80,
        source_authority_ranks=(60, 80),
    )

    with pytest.raises(ValueError, match="source"):
        commit_candidate(memory_repo,
            job,
            replace(candidate, source_ids=candidate.source_ids[:1]),
            relation="none",
        )


def test_forged_candidate_source_is_rejected(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-forged-source")
    candidate = persist_candidate(
        database,
        job,
        content="Database is PostgreSQL",
        authority_rank=80,
        source_authority_ranks=(60, 80),
    )

    with pytest.raises(ValueError, match="source"):
        commit_candidate(memory_repo,
            job,
            replace(
                candidate,
                source_ids=(*candidate.source_ids, uuid4()),
            ),
            relation="none",
        )


def test_failure_after_supersede_writes_rolls_back_every_state_change(
    database, memory_repo: MemoryRepository
) -> None:
    first_job = create_claimed_job(
        database, execution_id="wf-rollback-first"
    )
    first_candidate = persist_candidate(
        database,
        first_job,
        content="Database is SQLite",
        authority_rank=60,
    )
    first = commit_candidate(memory_repo,
        first_job,
        first_candidate,
        relation="none",
    )
    second_job = create_claimed_job(
        database, execution_id="wf-rollback-second"
    )
    second_candidate = persist_candidate(
        database,
        second_job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )
    with database.transaction() as connection:
        connection.execute(
            """
            CREATE FUNCTION fail_after_all_commit_writes()
            RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF NEW.id::text = TG_ARGV[0]
                 AND NEW.status = 'completed' THEN
                IF NOT EXISTS (
                  SELECT 1
                  FROM memory_candidates AS candidate
                  JOIN memory_entries AS entry
                    ON entry.user_id = candidate.user_id
                   AND entry.project_id = candidate.project_id
                   AND entry.topic_key = candidate.topic_key
                  JOIN project_memory_state AS state
                    ON state.user_id = entry.user_id
                   AND state.project_id = entry.project_id
                  JOIN memory_versions AS current_version
                    ON current_version.id = entry.current_version_id
                  JOIN memory_versions AS old_version
                    ON old_version.id =
                       current_version.supersedes_version_id
                  WHERE candidate.job_id = NEW.id
                    AND candidate.status = 'accepted'
                    AND candidate.decision = 'SUPERSEDE'
                    AND candidate.decided_at IS NOT NULL
                    AND entry.project_revision =
                        state.current_revision
                    AND state.current_revision =
                        TG_ARGV[1]::bigint
                    AND current_version.valid_to IS NULL
                    AND old_version.valid_to IS NOT NULL
                    AND NEW.completed_at IS NOT NULL
                ) THEN
                  RAISE EXCEPTION 'late commit state was incomplete';
                END IF;
                RAISE EXCEPTION
                  'forced failure after all commit writes';
              END IF;
              RETURN NEW;
            END
            $$
            """
        )
        connection.execute(
            sql.SQL(
                """
            CREATE CONSTRAINT TRIGGER force_late_commit_failure
            AFTER UPDATE ON memory_jobs
            DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW
            EXECUTE FUNCTION fail_after_all_commit_writes(
              {job_id}, {expected_revision}
            )
            """
            ).format(
                job_id=sql.Literal(str(second_job.id)),
                expected_revision=sql.Literal(
                    str(first.project_revision + 1)
                ),
            )
        )
    try:
        with pytest.raises(
            errors.RaiseException,
            match="forced failure after all commit writes",
        ):
            commit_candidate(memory_repo,
                second_job,
                second_candidate,
                relation="contradicts",
            )
    finally:
        with database.transaction() as connection:
            connection.execute(
                """
                DROP TRIGGER force_late_commit_failure
                ON memory_jobs
                """
            )
            connection.execute(
                "DROP FUNCTION fail_after_all_commit_writes()"
            )

    with database.transaction() as connection:
        state = connection.execute(
            """
            SELECT current_revision
            FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (second_job.user_id, second_job.project_id),
        ).fetchone()
        versions = connection.execute(
            """
            SELECT id, valid_to
            FROM memory_versions
            ORDER BY version_no
            """
        ).fetchall()
        entry = connection.execute(
            """
            SELECT current_version_id, project_revision
            FROM memory_entries
            WHERE id = %s
            """,
            (first.memory_id,),
        ).fetchone()
        persisted_candidate = connection.execute(
            "SELECT status FROM memory_candidates WHERE id = %s",
            (second_candidate.id,),
        ).fetchone()
        persisted_job = connection.execute(
            "SELECT status FROM memory_jobs WHERE id = %s",
            (second_job.id,),
        ).fetchone()
    assert state.current_revision == first.project_revision
    assert len(versions) == 1
    assert versions[0].id == first.version_id
    assert versions[0].valid_to is None
    assert entry.current_version_id == first.version_id
    assert entry.project_revision == first.project_revision
    assert persisted_candidate.status == "pending"
    assert persisted_job.status == "processing"


def test_stale_worker_cannot_commit_during_a_new_workers_lease(
    database, memory_repo: MemoryRepository
) -> None:
    stale_job = create_claimed_job(
        database,
        execution_id="wf-reclaimed",
        worker_id="stale-worker",
    )
    candidate = persist_candidate(
        database,
        stale_job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE memory_jobs
            SET lease_expires_at = now() - interval '1 second'
            WHERE id = %s
            """,
            (stale_job.id,),
        )
    current_job = JobRepository(database).claim("current-worker")
    assert current_job is not None
    assert current_job.lease_owner == "current-worker"

    with pytest.raises(ValueError, match="actively leased"):
        commit_candidate(memory_repo,
            stale_job,
            candidate,
            relation="none",
        )


def test_low_authority_source_cannot_be_forged_into_an_insert(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-authority")
    candidate = persist_candidate(
        database,
        job,
        content="Database is PostgreSQL",
        authority_rank=100,
        source_authority_rank=40,
    )

    result = commit_candidate(memory_repo,
        job,
        candidate,
        relation="none",
    )

    assert result.operation == "REVIEW"
    assert result.version_id is None


def test_lower_authority_source_cannot_be_forged_into_supersede(
    database, memory_repo: MemoryRepository
) -> None:
    first_job = create_claimed_job(
        database, execution_id="wf-authority-first"
    )
    first_candidate = persist_candidate(
        database,
        first_job,
        content="Database is SQLite",
        authority_rank=90,
    )
    first = commit_candidate(memory_repo,
        first_job,
        first_candidate,
        relation="none",
    )
    second_job = create_claimed_job(
        database, execution_id="wf-authority-second"
    )
    forged_candidate = persist_candidate(
        database,
        second_job,
        content="Database is PostgreSQL",
        authority_rank=100,
        source_authority_rank=60,
    )

    result = commit_candidate(memory_repo,
        second_job,
        forged_candidate,
        relation="contradicts",
    )

    entry = memory_repo.get_entry(
        first.memory_id, first_job.user_id, first_job.project_id
    )
    old_version = memory_repo.get_version(
        first.version_id, first_job.user_id, first_job.project_id
    )
    assert result.operation == "REVIEW"
    assert entry.current_version_id == first.version_id
    assert old_version.valid_to is None

def test_commit_rejects_candidate_payload_changed_after_persistence(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-tampered")
    candidate = persist_candidate(
        database,
        job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )
    changed_candidate = MemoryCandidate(
        id=candidate.id,
        job_id=candidate.job_id,
        user_id=candidate.user_id,
        project_id=candidate.project_id,
        type=candidate.type,
        topic_key=candidate.topic_key,
        content=candidate.content,
        structured_value={"unpersisted": True},
        confidence=0.5,
        authority_rank=candidate.authority_rank,
        source_ids=candidate.source_ids,
    )

    with pytest.raises(ValueError, match="content"):
        commit_candidate(memory_repo,
            job,
            changed_candidate,
            relation="none",
        )


def test_merge_adds_evidence_without_creating_a_duplicate_version(
    database, memory_repo: MemoryRepository
) -> None:
    first_job = create_claimed_job(database, execution_id="wf-merge-first")
    first_candidate = persist_candidate(
        database,
        first_job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )
    first = commit_candidate(memory_repo,
        first_job,
        first_candidate,
        relation="none",
    )
    second_job = create_claimed_job(
        database, execution_id="wf-merge-second"
    )
    second_candidate = persist_candidate(
        database,
        second_job,
        content="Database is PostgreSQL",
        authority_rank=60,
    )

    merged = commit_candidate(memory_repo,
        second_job,
        second_candidate,
        relation="equivalent",
    )

    with database.transaction() as connection:
        versions = connection.execute(
            "SELECT count(*) AS count FROM memory_versions"
        ).fetchone()
        sources = connection.execute(
            """
            SELECT count(*) AS count
            FROM memory_version_sources
            WHERE version_id = %s
            """,
            (first.version_id,),
        ).fetchone()
    assert merged.version_id == first.version_id
    assert merged.project_revision == first.project_revision + 1
    assert versions.count == 1
    assert sources.count == 2


def test_equal_authority_dispute_marks_entry_and_creates_review(
    database, memory_repo: MemoryRepository
) -> None:
    first_job = create_claimed_job(
        database, execution_id="wf-dispute-first"
    )
    first_candidate = persist_candidate(
        database,
        first_job,
        content="Database is SQLite",
        authority_rank=80,
    )
    first = commit_candidate(memory_repo,
        first_job,
        first_candidate,
        relation="none",
    )
    second_job = create_claimed_job(
        database, execution_id="wf-dispute-second"
    )
    second_candidate = persist_candidate(
        database,
        second_job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )

    disputed = commit_candidate(memory_repo,
        second_job,
        second_candidate,
        relation="contradicts",
    )

    entry = memory_repo.get_entry(
        first.memory_id, first_job.user_id, first_job.project_id
    )
    with database.transaction() as connection:
        review = connection.execute(
            """
            SELECT candidate_id, current_version_id, status
            FROM memory_review_items
            WHERE candidate_id = %s
            """,
            (second_candidate.id,),
        ).fetchone()
    assert disputed.project_revision == first.project_revision + 1
    assert entry.status == "disputed"
    assert entry.current_version_id == first.version_id
    assert review.candidate_id == second_candidate.id
    assert review.current_version_id == first.version_id
    assert review.status == "pending"


def test_job_completes_only_after_its_last_candidate_commits(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-multi")
    first_candidate = persist_candidate(
        database,
        job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )
    second_candidate = persist_candidate(
        database,
        job,
        content="Tests run with pytest",
        authority_rank=80,
        topic_key="procedure.testing.command",
    )

    commit_candidate(memory_repo,
        job,
        first_candidate,
        relation="none",
    )

    with database.transaction() as connection:
        after_first = connection.execute(
            "SELECT status, stage FROM memory_jobs WHERE id = %s",
            (job.id,),
        ).fetchone()
    assert after_first.status == "processing"
    assert after_first.stage == "commit"

    commit_candidate(memory_repo,
        job,
        second_candidate,
        relation="none",
    )

    with database.transaction() as connection:
        after_second = connection.execute(
            "SELECT status, stage FROM memory_jobs WHERE id = %s",
            (job.id,),
        ).fetchone()
    assert after_second.status == "completed"
    assert after_second.stage == "completed"


def test_low_authority_review_does_not_create_formal_memory(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-review")
    candidate = persist_candidate(
        database,
        job,
        content="Database might be PostgreSQL",
        authority_rank=40,
    )

    result = commit_candidate(memory_repo,
        job,
        candidate,
        relation="none",
    )

    with database.transaction() as connection:
        version_count = connection.execute(
            "SELECT count(*) AS count FROM memory_versions"
        ).fetchone()
        review = connection.execute(
            """
            SELECT status, reason
            FROM memory_review_items
            WHERE candidate_id = %s
            """,
            (candidate.id,),
        ).fetchone()
        state = connection.execute(
            """
            SELECT current_revision
            FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (job.user_id, job.project_id),
        ).fetchone()
    assert result.memory_id is None
    assert version_count.count == 0
    assert review.status == "pending"
    assert review.reason == "source_authority_below_activation_threshold"
    assert state.current_revision == 0


def test_episodic_identity_persists_and_retry_is_ignored_after_restart(
    database, memory_repo: MemoryRepository
) -> None:
    execution_id = "wf-episode"
    first_job = create_claimed_job(
        database,
        execution_id=execution_id,
        curator_version="curator-v1",
    )
    first_candidate = persist_candidate(
        database,
        first_job,
        memory_type="episodic",
        topic_key="episode.first-attempt",
        content="Workflow completed successfully",
        authority_rank=90,
        source_type="platform_execution",
    )
    first = commit_candidate(memory_repo,
        first_job,
        first_candidate,
        relation="none",
    )
    persisted = memory_repo.get_version(
        first.version_id, first_job.user_id, first_job.project_id
    )
    assert persisted.execution_id == execution_id

    retry_job = create_claimed_job(
        database,
        execution_id=execution_id,
        curator_version="curator-v2",
    )
    retry_candidate = persist_candidate(
        database,
        retry_job,
        memory_type="episodic",
        topic_key="episode.changed-topic-after-restart",
        content="Workflow completed successfully",
        authority_rank=90,
        source_type="platform_execution",
    )

    retried = commit_candidate(MemoryRepository(database),
        retry_job,
        retry_candidate,
        relation="none",
    )

    with database.transaction() as connection:
        versions = connection.execute(
            """
            SELECT count(*) AS count
            FROM memory_versions
            WHERE execution_id = %s
            """,
            (execution_id,),
        ).fetchone()
        candidate_status = connection.execute(
            "SELECT status FROM memory_candidates WHERE id = %s",
            (retry_candidate.id,),
        ).fetchone()
    assert retried.operation == "IGNORE"
    assert retried.project_revision == first.project_revision
    assert versions.count == 1
    assert candidate_status.status == "ignored"


def test_forged_episodic_execution_id_is_rejected(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(database, execution_id="wf-trusted-episode")
    candidate = persist_candidate(
        database,
        job,
        memory_type="episodic",
        topic_key="episode.forged",
        content="Workflow completed successfully",
        authority_rank=90,
        caller_execution_id="wf-forged-episode",
        source_type="platform_execution",
    )

    with pytest.raises(ValueError, match="execution"):
        commit_candidate(memory_repo,
            job,
            candidate,
            relation="none",
        )


def test_commit_rejects_relation_snapshot_after_current_version_changes(
    database, memory_repo: MemoryRepository
) -> None:
    first_job = create_claimed_job(
        database, execution_id="wf-stale-match-first"
    )
    first_candidate = persist_candidate(
        database,
        first_job,
        content="Database is SQLite",
        authority_rank=80,
    )
    commit_candidate(memory_repo,
        first_job,
        first_candidate,
        relation="none",
    )

    stale_job = create_claimed_job(
        database, execution_id="wf-stale-match-candidate"
    )
    stale_candidate = persist_candidate(
        database,
        stale_job,
        content="Database is PostgreSQL",
        authority_rank=90,
    )
    stale_match = memory_repo.match_candidate(stale_job, stale_candidate)

    intervening_job = create_claimed_job(
        database, execution_id="wf-stale-match-intervening"
    )
    intervening_candidate = persist_candidate(
        database,
        intervening_job,
        content="Database is MySQL",
        authority_rank=100,
    )
    intervening = commit_candidate(memory_repo,
        intervening_job,
        intervening_candidate,
        relation="contradicts",
    )

    with pytest.raises(ValueError, match="stale_match"):
        memory_repo.commit_decision(
            stale_job,
            stale_candidate,
            relation=stale_match.relation,
            match_snapshot=stale_match,
            embedding=[0.1, 0.2, 0.3],
            embedding_model="deterministic-fake-v1",
            embedding_generation=1,
        )

    with database.transaction() as connection:
        current = connection.execute(
            """
            SELECT current_version_id
            FROM memory_entries
            WHERE topic_key = 'architecture.database.engine'
            """
        ).fetchone()
        stale_status = connection.execute(
            "SELECT status FROM memory_candidates WHERE id = %s",
            (stale_candidate.id,),
        ).fetchone()
    assert current.current_version_id == intervening.version_id
    assert stale_status.status == "pending"


def test_insert_requires_complete_embedding_metadata_and_rolls_back(
    database, memory_repo: MemoryRepository
) -> None:
    job = create_claimed_job(
        database, execution_id="wf-required-embedding"
    )
    candidate = persist_candidate(
        database,
        job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )
    match = memory_repo.match_candidate(job, candidate)

    with pytest.raises(ValueError, match="embedding metadata is required"):
        memory_repo.commit_decision(
            job,
            candidate,
            relation=match.relation,
            match_snapshot=match,
        )
    with pytest.raises(ValueError, match="all-or-none"):
        memory_repo.commit_decision(
            job,
            candidate,
            relation=match.relation,
            match_snapshot=match,
            embedding=[0.1, 0.2, 0.3],
        )

    with database.transaction() as connection:
        assert (
            connection.execute(
                "SELECT count(*) FROM memory_entries"
            ).fetchone()[0]
            == 0
        )
        persisted_candidate = connection.execute(
            "SELECT status FROM memory_candidates WHERE id = %s",
            (candidate.id,),
        ).fetchone()
        persisted_job = connection.execute(
            "SELECT status FROM memory_jobs WHERE id = %s",
            (job.id,),
        ).fetchone()
    assert persisted_candidate.status == "pending"
    assert persisted_job.status == "processing"


def test_supersede_requires_embedding_and_preserves_current_version_on_failure(
    database, memory_repo: MemoryRepository
) -> None:
    first_job = create_claimed_job(
        database, execution_id="wf-supersede-embedding-first"
    )
    first_candidate = persist_candidate(
        database,
        first_job,
        content="Database is SQLite",
        authority_rank=60,
    )
    first = commit_candidate(
        memory_repo,
        first_job,
        first_candidate,
        relation="none",
    )
    second_job = create_claimed_job(
        database, execution_id="wf-supersede-embedding-second"
    )
    second_candidate = persist_candidate(
        database,
        second_job,
        content="Database is PostgreSQL",
        authority_rank=80,
    )
    match = memory_repo.match_candidate(
        second_job,
        second_candidate,
        relation="contradicts",
    )

    with pytest.raises(ValueError, match="embedding metadata is required"):
        memory_repo.commit_decision(
            second_job,
            second_candidate,
            relation=match.relation,
            match_snapshot=match,
        )

    assert first.version_id is not None
    current_entry = memory_repo.get_entry(
        first.memory_id,
        first_job.user_id,
        first_job.project_id,
    )
    current_version = memory_repo.get_version(
        first.version_id,
        first_job.user_id,
        first_job.project_id,
    )
    with database.transaction() as connection:
        versions = connection.execute(
            "SELECT count(*) FROM memory_versions"
        ).fetchone()[0]
        second_status = connection.execute(
            "SELECT status FROM memory_candidates WHERE id = %s",
            (second_candidate.id,),
        ).fetchone().status
    assert current_entry.current_version_id == first.version_id
    assert current_version.valid_to is None
    assert versions == 1
    assert second_status == "pending"
