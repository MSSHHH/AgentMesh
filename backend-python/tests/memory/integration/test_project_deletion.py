from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
import pytest

from shrimpcrab.memory.contracts import (
    CurationJobRequest,
    ProjectMemoryDeletionRequest,
    SourceManifestItem,
    curation_job_idempotency_key,
)
from shrimpcrab.memory.main import create_app
from shrimpcrab.memory.repositories.jobs import JobRepository


SERVICE_TOKEN = "deletion-service-token"


def _headers(idempotency_key: str | None = None) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {SERVICE_TOKEN}"}
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key
    return headers


def _seed_project_graph(
    database,
    *,
    user_id: str,
    project_id: str,
    suffix: str,
) -> dict[str, object]:
    job_id = uuid4()
    source_id = uuid4()
    candidate_id = uuid4()
    memory_id = uuid4()
    version_id = uuid4()
    embedding_id = uuid4()
    review_id = uuid4()
    now = datetime(2026, 7, 26, tzinfo=UTC)
    execution_id = f"workflow-{suffix}"
    with database.transaction() as connection:
        connection.execute(
            """
            INSERT INTO memory_jobs (
              id, idempotency_key, user_id, project_id, execution_id,
              curator_version, manifest, status, stage, lease_owner,
              lease_expires_at
            ) VALUES (
              %(job_id)s, %(key)s, %(user_id)s, %(project_id)s,
              %(execution_id)s, 'curator-v1', %(manifest)s, 'processing',
              'commit', 'worker-delete-test', now() + interval '60 seconds'
            )
            """,
            {
                "job_id": job_id,
                "key": f"{project_id}:{execution_id}:curator-v1",
                "user_id": user_id,
                "project_id": project_id,
                "execution_id": execution_id,
                "manifest": Jsonb({"projectId": project_id}),
            },
        )
        connection.execute(
            """
            INSERT INTO memory_sources (
              id, user_id, project_id, source_type, execution_id,
              content_hash, observed_at, authority_rank
            ) VALUES (
              %(source_id)s, %(user_id)s, %(project_id)s, 'project_document',
              %(execution_id)s, %(hash)s, %(now)s, 80
            )
            """,
            {
                "source_id": source_id,
                "user_id": user_id,
                "project_id": project_id,
                "execution_id": execution_id,
                "hash": "sha256:" + (suffix[0] * 64),
                "now": now,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_candidates (
              id, user_id, project_id, job_id, type, topic_key,
              normalized_content, structured_value, confidence,
              proposed_operation, status, execution_id
            ) VALUES (
              %(candidate_id)s, %(user_id)s, %(project_id)s, %(job_id)s,
              'semantic', %(topic)s, %(content)s, '{}'::jsonb, 0.9,
              'REVIEW', 'review', %(execution_id)s
            )
            """,
            {
                "candidate_id": candidate_id,
                "user_id": user_id,
                "project_id": project_id,
                "job_id": job_id,
                "topic": f"database-{suffix}",
                "content": f"Project {suffix} uses PostgreSQL.",
                "execution_id": execution_id,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_candidate_sources (
              user_id, project_id, candidate_id, source_id, execution_id,
              source_order
            ) VALUES (
              %(user_id)s, %(project_id)s, %(candidate_id)s, %(source_id)s,
              %(execution_id)s, 0
            )
            """,
            {
                "user_id": user_id,
                "project_id": project_id,
                "candidate_id": candidate_id,
                "source_id": source_id,
                "execution_id": execution_id,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_entries (
              id, user_id, project_id, type, topic_key, status,
              current_version_id, importance, project_revision
            ) VALUES (
              %(memory_id)s, %(user_id)s, %(project_id)s, 'semantic',
              %(topic)s, 'active', NULL, 0.9, 1
            )
            """,
            {
                "memory_id": memory_id,
                "user_id": user_id,
                "project_id": project_id,
                "topic": f"database-{suffix}",
            },
        )
        connection.execute(
            """
            INSERT INTO memory_versions (
              id, user_id, project_id, memory_id, version_no, content,
              structured_value, confidence, authority_rank, valid_from,
              curator_version, search_text, lexical_document
            ) VALUES (
              %(version_id)s, %(user_id)s, %(project_id)s, %(memory_id)s, 1,
              %(content)s, '{}'::jsonb, 0.9, 80, %(now)s, 'curator-v1',
              %(content)s, to_tsvector('simple', %(content)s)
            )
            """,
            {
                "version_id": version_id,
                "user_id": user_id,
                "project_id": project_id,
                "memory_id": memory_id,
                "content": f"Project {suffix} uses PostgreSQL.",
                "now": now,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_version_sources (
              user_id, project_id, version_id, source_id
            ) VALUES (
              %(user_id)s, %(project_id)s, %(version_id)s, %(source_id)s
            )
            """,
            {
                "user_id": user_id,
                "project_id": project_id,
                "version_id": version_id,
                "source_id": source_id,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_embeddings (
              id, user_id, project_id, version_id, generation, model,
              dimension, embedding
            ) VALUES (
              %(embedding_id)s, %(user_id)s, %(project_id)s, %(version_id)s,
              1, 'test-embedding', 3, '[0.1,0.2,0.3]'::vector
            )
            """,
            {
                "embedding_id": embedding_id,
                "user_id": user_id,
                "project_id": project_id,
                "version_id": version_id,
            },
        )
        connection.execute(
            """
            UPDATE memory_entries
            SET current_version_id = %(version_id)s
            WHERE id = %(memory_id)s
            """,
            {"version_id": version_id, "memory_id": memory_id},
        )
        connection.execute(
            """
            INSERT INTO memory_review_items (
              id, user_id, project_id, memory_id, candidate_id,
              current_version_id, reason, evidence, status
            ) VALUES (
              %(review_id)s, %(user_id)s, %(project_id)s, %(memory_id)s,
              %(candidate_id)s, %(version_id)s, 'test-review', '[]'::jsonb,
              'pending'
            )
            """,
            {
                "review_id": review_id,
                "user_id": user_id,
                "project_id": project_id,
                "memory_id": memory_id,
                "candidate_id": candidate_id,
                "version_id": version_id,
            },
        )
        connection.execute(
            """
            INSERT INTO project_memory_state (
              user_id, project_id, current_revision, embedding_generation
            ) VALUES (%(user_id)s, %(project_id)s, 1, 1)
            """,
            {"user_id": user_id, "project_id": project_id},
        )
    return {
        "job_id": job_id,
        "candidate_id": candidate_id,
        "source_id": source_id,
        "execution_id": execution_id,
    }


def _counts(database, user_id: str, project_id: str) -> dict[str, int]:
    tables = (
        "memory_jobs",
        "memory_entries",
        "memory_versions",
        "memory_embeddings",
        "memory_sources",
        "memory_candidates",
        "memory_candidate_sources",
        "memory_version_sources",
        "memory_review_items",
        "project_memory_state",
    )
    with database.transaction() as connection:
        return {
            table: connection.execute(
                f"""
                SELECT count(*) AS value FROM {table}
                WHERE user_id = %s AND project_id = %s
                """,
                (user_id, project_id),
            ).fetchone().value
            for table in tables
        }


def test_project_deletion_is_idempotent_isolated_and_fences_late_work(
    database,
) -> None:
    user_id = "user-delete"
    deleted_project = "project-delete-a"
    retained_project = "project-delete-b"
    with database.transaction() as connection:
        connection.execute("TRUNCATE memory_jobs, project_memory_state CASCADE")
    deleted = _seed_project_graph(
        database,
        user_id=user_id,
        project_id=deleted_project,
        suffix="a",
    )
    _seed_project_graph(
        database,
        user_id=user_id,
        project_id=retained_project,
        suffix="b",
    )
    retained_before = _counts(database, user_id, retained_project)
    from shrimpcrab.memory.domain.models import MemoryCandidate
    from shrimpcrab.memory.repositories.memories import (
        MemoryCommitError,
        MemoryRepository,
    )

    leased_job = JobRepository(database).get(
        deleted["job_id"],
        user_id=user_id,
        project_id=deleted_project,
    )
    assert leased_job is not None
    candidate = MemoryCandidate(
        id=deleted["candidate_id"],
        job_id=deleted["job_id"],
        user_id=user_id,
        project_id=deleted_project,
        type="semantic",
        topic_key="database-a",
        content="Project a uses PostgreSQL.",
        structured_value={},
        confidence=0.9,
        authority_rank=80,
        source_ids=(deleted["source_id"],),
        execution_id=deleted["execution_id"],
    )
    memory_repository = MemoryRepository(database)
    match = memory_repository.match_candidate(
        leased_job, candidate, relation="equivalent"
    )

    from shrimpcrab.memory.repositories.reviews import ProjectDeletionRepository

    deletion_repository = ProjectDeletionRepository(database)
    client = TestClient(
        create_app(
            job_repository=JobRepository(database),
            project_deletion_repository=deletion_repository,
            service_token=SERVICE_TOKEN,
        )
    )
    path = f"/internal/v1/projects/{deleted_project}/memories"
    body = {"userId": user_id, "projectId": deleted_project}
    first = client.request(
        "DELETE",
        path,
        json=body,
        headers=_headers(f"delete:{user_id}:{deleted_project}"),
    )
    second = client.request(
        "DELETE",
        path,
        json=body,
        headers=_headers(f"delete:{user_id}:{deleted_project}"),
    )

    assert first.status_code == 204
    assert second.status_code == 204
    assert _counts(database, user_id, deleted_project) == {
        table: 0 for table in retained_before
    }
    assert _counts(database, user_id, retained_project) == retained_before
    assert JobRepository(database).heartbeat(
        deleted["job_id"], "worker-delete-test"
    ) is None
    assert JobRepository(database).complete(
        deleted["job_id"], "worker-delete-test"
    ) is None
    with pytest.raises(MemoryCommitError):
        memory_repository.commit_decision(
            leased_job,
            candidate,
            "equivalent",
            match_snapshot=match,
        )

    request = CurationJobRequest(
        schema_version="1.0",
        user_id=user_id,
        project_id=deleted_project,
        execution_id="late-workflow",
        execution_status="succeeded",
        workflow_completed_at=datetime.now(UTC),
        curator_version="curator-v1",
        total_content_size_bytes=1,
        sources=[
            SourceManifestItem(
                source_id="late-source",
                source_type="project_document",
                content_hash="sha256:" + ("c" * 64),
                content_size_bytes=1,
                authority_rank=80,
                observed_at=datetime.now(UTC),
            )
        ],
    )
    late = client.post(
        "/internal/v1/curation-jobs",
        json=request.model_dump(mode="json", by_alias=True),
        headers=_headers(curation_job_idempotency_key(request)),
    )
    assert late.status_code == 410

    from shrimpcrab.memory.repositories.reviews import ProjectDeletedError
    from shrimpcrab.memory.repositories.search import SearchRepository, TenantScope

    with pytest.raises(ProjectDeletedError):
        SearchRepository(database).active_embedding_generation(
            TenantScope(user_id, deleted_project)
        )
    with pytest.raises(ProjectDeletedError):
        SearchRepository(database).recall(
            TenantScope(user_id, deleted_project),
            query_tokens="postgresql",
            query_embedding=(0.1, 0.2, 0.3),
            embedding_generation=1,
            embedding_model="test-embedding",
            embedding_dimension=3,
            types=("semantic",),
        )


def test_project_deletion_requires_matching_path_and_body_scope(
    database,
) -> None:
    user_id = "user-delete-scope"
    project_id = "project-delete-scope"
    with database.transaction() as connection:
        connection.execute("TRUNCATE memory_jobs, project_memory_state CASCADE")
    _seed_project_graph(
        database,
        user_id=user_id,
        project_id=project_id,
        suffix="d",
    )
    from shrimpcrab.memory.repositories.reviews import ProjectDeletionRepository

    client = TestClient(
        create_app(
            project_deletion_repository=ProjectDeletionRepository(database),
            service_token=SERVICE_TOKEN,
        )
    )

    response = client.request(
        "DELETE",
        f"/internal/v1/projects/{project_id}/memories",
        json={"userId": user_id, "projectId": "different-project"},
        headers=_headers(f"delete:{user_id}:{project_id}"),
    )

    assert response.status_code == 422
    assert _counts(database, user_id, project_id)["memory_versions"] == 1


def test_last_project_deletion_starts_generation_cleanup_grace(
    database,
) -> None:
    user_id = "user-delete-lifecycle"
    project_id = "project-delete-lifecycle"
    with database.transaction() as connection:
        connection.execute(
            """
            TRUNCATE memory_jobs, project_memory_state,
                     embedding_generation_lifecycle CASCADE
            """
        )
    _seed_project_graph(
        database,
        user_id=user_id,
        project_id=project_id,
        suffix="lifecycle",
    )
    from shrimpcrab.memory.repositories.reviews import ProjectDeletionRepository

    ProjectDeletionRepository(database).delete(
        idempotency_key=f"delete:{user_id}:{project_id}",
        request=ProjectMemoryDeletionRequest(
            user_id=user_id,
            project_id=project_id,
        ),
    )

    with database.transaction() as connection:
        lifecycle = connection.execute(
            """
            SELECT last_deactivated_at
            FROM embedding_generation_lifecycle
            WHERE generation = 1
            """
        ).fetchone()
    assert lifecycle is not None
    assert lifecycle.last_deactivated_at is not None


def test_accept_waits_for_project_fence_before_tombstone_check(
    database,
) -> None:
    from shrimpcrab.memory.db import lock_project_write
    from shrimpcrab.memory.repositories.reviews import ProjectDeletedError

    user_id = "user-accept-delete-race"
    project_id = "project-accept-delete-race"
    request = CurationJobRequest(
        schema_version="1.0",
        user_id=user_id,
        project_id=project_id,
        execution_id="race-workflow",
        execution_status="succeeded",
        workflow_completed_at=datetime.now(UTC),
        curator_version="curator-v1",
        total_content_size_bytes=1,
        sources=[
            SourceManifestItem(
                source_id="race-source",
                source_type="project_document",
                content_hash="sha256:" + ("f" * 64),
                content_size_bytes=1,
                authority_rank=80,
                observed_at=datetime.now(UTC),
            )
        ],
    )
    started = Event()

    def accept():
        started.set()
        return JobRepository(database).accept(
            curation_job_idempotency_key(request),
            request,
        )

    with ThreadPoolExecutor(max_workers=1) as executor:
        with database.pool.connection() as connection:
            with connection.transaction():
                lock_project_write(connection, user_id, project_id)
                future = executor.submit(accept)
                assert started.wait(timeout=2)
                connection.execute(
                    """
                    INSERT INTO project_memory_deletions (
                      user_id, project_id, idempotency_key
                    ) VALUES (%s, %s, %s)
                    """,
                    (
                        user_id,
                        project_id,
                        f"delete:{user_id}:{project_id}",
                    ),
                )
        with pytest.raises(ProjectDeletedError):
            future.result(timeout=2)
    with database.transaction() as connection:
        count = connection.execute(
            """
            SELECT count(*) AS value FROM memory_jobs
            WHERE user_id = %s AND project_id = %s
            """,
            (user_id, project_id),
        ).fetchone()
    assert count.value == 0
