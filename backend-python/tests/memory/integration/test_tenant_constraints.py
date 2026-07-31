from __future__ import annotations

from uuid import uuid4

import pytest
from psycopg import errors


def _insert_job(connection, *, user_id: str, project_id: str):
    job_id = uuid4()
    connection.execute(
        """
        INSERT INTO memory_jobs (
          id, idempotency_key, user_id, project_id, execution_id,
          curator_version, manifest, status, stage
        ) VALUES (%s, %s, %s, %s, %s, 'curator-v1', '{}', 'pending', 'accepted')
        """,
        (
            job_id,
            f"{project_id}:execution-{job_id}:curator-v1",
            user_id,
            project_id,
            f"execution-{job_id}",
        ),
    )
    return job_id


def _insert_entry(connection, *, user_id: str, project_id: str):
    entry_id = uuid4()
    connection.execute(
        """
        INSERT INTO memory_entries (
          id, user_id, project_id, type, topic_key, status,
          importance, project_revision
        ) VALUES (%s, %s, %s, 'semantic', %s, 'active', 0.5, 1)
        """,
        (entry_id, user_id, project_id, f"topic-{entry_id}"),
    )
    return entry_id


def _insert_version(
    connection,
    *,
    user_id: str,
    project_id: str,
    memory_id,
):
    version_id = uuid4()
    connection.execute(
        """
        INSERT INTO memory_versions (
          id, user_id, project_id, memory_id, version_no, content,
          confidence, authority_rank, valid_from, curator_version,
          search_text, lexical_document
        ) VALUES (
          %s, %s, %s, %s, 1, 'content', 0.9, 80, now(), 'curator-v1',
          'content', to_tsvector('simple', 'content')
        )
        """,
        (version_id, user_id, project_id, memory_id),
    )
    return version_id


def _insert_candidate(
    connection,
    *,
    user_id: str,
    project_id: str,
    job_id,
):
    candidate_id = uuid4()
    connection.execute(
        """
        INSERT INTO memory_candidates (
          id, user_id, project_id, job_id, type, topic_key,
          normalized_content, confidence, proposed_operation, status
        ) VALUES (
          %s, %s, %s, %s, 'semantic', %s, 'content', 0.9, 'insert', 'pending'
        )
        """,
        (
            candidate_id,
            user_id,
            project_id,
            job_id,
            f"topic-{candidate_id}",
        ),
    )
    return candidate_id


def test_version_cannot_reference_entry_from_another_tenant(
    db_connection,
) -> None:
    entry_id = _insert_entry(
        db_connection, user_id="user-a", project_id="project-a"
    )
    with pytest.raises(errors.ForeignKeyViolation):
        with db_connection.transaction():
            _insert_version(
                db_connection,
                user_id="user-b",
                project_id="project-b",
                memory_id=entry_id,
            )


def test_candidate_cannot_reference_job_from_another_tenant(
    db_connection,
) -> None:
    job_id = _insert_job(
        db_connection, user_id="user-a", project_id="project-a"
    )
    with pytest.raises(errors.ForeignKeyViolation):
        with db_connection.transaction():
            _insert_candidate(
                db_connection,
                user_id="user-b",
                project_id="project-b",
                job_id=job_id,
            )


def test_version_source_join_cannot_cross_tenants(db_connection) -> None:
    entry_id = _insert_entry(
        db_connection, user_id="user-a", project_id="project-a"
    )
    version_id = _insert_version(
        db_connection,
        user_id="user-a",
        project_id="project-a",
        memory_id=entry_id,
    )
    source_id = uuid4()
    db_connection.execute(
        """
        INSERT INTO memory_sources (
          id, user_id, project_id, source_type, content_hash,
          observed_at, authority_rank
        ) VALUES (
          %s, 'user-b', 'project-b', 'project_document',
          %s, now(), 80
        )
        """,
        (source_id, "sha256:" + ("a" * 64)),
    )

    with pytest.raises(errors.ForeignKeyViolation):
        with db_connection.transaction():
            db_connection.execute(
                """
                INSERT INTO memory_version_sources (
                  user_id, project_id, version_id, source_id
                ) VALUES ('user-a', 'project-a', %s, %s)
                """,
                (version_id, source_id),
            )


def test_review_item_cannot_reference_candidate_from_another_tenant(
    db_connection,
) -> None:
    job_id = _insert_job(
        db_connection, user_id="user-a", project_id="project-a"
    )
    candidate_id = _insert_candidate(
        db_connection,
        user_id="user-a",
        project_id="project-a",
        job_id=job_id,
    )
    with pytest.raises(errors.ForeignKeyViolation):
        with db_connection.transaction():
            db_connection.execute(
                """
                INSERT INTO memory_review_items (
                  id, user_id, project_id, candidate_id, reason
                ) VALUES (
                  gen_random_uuid(), 'user-b', 'project-b', %s, 'conflict'
                )
                """,
                (candidate_id,),
            )


def test_embedding_cannot_reference_version_from_another_tenant(
    db_connection,
) -> None:
    entry_id = _insert_entry(
        db_connection, user_id="user-a", project_id="project-a"
    )
    version_id = _insert_version(
        db_connection,
        user_id="user-a",
        project_id="project-a",
        memory_id=entry_id,
    )
    with pytest.raises(errors.ForeignKeyViolation):
        with db_connection.transaction():
            db_connection.execute(
                """
                INSERT INTO memory_embeddings (
                  id, user_id, project_id, version_id,
                  generation, model, dimension, embedding
                ) VALUES (
                  gen_random_uuid(), 'user-b', 'project-b', %s,
                  1, 'test', 3, '[1,2,3]'
                )
                """,
                (version_id,),
            )
