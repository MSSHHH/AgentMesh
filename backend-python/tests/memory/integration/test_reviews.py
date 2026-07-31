from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4
from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
import pytest

from shrimpcrab.memory.main import create_app
from shrimpcrab.memory.contracts import ReviewResolutionRequest
from shrimpcrab.memory.repositories.reviews import (
    ReviewConflictError,
    ReviewRepository,
)


SERVICE_TOKEN = "review-service-token"
MAX_REVIEW_REASON_BYTES = 4_096
MAX_REVIEW_CORRECTION_BYTES = 12 * 1_024


def _headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {SERVICE_TOKEN}"}


def _seed_review(
    database,
    *,
    user_id: str = "user-review",
    project_id: str = "project-review",
) -> dict[str, object]:
    job_id = uuid4()
    source_id = uuid4()
    candidate_id = uuid4()
    memory_id = uuid4()
    version_id = uuid4()
    review_id = uuid4()
    now = datetime.now(UTC)
    manifest = {
        "schemaVersion": "1.0",
        "userId": user_id,
        "projectId": project_id,
        "executionId": "workflow-review",
        "executionStatus": "succeeded",
        "curatorVersion": "curator-v1",
        "totalContentSizeBytes": 10,
        "sources": [],
    }
    with database.transaction() as connection:
        connection.execute(
            """
            TRUNCATE memory_jobs, memory_entries, memory_sources,
                     project_memory_state CASCADE
            """
        )
        connection.execute(
            """
            INSERT INTO memory_jobs (
              id, idempotency_key, user_id, project_id, execution_id,
              curator_version, manifest, status, stage
            ) VALUES (
              %(job_id)s, %(key)s, %(user_id)s, %(project_id)s,
              'workflow-review', 'curator-v1', %(manifest)s,
              'completed', 'completed'
            )
            """,
            {
                "job_id": job_id,
                "key": f"{project_id}:workflow-review:curator-v1",
                "user_id": user_id,
                "project_id": project_id,
                "manifest": Jsonb(manifest),
            },
        )
        connection.execute(
            """
            INSERT INTO memory_sources (
              id, user_id, project_id, source_type, execution_id,
              logical_path, content_hash, evidence_excerpt, observed_at,
              authority_rank
            ) VALUES (
              %(source_id)s, %(user_id)s, %(project_id)s, 'agent_output',
              'workflow-review', 'result.md', %(content_hash)s,
              'Use SQLite for the project database.', %(now)s, 40
            )
            """,
            {
                "source_id": source_id,
                "user_id": user_id,
                "project_id": project_id,
                "content_hash": "sha256:" + ("a" * 64),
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
              'semantic', 'database', 'Use SQLite for the project database.',
              '{}'::jsonb, 0.8, 'REVIEW', 'review', 'workflow-review'
            )
            """,
            {
                "candidate_id": candidate_id,
                "user_id": user_id,
                "project_id": project_id,
                "job_id": job_id,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_candidate_sources (
              user_id, project_id, candidate_id, source_id, execution_id,
              source_order
            ) VALUES (
              %(user_id)s, %(project_id)s, %(candidate_id)s, %(source_id)s,
              'workflow-review', 0
            )
            """,
            {
                "user_id": user_id,
                "project_id": project_id,
                "candidate_id": candidate_id,
                "source_id": source_id,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_entries (
              id, user_id, project_id, type, topic_key, status,
              current_version_id, importance, project_revision
            ) VALUES (
              %(memory_id)s, %(user_id)s, %(project_id)s, 'semantic',
              'database', 'disputed', NULL, 0.9, 4
            )
            """,
            {
                "memory_id": memory_id,
                "user_id": user_id,
                "project_id": project_id,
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
              'Use PostgreSQL for the project database.', '{}'::jsonb, 0.9,
              80, %(now)s, 'curator-v1',
              'use postgresql project database',
              to_tsvector('simple', 'use postgresql project database')
            )
            """,
            {
                "version_id": version_id,
                "user_id": user_id,
                "project_id": project_id,
                "memory_id": memory_id,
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
            UPDATE memory_entries
            SET current_version_id = %(version_id)s
            WHERE id = %(memory_id)s
            """,
            {"version_id": version_id, "memory_id": memory_id},
        )
        connection.execute(
            """
            INSERT INTO project_memory_state (
              user_id, project_id, current_revision, embedding_generation
            ) VALUES (%(user_id)s, %(project_id)s, 4, 1)
            """,
            {"user_id": user_id, "project_id": project_id},
        )
        connection.execute(
            """
            INSERT INTO memory_review_items (
              id, user_id, project_id, memory_id, candidate_id,
              current_version_id, reason, evidence, status
            ) VALUES (
              %(review_id)s, %(user_id)s, %(project_id)s, %(memory_id)s,
              %(candidate_id)s, %(version_id)s, 'equal_authority_conflict',
              '[]'::jsonb, 'pending'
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
    return {
        "review_id": review_id,
        "memory_id": memory_id,
        "version_id": version_id,
        "candidate_source_id": source_id,
        "user_id": user_id,
        "project_id": project_id,
    }


def _client(database) -> TestClient:
    from shrimpcrab.memory.repositories.reviews import ReviewRepository

    return TestClient(
        create_app(
            review_repository=ReviewRepository(database),
            service_token=SERVICE_TOKEN,
        )
    )


def test_review_list_and_detail_are_tenant_scoped(database) -> None:
    seeded = _seed_review(database)
    client = _client(database)

    listed = client.get(
        "/internal/v1/reviews",
        params={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
        },
        headers=_headers(),
    )
    detail = client.get(
        f"/internal/v1/reviews/{seeded['review_id']}",
        params={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
        },
        headers=_headers(),
    )
    wrong_tenant = client.get(
        f"/internal/v1/reviews/{seeded['review_id']}",
        params={"userId": "other-user", "projectId": "other-project"},
        headers=_headers(),
    )

    assert listed.status_code == 200
    assert [item["reviewId"] for item in listed.json()["items"]] == [
        str(seeded["review_id"])
    ]
    assert listed.json()["projectRevision"] == 4
    assert detail.status_code == 200
    assert detail.json()["candidate"]["content"] == (
        "Use SQLite for the project database."
    )
    assert detail.json()["currentVersion"]["authorityRank"] == 80
    assert wrong_tenant.status_code == 404


def test_review_list_has_stable_bounded_offset_pagination(database) -> None:
    seeded = _seed_review(database)
    with database.transaction() as connection:
        second_candidate = uuid4()
        second_review = uuid4()
        connection.execute(
            """
            INSERT INTO memory_candidates (
              id, user_id, project_id, job_id, type, topic_key,
              normalized_content, structured_value, confidence,
              proposed_operation, status, execution_id
            )
            SELECT %(candidate_id)s, user_id, project_id, job_id, type,
                   'cache', 'Use Redis.', structured_value, confidence,
                   'REVIEW', 'review', execution_id
            FROM memory_candidates WHERE id = (
              SELECT candidate_id FROM memory_review_items WHERE id = %(review_id)s
            )
            """,
            {"candidate_id": second_candidate, "review_id": seeded["review_id"]},
        )
        connection.execute(
            """
            INSERT INTO memory_candidate_sources (
              user_id, project_id, candidate_id, source_id, execution_id,
              source_order
            )
            SELECT user_id, project_id, %(candidate_id)s, source_id,
                   execution_id, source_order
            FROM memory_candidate_sources
            WHERE candidate_id = (
              SELECT candidate_id FROM memory_review_items WHERE id = %(review_id)s
            )
            """,
            {"candidate_id": second_candidate, "review_id": seeded["review_id"]},
        )
        connection.execute(
            """
            INSERT INTO memory_review_items (
              id, user_id, project_id, candidate_id, reason, evidence,
              status, created_at
            ) VALUES (
              %(second_review)s, %(user_id)s, %(project_id)s,
              %(candidate_id)s, 'review', '[]'::jsonb, 'pending',
              now() + interval '1 second'
            )
            """,
            {
                "second_review": second_review,
                "candidate_id": second_candidate,
                "user_id": seeded["user_id"],
                "project_id": seeded["project_id"],
            },
        )
    client = _client(database)
    first = client.get(
        "/internal/v1/reviews",
        params={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "limit": 1,
            "offset": 0,
        },
        headers=_headers(),
    )
    second = client.get(
        "/internal/v1/reviews",
        params={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "limit": 1,
            "offset": first.json()["nextOffset"],
        },
        headers=_headers(),
    )

    assert first.status_code == 200
    assert len(first.json()["items"]) == 1
    assert first.json()["nextOffset"] == 1
    assert [item["reviewId"] for item in second.json()["items"]] == [
        str(second_review)
    ]
    assert second.json()["nextOffset"] is None


def test_review_resolution_enforces_shared_utf8_byte_caps(database) -> None:
    seeded = _seed_review(database)
    client = _client(database)
    too_large_reason = "界" * (MAX_REVIEW_REASON_BYTES // 3 + 1)
    too_large_correction = "界" * (
        MAX_REVIEW_CORRECTION_BYTES // 3 + 1
    )

    reason_response = client.post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "reject",
            "correction": None,
            "expectedRevision": 4,
            "reason": too_large_reason,
        },
        headers=_headers(),
    )
    correction_response = client.post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "correct",
            "correction": too_large_correction,
            "expectedRevision": 4,
            "reason": "bounded",
        },
        headers=_headers(),
    )

    assert reason_response.status_code == 422
    assert correction_response.status_code == 422


def test_approval_creates_rank_100_user_source_and_immutable_version(
    database,
) -> None:
    seeded = _seed_review(database)
    client = _client(database)

    response = client.post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "approve",
            "correction": None,
            "expectedRevision": 4,
            "reason": "The project owner confirmed SQLite.",
        },
        headers=_headers(),
    )

    assert response.status_code == 200
    assert response.json()["projectRevision"] == 5
    with database.transaction() as connection:
        old_version = connection.execute(
            """
            SELECT content, authority_rank, valid_to
            FROM memory_versions WHERE id = %s
            """,
            (seeded["version_id"],),
        ).fetchone()
        current = connection.execute(
            """
            SELECT entry.status, version.id, version.version_no,
                   version.content, version.authority_rank,
                   version.supersedes_version_id
            FROM memory_entries AS entry
            JOIN memory_versions AS version
              ON version.id = entry.current_version_id
            WHERE entry.id = %s
            """,
            (seeded["memory_id"],),
        ).fetchone()
        sources = connection.execute(
            """
            SELECT source.source_type, source.authority_rank,
                   source.content_hash
            FROM memory_version_sources AS link
            JOIN memory_sources AS source ON source.id = link.source_id
            WHERE link.version_id = %s
            """,
            (current.id,),
        ).fetchall()
        audit = connection.execute(
            """
            SELECT status, resolution, resolved_by_user_id,
                   resolution_reason, resolved_at
            FROM memory_review_items WHERE id = %s
            """,
            (seeded["review_id"],),
        ).fetchone()

    assert old_version.content == "Use PostgreSQL for the project database."
    assert old_version.authority_rank == 80
    assert old_version.valid_to is not None
    assert current.status == "active"
    assert current.version_no == 2
    assert current.content == "Use SQLite for the project database."
    assert current.authority_rank == 100
    assert current.supersedes_version_id == seeded["version_id"]
    assert [(row.source_type, row.authority_rank) for row in sources] == [
        ("user_confirmation", 100)
    ]
    assert audit.status == "approved"
    assert audit.resolution == "approve"
    assert audit.resolved_by_user_id == seeded["user_id"]
    assert audit.resolution_reason == "The project owner confirmed SQLite."
    assert audit.resolved_at is not None


def test_correction_preserves_candidate_source_and_records_user_edit(
    database,
) -> None:
    seeded = _seed_review(database)
    client = _client(database)

    response = client.post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "correct",
            "correction": "Use CockroachDB for globally distributed projects.",
            "expectedRevision": 4,
            "reason": "Corrected by the project owner.",
        },
        headers=_headers(),
    )

    assert response.status_code == 200
    with database.transaction() as connection:
        original_source = connection.execute(
            """
            SELECT source_type, authority_rank, content_hash
            FROM memory_sources WHERE id = %s
            """,
            (seeded["candidate_source_id"],),
        ).fetchone()
        current = connection.execute(
            """
            SELECT version.id, version.content, version.authority_rank
            FROM memory_entries AS entry
            JOIN memory_versions AS version
              ON version.id = entry.current_version_id
            WHERE entry.id = %s
            """,
            (seeded["memory_id"],),
        ).fetchone()
        linked = connection.execute(
            """
            SELECT source.source_type, source.authority_rank
            FROM memory_version_sources AS link
            JOIN memory_sources AS source ON source.id = link.source_id
            WHERE link.version_id = %s
            """,
            (current.id,),
        ).fetchall()

    assert (
        original_source.source_type,
        original_source.authority_rank,
        original_source.content_hash,
    ) == ("agent_output", 40, "sha256:" + ("a" * 64))
    assert current.content == (
        "Use CockroachDB for globally distributed projects."
    )
    assert current.authority_rank == 100
    assert [(row.source_type, row.authority_rank) for row in linked] == [
        ("user_confirmation", 100)
    ]


def test_reject_closes_review_without_creating_or_mutating_versions(
    database,
) -> None:
    seeded = _seed_review(database)
    client = _client(database)

    response = client.post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "reject",
            "correction": None,
            "expectedRevision": 4,
            "reason": "The proposed claim is incorrect.",
        },
        headers=_headers(),
    )

    assert response.status_code == 200
    assert response.json()["projectRevision"] == 5
    with database.transaction() as connection:
        versions = connection.execute(
            """
            SELECT id, content, authority_rank, valid_to
            FROM memory_versions WHERE memory_id = %s
            """,
            (seeded["memory_id"],),
        ).fetchall()
        review = connection.execute(
            """
            SELECT status, resolution, resolved_by_user_id,
                   resolution_reason
            FROM memory_review_items WHERE id = %s
            """,
            (seeded["review_id"],),
        ).fetchone()

    assert len(versions) == 1
    assert versions[0].id == seeded["version_id"]
    assert versions[0].valid_to is None
    assert review.status == "rejected"
    assert review.resolution == "reject"
    assert review.resolved_by_user_id == seeded["user_id"]
    assert review.resolution_reason == "The proposed claim is incorrect."


def test_resolution_rejects_stale_project_revision(database) -> None:
    seeded = _seed_review(database)
    client = _client(database)

    response = client.post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "approve",
            "correction": None,
            "expectedRevision": 3,
            "reason": "Stale browser state.",
        },
        headers=_headers(),
    )

    assert response.status_code == 409
    with database.transaction() as connection:
        review = connection.execute(
            "SELECT status FROM memory_review_items WHERE id = %s",
            (seeded["review_id"],),
        ).fetchone()
        count = connection.execute(
            "SELECT count(*) AS value FROM memory_versions"
        ).fetchone()
    assert review.status == "pending"
    assert count.value == 1


def test_approval_creates_first_memory_when_revision_zero_state_exists(
    database,
) -> None:
    seeded = _seed_review(database)
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE memory_review_items
            SET memory_id = NULL, current_version_id = NULL
            WHERE id = %s
            """,
            (seeded["review_id"],),
        )
        connection.execute(
            "DELETE FROM memory_entries WHERE id = %s",
            (seeded["memory_id"],),
        )
        connection.execute(
            """
            UPDATE project_memory_state SET current_revision = 0
            WHERE user_id = %s AND project_id = %s
            """,
            (seeded["user_id"], seeded["project_id"]),
        )
    client = _client(database)

    response = client.post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "approve",
            "correction": None,
            "expectedRevision": 0,
            "reason": "Owner promoted the pending proposal.",
        },
        headers=_headers(),
    )

    assert response.status_code == 200
    assert response.json()["projectRevision"] == 1
    with database.transaction() as connection:
        state = connection.execute(
            """
            SELECT current_revision FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (seeded["user_id"], seeded["project_id"]),
        ).fetchone()
        entry = connection.execute(
            """
            SELECT entry.status, version.authority_rank
            FROM memory_entries AS entry
            JOIN memory_versions AS version
              ON version.id = entry.current_version_id
            WHERE entry.user_id = %s AND entry.project_id = %s
            """,
            (seeded["user_id"], seeded["project_id"]),
        ).fetchone()
    assert state.current_revision == 1
    assert (entry.status, entry.authority_rank) == ("active", 100)


@pytest.mark.parametrize(
    "operation",
    ["INSERT", "MERGE", "SUPERSEDE", "DISPUTE", "IGNORE", "REVIEW"],
)
def test_reject_preserves_curator_operation_and_resolves_entry_state(
    database,
    operation: str,
) -> None:
    seeded = _seed_review(database)
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE memory_candidates
            SET proposed_operation = %s, decision = %s
            WHERE id = (
              SELECT candidate_id FROM memory_review_items WHERE id = %s
            )
            """,
            (operation, operation, seeded["review_id"]),
        )
        connection.execute(
            "UPDATE memory_entries SET status = 'disputed' WHERE id = %s",
            (seeded["memory_id"],),
        )
    response = _client(database).post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "reject",
            "correction": None,
            "expectedRevision": 4,
            "reason": "Owner rejected this candidate.",
        },
        headers=_headers(),
    )

    assert response.status_code == 200
    with database.transaction() as connection:
        candidate = connection.execute(
            """
            SELECT proposed_operation, decision, status
            FROM memory_candidates
            WHERE id = (
              SELECT candidate_id FROM memory_review_items WHERE id = %s
            )
            """,
            (seeded["review_id"],),
        ).fetchone()
        entry = connection.execute(
            "SELECT status FROM memory_entries WHERE id = %s",
            (seeded["memory_id"],),
        ).fetchone()
    assert candidate.proposed_operation == operation
    assert candidate.decision == operation
    assert candidate.status == "rejected"
    assert entry.status == "active"


def test_approve_merge_attaches_confirmation_without_new_version(
    database,
) -> None:
    seeded = _seed_review(database)
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE memory_candidates
            SET proposed_operation = 'MERGE', decision = 'MERGE',
                normalized_content = 'Use PostgreSQL for the project database.'
            WHERE id = (
              SELECT candidate_id FROM memory_review_items WHERE id = %s
            )
            """,
            (seeded["review_id"],),
        )
    response = _client(database).post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "approve",
            "correction": None,
            "expectedRevision": 4,
            "reason": "Owner confirmed supporting evidence.",
        },
        headers=_headers(),
    )
    assert response.status_code == 200
    with database.transaction() as connection:
        versions = connection.execute(
            "SELECT count(*) AS value FROM memory_versions WHERE memory_id = %s",
            (seeded["memory_id"],),
        ).fetchone()
        confirmations = connection.execute(
            """
            SELECT count(*) AS value
            FROM memory_version_sources AS link
            JOIN memory_sources AS source ON source.id = link.source_id
            WHERE link.version_id = %s
              AND source.source_type = 'user_confirmation'
            """,
            (seeded["version_id"],),
        ).fetchone()
    assert versions.value == 1
    assert confirmations.value == 1


def test_correct_ignore_writes_user_version_and_accepts_candidate(
    database,
) -> None:
    seeded = _seed_review(database)
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE memory_candidates
            SET proposed_operation = 'IGNORE', decision = 'IGNORE'
            WHERE id = (
              SELECT candidate_id FROM memory_review_items WHERE id = %s
            )
            """,
            (seeded["review_id"],),
        )

    response = _client(database).post(
        f"/internal/v1/reviews/{seeded['review_id']}/resolve",
        json={
            "userId": seeded["user_id"],
            "projectId": seeded["project_id"],
            "resolution": "correct",
            "correction": "Use PostgreSQL 17 for the project database.",
            "expectedRevision": 4,
            "reason": "Owner supplied the authoritative correction.",
        },
        headers=_headers(),
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["projectRevision"] == 5
    assert payload["memoryId"] == str(seeded["memory_id"])
    assert payload["versionId"] != str(seeded["version_id"])
    assert payload["review"]["status"] == "corrected"
    assert payload["review"]["resolution"] == "correct"
    with database.transaction() as connection:
        candidate = connection.execute(
            """
            SELECT proposed_operation, decision, status
            FROM memory_candidates
            WHERE id = (
              SELECT candidate_id FROM memory_review_items WHERE id = %s
            )
            """,
            (seeded["review_id"],),
        ).fetchone()
        entry = connection.execute(
            """
            SELECT status, current_version_id, project_revision
            FROM memory_entries
            WHERE id = %s
            """,
            (seeded["memory_id"],),
        ).fetchone()
        versions = connection.execute(
            """
            SELECT id, content, authority_rank, valid_to
            FROM memory_versions
            WHERE memory_id = %s
            ORDER BY version_no
            """,
            (seeded["memory_id"],),
        ).fetchall()
        state = connection.execute(
            """
            SELECT current_revision
            FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (seeded["user_id"], seeded["project_id"]),
        ).fetchone()

    assert (
        candidate.proposed_operation,
        candidate.decision,
        candidate.status,
    ) == ("IGNORE", "IGNORE", "accepted")
    assert (
        entry.status,
        str(entry.current_version_id),
        entry.project_revision,
    ) == ("active", payload["versionId"], 5)
    assert len(versions) == 2
    assert versions[0].id == seeded["version_id"]
    assert versions[0].valid_to is not None
    assert (
        str(versions[1].id),
        versions[1].content,
        versions[1].authority_rank,
        versions[1].valid_to,
    ) == (
        payload["versionId"],
        "Use PostgreSQL 17 for the project database.",
        100,
        None,
    )
    assert state.current_revision == 5


def test_two_revision_zero_reviews_allow_only_one_commit(database) -> None:
    seeded = _seed_review(database)
    with database.transaction() as connection:
        original_candidate = connection.execute(
            "SELECT candidate_id FROM memory_review_items WHERE id = %s",
            (seeded["review_id"],),
        ).fetchone().candidate_id
        connection.execute(
            """
            UPDATE memory_review_items
            SET memory_id = NULL, current_version_id = NULL
            WHERE id = %s
            """,
            (seeded["review_id"],),
        )
        connection.execute(
            "DELETE FROM memory_entries WHERE id = %s",
            (seeded["memory_id"],),
        )
        second_candidate = uuid4()
        second_review = uuid4()
        connection.execute(
            """
            INSERT INTO memory_candidates (
              id, user_id, project_id, job_id, type, topic_key,
              normalized_content, structured_value, confidence,
              proposed_operation, status, execution_id
            )
            SELECT %(candidate_id)s, user_id, project_id, job_id, type,
                   'cache', 'Use Redis.', structured_value, confidence,
                   'REVIEW', 'review', execution_id
            FROM memory_candidates WHERE id = %(original)s
            """,
            {"candidate_id": second_candidate, "original": original_candidate},
        )
        connection.execute(
            """
            INSERT INTO memory_candidate_sources (
              user_id, project_id, candidate_id, source_id, execution_id,
              source_order
            )
            SELECT user_id, project_id, %(candidate_id)s, source_id,
                   execution_id, source_order
            FROM memory_candidate_sources WHERE candidate_id = %(original)s
            """,
            {"candidate_id": second_candidate, "original": original_candidate},
        )
        connection.execute(
            """
            INSERT INTO memory_review_items (
              id, user_id, project_id, candidate_id, reason, evidence, status
            ) VALUES (
              %(review_id)s, %(user_id)s, %(project_id)s, %(candidate_id)s,
              'review', '[]'::jsonb, 'pending'
            )
            """,
            {
                "review_id": second_review,
                "candidate_id": second_candidate,
                "user_id": seeded["user_id"],
                "project_id": seeded["project_id"],
            },
        )
        connection.execute(
            """
            DELETE FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (seeded["user_id"], seeded["project_id"]),
        )

    def resolve(review_id):
        return ReviewRepository(database).resolve(
            review_id,
            ReviewResolutionRequest(
                user_id=seeded["user_id"],
                project_id=seeded["project_id"],
                resolution="approve",
                correction=None,
                expected_revision=0,
                reason="Concurrent owner decision.",
            ),
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(resolve, review_id)
            for review_id in (seeded["review_id"], second_review)
        ]
        outcomes = []
        for future in futures:
            try:
                outcomes.append(future.result())
            except ReviewConflictError:
                outcomes.append("conflict")
    assert sum(item == "conflict" for item in outcomes) == 1
    with database.transaction() as connection:
        state = connection.execute(
            """
            SELECT current_revision FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (seeded["user_id"], seeded["project_id"]),
        ).fetchone()
    assert state.current_revision == 1
