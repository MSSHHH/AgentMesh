"""Tenant-scoped review resolution and Project-memory deletion."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from typing import Any
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from shrimpcrab.memory.contracts import (
    ProjectMemoryDeletionRequest,
    ReviewCandidate,
    ReviewCurrentVersion,
    ReviewItemResponse,
    ReviewListResponse,
    ReviewResolutionRequest,
    ReviewResolutionResponse,
    SourceReference,
)
from shrimpcrab.memory.db import (
    Database,
    ProjectDeletedError,
    ensure_project_state,
    lock_embedding_generation_mutation,
    lock_project_write,
)
from shrimpcrab.memory.retrieval.lexical import normalize_lexical_text


class ReviewNotFoundError(KeyError):
    """The review does not exist in the supplied tenant."""


class ReviewConflictError(RuntimeError):
    """The review or Project revision changed before resolution."""


class ProjectDeletionConflictError(RuntimeError):
    """The deletion key does not represent the requested tenant."""


@dataclass(frozen=True, slots=True)
class ProjectDeletionResult:
    already_deleted: bool


class ReviewRepository:
    def __init__(
        self,
        database: Database,
        *,
        default_embedding_generation: int = 1,
    ) -> None:
        if default_embedding_generation < 1:
            raise ValueError("default embedding generation must be positive")
        self._database = database
        self._default_embedding_generation = default_embedding_generation

    def list_pending(
        self,
        *,
        user_id: str,
        project_id: str,
        limit: int = 50,
        offset: int = 0,
    ) -> ReviewListResponse:
        if not 1 <= limit <= 100 or offset < 0:
            raise ValueError("invalid review pagination")
        with self._database.transaction() as connection:
            _assert_project_not_deleted(connection, user_id, project_id)
            revision = _project_revision(connection, user_id, project_id)
            rows = connection.execute(
                """
                SELECT review.id
                FROM memory_review_items AS review
                WHERE review.user_id = %(user_id)s
                  AND review.project_id = %(project_id)s
                  AND review.status = 'pending'
                ORDER BY review.created_at, review.id
                LIMIT %(fetch_limit)s OFFSET %(offset)s
                """,
                {
                    "user_id": user_id,
                    "project_id": project_id,
                    "fetch_limit": limit + 1,
                    "offset": offset,
                },
            ).fetchall()
            has_more = len(rows) > limit
            rows = rows[:limit]
            items = [
                self._load_item(
                    connection,
                    row.id,
                    user_id=user_id,
                    project_id=project_id,
                )
                for row in rows
            ]
        return ReviewListResponse(
            project_revision=revision,
            items=items,
            next_offset=offset + limit if has_more else None,
        )

    def get(
        self, review_id: UUID, *, user_id: str, project_id: str
    ) -> ReviewItemResponse:
        with self._database.transaction() as connection:
            _assert_project_not_deleted(connection, user_id, project_id)
            return self._load_item(
                connection,
                review_id,
                user_id=user_id,
                project_id=project_id,
            )

    def resolve(
        self,
        review_id: UUID,
        request: ReviewResolutionRequest,
    ) -> ReviewResolutionResponse:
        with self._database.transaction() as connection:
            ensure_project_state(
                connection,
                request.user_id,
                request.project_id,
                self._default_embedding_generation,
            )
            lock_project_write(
                connection, request.user_id, request.project_id
            )
            _assert_project_not_deleted(
                connection, request.user_id, request.project_id
            )
            state = connection.execute(
                """
                SELECT current_revision
                FROM project_memory_state
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                FOR UPDATE
                """,
                {
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                },
            ).fetchone()
            current_revision = 0 if state is None else state.current_revision
            if current_revision != request.expected_revision:
                raise ReviewConflictError("project revision is stale")

            review = connection.execute(
                """
                SELECT id, memory_id, candidate_id, current_version_id,
                       status
                FROM memory_review_items
                WHERE id = %(review_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                FOR UPDATE
                """,
                {
                    "review_id": review_id,
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                },
            ).fetchone()
            if review is None:
                raise ReviewNotFoundError(review_id)
            if review.status != "pending":
                raise ReviewConflictError("review is already resolved")

            candidate = connection.execute(
                """
                SELECT id, type, topic_key, normalized_content,
                       structured_value, confidence, proposed_operation
                FROM memory_candidates
                WHERE id = %(candidate_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                FOR UPDATE
                """,
                {
                    "candidate_id": review.candidate_id,
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                },
            ).fetchone()
            if candidate is None:
                raise ReviewConflictError("review candidate is unavailable")

            if request.resolution == "reject":
                next_revision = current_revision
                if review.memory_id is not None:
                    restored = connection.execute(
                        """
                        UPDATE memory_entries
                        SET status = 'active', updated_at = now(),
                            project_revision = %(revision)s
                        WHERE id = %(memory_id)s
                          AND user_id = %(user_id)s
                          AND project_id = %(project_id)s
                          AND status = 'disputed'
                        RETURNING id
                        """,
                        {
                            "memory_id": review.memory_id,
                            "user_id": request.user_id,
                            "project_id": request.project_id,
                            "revision": current_revision + 1,
                        },
                    ).fetchone()
                    if restored is not None:
                        next_revision += 1
                        self._set_project_revision(
                            connection, request, next_revision
                        )
                self._close_review(
                    connection,
                    review_id,
                    request,
                    status="rejected",
                )
                connection.execute(
                    """
                    UPDATE memory_candidates
                    SET status = 'rejected',
                        decision = proposed_operation,
                        decision_reason = %(reason)s, decided_at = now()
                    WHERE id = %(candidate_id)s
                      AND user_id = %(user_id)s
                      AND project_id = %(project_id)s
                    """,
                    {
                        "candidate_id": candidate.id,
                        "user_id": request.user_id,
                        "project_id": request.project_id,
                        "reason": request.reason,
                    },
                )
                item = self._load_item(
                    connection,
                    review_id,
                    user_id=request.user_id,
                    project_id=request.project_id,
                )
                return ReviewResolutionResponse(
                    review=item,
                    project_revision=next_revision,
                    memory_id=(
                        None if review.memory_id is None
                        else str(review.memory_id)
                    ),
                    version_id=(
                        None
                        if review.current_version_id is None
                        else str(review.current_version_id)
                    ),
                )

            content = (
                candidate.normalized_content
                if request.resolution == "approve"
                else request.correction.strip()
            )
            if (
                request.resolution == "approve"
                and candidate.proposed_operation == "MERGE"
                and review.current_version_id is not None
            ):
                source_id = self._insert_user_source(
                    connection, request, content
                )
                connection.execute(
                    """
                    INSERT INTO memory_version_sources (
                      user_id, project_id, version_id, source_id
                    ) VALUES (
                      %(user_id)s, %(project_id)s, %(version_id)s,
                      %(source_id)s
                    )
                    """,
                    {
                        "user_id": request.user_id,
                        "project_id": request.project_id,
                        "version_id": review.current_version_id,
                        "source_id": source_id,
                    },
                )
                next_revision = current_revision + 1
                if review.memory_id is not None:
                    connection.execute(
                        """
                        UPDATE memory_entries
                        SET status = 'active',
                            project_revision = %(revision)s,
                            updated_at = now()
                        WHERE id = %(memory_id)s
                          AND user_id = %(user_id)s
                          AND project_id = %(project_id)s
                        """,
                        {
                            "memory_id": review.memory_id,
                            "revision": next_revision,
                            "user_id": request.user_id,
                            "project_id": request.project_id,
                        },
                    )
                self._set_project_revision(
                    connection, request, next_revision
                )
                memory_id = review.memory_id
                version_id = review.current_version_id
            elif (
                request.resolution == "approve"
                and candidate.proposed_operation == "IGNORE"
            ):
                memory_id = review.memory_id
                version_id = review.current_version_id
                next_revision = current_revision
            else:
                memory_id, version_id, next_revision = self._write_user_version(
                    connection,
                    request,
                    review,
                    candidate,
                    content=content,
                    current_revision=current_revision,
                )
            status = (
                "approved"
                if request.resolution == "approve"
                else "corrected"
            )
            self._close_review(
                connection,
                review_id,
                request,
                status=status,
            )
            connection.execute(
                """
                UPDATE memory_candidates
                SET status = %(status)s,
                    decision = proposed_operation,
                    decision_reason = %(reason)s, decided_at = now()
                WHERE id = %(candidate_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "candidate_id": candidate.id,
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                    "status": (
                        "ignored"
                        if (
                            request.resolution == "approve"
                            and candidate.proposed_operation == "IGNORE"
                        )
                        else "accepted"
                    ),
                    "reason": request.reason,
                },
            )
            item = self._load_item(
                connection,
                review_id,
                user_id=request.user_id,
                project_id=request.project_id,
            )
            return ReviewResolutionResponse(
                review=item,
                project_revision=next_revision,
                memory_id=None if memory_id is None else str(memory_id),
                version_id=None if version_id is None else str(version_id),
            )

    def _write_user_version(
        self,
        connection: Any,
        request: ReviewResolutionRequest,
        review: Any,
        candidate: Any,
        *,
        content: str,
        current_revision: int,
    ) -> tuple[UUID, UUID, int]:
        entry = None
        current = None
        if review.memory_id is not None:
            entry = connection.execute(
                """
                SELECT id, current_version_id, importance
                FROM memory_entries
                WHERE id = %(memory_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                FOR UPDATE
                """,
                {
                    "memory_id": review.memory_id,
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                },
            ).fetchone()
            if entry is None:
                raise ReviewConflictError("review memory is unavailable")
            if entry.current_version_id != review.current_version_id:
                raise ReviewConflictError("review version is stale")
            if entry.current_version_id is not None:
                current = connection.execute(
                    """
                    SELECT id, version_no
                    FROM memory_versions
                    WHERE id = %(version_id)s
                      AND user_id = %(user_id)s
                      AND project_id = %(project_id)s
                    FOR UPDATE
                    """,
                    {
                        "version_id": entry.current_version_id,
                        "user_id": request.user_id,
                        "project_id": request.project_id,
                    },
                ).fetchone()
                if current is None:
                    raise ReviewConflictError(
                        "review current version is unavailable"
                    )

        next_revision = current_revision + 1
        memory_id = uuid4() if entry is None else entry.id
        if entry is None:
            connection.execute(
                """
                INSERT INTO memory_entries (
                  id, user_id, project_id, type, topic_key, status,
                  current_version_id, importance, project_revision
                ) VALUES (
                  %(memory_id)s, %(user_id)s, %(project_id)s, %(type)s,
                  %(topic_key)s, 'active', NULL, 1.0, %(revision)s
                )
                """,
                {
                    "memory_id": memory_id,
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                    "type": candidate.type,
                    "topic_key": candidate.topic_key,
                    "revision": next_revision,
                },
            )
        if current is not None:
            connection.execute(
                """
                UPDATE memory_versions
                SET valid_to = now()
                WHERE id = %(version_id)s
                  AND user_id = %(user_id)s
                  AND project_id = %(project_id)s
                  AND valid_to IS NULL
                """,
                {
                    "version_id": current.id,
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                },
            )

        source_id = ReviewRepository._insert_user_source(
            connection, request, content
        )
        version_id = uuid4()
        version_no = 1 if current is None else current.version_no + 1
        structured_value = (
            candidate.structured_value
            if request.resolution == "approve"
            else {"userCorrection": True}
        )
        search_text = normalize_lexical_text(content)
        connection.execute(
            """
            INSERT INTO memory_versions (
              id, user_id, project_id, memory_id, version_no, content,
              structured_value, confidence, authority_rank, valid_from,
              supersedes_version_id, curator_version, search_text,
              lexical_document
            ) VALUES (
              %(version_id)s, %(user_id)s, %(project_id)s, %(memory_id)s,
              %(version_no)s, %(content)s, %(structured_value)s, 1.0, 100,
              now(), %(supersedes_version_id)s, 'user-review-v1',
              %(search_text)s, to_tsvector('simple', %(search_text)s)
            )
            """,
            {
                "version_id": version_id,
                "user_id": request.user_id,
                "project_id": request.project_id,
                "memory_id": memory_id,
                "version_no": version_no,
                "content": content,
                "structured_value": Jsonb(structured_value),
                "supersedes_version_id": (
                    None if current is None else current.id
                ),
                "search_text": search_text,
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
                "user_id": request.user_id,
                "project_id": request.project_id,
                "version_id": version_id,
                "source_id": source_id,
            },
        )
        connection.execute(
            """
            UPDATE memory_entries
            SET current_version_id = %(version_id)s, status = 'active',
                project_revision = %(revision)s, updated_at = now()
            WHERE id = %(memory_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
            """,
            {
                "version_id": version_id,
                "revision": next_revision,
                "memory_id": memory_id,
                "user_id": request.user_id,
                "project_id": request.project_id,
            },
        )
        connection.execute(
            """
            INSERT INTO project_memory_state (
              user_id, project_id, current_revision, embedding_generation
            ) VALUES (
              %(user_id)s, %(project_id)s, %(revision)s, %(generation)s
            )
            ON CONFLICT (user_id, project_id) DO UPDATE
            SET current_revision = EXCLUDED.current_revision,
                updated_at = now()
            """,
            {
                "user_id": request.user_id,
                "project_id": request.project_id,
                "revision": next_revision,
                "generation": self._default_embedding_generation,
            },
        )
        return memory_id, version_id, next_revision

    @staticmethod
    def _insert_user_source(
        connection: Any,
        request: ReviewResolutionRequest,
        content: str,
    ) -> UUID:
        source_id = uuid4()
        content_hash = "sha256:" + sha256(content.encode("utf-8")).hexdigest()
        connection.execute(
            """
            INSERT INTO memory_sources (
              id, user_id, project_id, source_type, content_hash,
              evidence_excerpt, observed_at, authority_rank
            ) VALUES (
              %(source_id)s, %(user_id)s, %(project_id)s,
              'user_confirmation', %(content_hash)s, %(content)s, now(), 100
            )
            """,
            {
                "source_id": source_id,
                "user_id": request.user_id,
                "project_id": request.project_id,
                "content_hash": content_hash,
                "content": content,
            },
        )
        return source_id

    @staticmethod
    def _set_project_revision(
        connection: Any,
        request: ReviewResolutionRequest,
        revision: int,
    ) -> None:
        connection.execute(
            """
            UPDATE project_memory_state
            SET current_revision = %(revision)s, updated_at = now()
            WHERE user_id = %(user_id)s AND project_id = %(project_id)s
            """,
            {
                "revision": revision,
                "user_id": request.user_id,
                "project_id": request.project_id,
            },
        )

    @staticmethod
    def _close_review(
        connection: Any,
        review_id: UUID,
        request: ReviewResolutionRequest,
        *,
        status: str,
    ) -> None:
        connection.execute(
            """
            UPDATE memory_review_items
            SET status = %(status)s, resolution = %(resolution)s,
                resolved_by_user_id = %(user_id)s,
                resolution_reason = %(reason)s, resolved_at = now()
            WHERE id = %(review_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND status = 'pending'
            """,
            {
                "status": status,
                "resolution": request.resolution,
                "reason": request.reason,
                "review_id": review_id,
                "user_id": request.user_id,
                "project_id": request.project_id,
            },
        )

    @staticmethod
    def _load_item(
        connection: Any,
        review_id: UUID,
        *,
        user_id: str,
        project_id: str,
    ) -> ReviewItemResponse:
        row = connection.execute(
            """
            SELECT review.id, review.user_id, review.project_id,
                   review.memory_id, review.reason, review.status,
                   review.resolution, review.resolved_by_user_id,
                   review.resolution_reason, review.created_at,
                   review.resolved_at,
                   candidate.id AS candidate_id, candidate.type,
                   candidate.topic_key,
                   candidate.normalized_content AS candidate_content,
                   candidate.confidence,
                   version.id AS version_id,
                   version.content AS version_content,
                   version.authority_rank
            FROM memory_review_items AS review
            JOIN memory_candidates AS candidate
              ON candidate.id = review.candidate_id
             AND candidate.user_id = review.user_id
             AND candidate.project_id = review.project_id
            LEFT JOIN memory_versions AS version
              ON version.id = review.current_version_id
             AND version.user_id = review.user_id
             AND version.project_id = review.project_id
            WHERE review.id = %(review_id)s
              AND review.user_id = %(user_id)s
              AND review.project_id = %(project_id)s
            """,
            {
                "review_id": review_id,
                "user_id": user_id,
                "project_id": project_id,
            },
        ).fetchone()
        if row is None:
            raise ReviewNotFoundError(review_id)
        source_rows = connection.execute(
            """
            SELECT source.id, source.source_type, source.logical_path,
                   source.content_hash, source.evidence_excerpt
            FROM memory_candidate_sources AS link
            JOIN memory_sources AS source
              ON source.id = link.source_id
             AND source.user_id = link.user_id
             AND source.project_id = link.project_id
            WHERE link.candidate_id = %(candidate_id)s
              AND link.user_id = %(user_id)s
              AND link.project_id = %(project_id)s
            ORDER BY link.source_order
            """,
            {
                "candidate_id": row.candidate_id,
                "user_id": user_id,
                "project_id": project_id,
            },
        ).fetchall()
        return ReviewItemResponse(
            review_id=str(row.id),
            user_id=row.user_id,
            project_id=row.project_id,
            memory_id=None if row.memory_id is None else str(row.memory_id),
            reason=row.reason,
            status=row.status,
            resolution=row.resolution,
            resolved_by_user_id=row.resolved_by_user_id,
            resolution_reason=row.resolution_reason,
            created_at=row.created_at,
            resolved_at=row.resolved_at,
            candidate=ReviewCandidate(
                candidate_id=str(row.candidate_id),
                type=row.type,
                topic_key=row.topic_key,
                content=row.candidate_content,
                confidence=row.confidence,
                sources=[
                    SourceReference(
                        source_id=str(source.id),
                        source_type=source.source_type,
                        logical_path=source.logical_path,
                        content_hash=source.content_hash,
                        evidence_excerpt=source.evidence_excerpt,
                    )
                    for source in source_rows
                ],
            ),
            current_version=(
                None
                if row.version_id is None
                else ReviewCurrentVersion(
                    version_id=str(row.version_id),
                    content=row.version_content,
                    authority_rank=row.authority_rank,
                )
            ),
        )


class ProjectDeletionRepository:
    def __init__(self, database: Database) -> None:
        self._database = database

    def delete(
        self,
        *,
        idempotency_key: str,
        request: ProjectMemoryDeletionRequest,
    ) -> ProjectDeletionResult:
        expected_key = (
            f"delete:{request.user_id}:{request.project_id}"
        )
        if idempotency_key != expected_key:
            raise ProjectDeletionConflictError(
                "idempotency key does not match deletion tenant"
            )
        with self._database.transaction() as connection:
            lock_embedding_generation_mutation(connection)
            lock_project_write(
                connection, request.user_id, request.project_id
            )
            state = connection.execute(
                """
                SELECT embedding_generation
                FROM project_memory_state
                WHERE user_id = %s AND project_id = %s
                FOR UPDATE
                """,
                (request.user_id, request.project_id),
            ).fetchone()
            if state is not None:
                connection.execute(
                    """
                    INSERT INTO embedding_generation_lifecycle (generation)
                    VALUES (%s)
                    ON CONFLICT (generation) DO NOTHING
                    """,
                    (state.embedding_generation,),
                )
                connection.execute(
                    """
                    SELECT generation
                    FROM embedding_generation_lifecycle
                    WHERE generation = %s
                    FOR UPDATE
                    """,
                    (state.embedding_generation,),
                )
            inserted = connection.execute(
                """
                INSERT INTO project_memory_deletions (
                  user_id, project_id, idempotency_key
                ) VALUES (%(user_id)s, %(project_id)s, %(key)s)
                ON CONFLICT (user_id, project_id) DO NOTHING
                RETURNING user_id
                """,
                {
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                    "key": idempotency_key,
                },
            ).fetchone()
            tombstone = connection.execute(
                """
                SELECT idempotency_key
                FROM project_memory_deletions
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                FOR UPDATE
                """,
                {
                    "user_id": request.user_id,
                    "project_id": request.project_id,
                },
            ).fetchone()
            if tombstone is None or tombstone.idempotency_key != idempotency_key:
                raise ProjectDeletionConflictError(
                    "Project deletion key conflicts with existing tombstone"
                )

            scope = {
                "user_id": request.user_id,
                "project_id": request.project_id,
            }
            connection.execute(
                """
                UPDATE memory_jobs
                SET status = 'cancelled', stage = 'cancelled',
                    lease_owner = NULL, lease_expires_at = NULL,
                    completed_at = now(), updated_at = now()
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                  AND status IN (
                    'pending', 'processing', 'retry_scheduled'
                  )
                """,
                scope,
            )
            for table in (
                "memory_review_items",
                "memory_candidate_sources",
                "memory_candidates",
                "memory_version_sources",
                "memory_embeddings",
            ):
                connection.execute(
                    f"""
                    DELETE FROM {table}
                    WHERE user_id = %(user_id)s
                      AND project_id = %(project_id)s
                    """,
                    scope,
                )
            connection.execute(
                """
                UPDATE memory_entries
                SET current_version_id = NULL
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                scope,
            )
            for table in (
                "memory_versions",
                "memory_entries",
                "memory_sources",
                "memory_jobs",
                "project_memory_state",
            ):
                connection.execute(
                    f"""
                    DELETE FROM {table}
                    WHERE user_id = %(user_id)s
                      AND project_id = %(project_id)s
                    """,
                    scope,
                )
            if state is not None:
                still_active = connection.execute(
                    """
                    SELECT 1
                    FROM project_memory_state
                    WHERE embedding_generation = %s
                    LIMIT 1
                    """,
                    (state.embedding_generation,),
                ).fetchone()
                if still_active is None:
                    connection.execute(
                        """
                        UPDATE embedding_generation_lifecycle
                        SET last_deactivated_at = now(), updated_at = now()
                        WHERE generation = %s
                        """,
                        (state.embedding_generation,),
                    )
        return ProjectDeletionResult(already_deleted=inserted is None)


def _project_revision(
    connection: Any, user_id: str, project_id: str
) -> int:
    row = connection.execute(
        """
        SELECT current_revision
        FROM project_memory_state
        WHERE user_id = %(user_id)s AND project_id = %(project_id)s
        """,
        {"user_id": user_id, "project_id": project_id},
    ).fetchone()
    return 0 if row is None else row.current_revision


def _assert_project_not_deleted(
    connection: Any, user_id: str, project_id: str
) -> None:
    deleted = connection.execute(
        """
        SELECT 1 FROM project_memory_deletions
        WHERE user_id = %(user_id)s AND project_id = %(project_id)s
        """,
        {"user_id": user_id, "project_id": project_id},
    ).fetchone()
    if deleted is not None:
        raise ProjectDeletedError("Project memory has been deleted")
