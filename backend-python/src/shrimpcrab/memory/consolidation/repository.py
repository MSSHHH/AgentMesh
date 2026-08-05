"""Deterministic orient/gather/prune persistence for auto-dream."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Sequence
from uuid import UUID, uuid4

from pgvector import Vector
from psycopg.types.json import Jsonb

from shrimpcrab.memory.consolidation.models import (
    ConsolidationOperation,
    ConsolidationResult,
    DriftSignal,
    EmbeddingInput,
    MemorySnapshot,
)
from shrimpcrab.memory.db import (
    Database,
    ensure_project_state,
    lock_project_write,
)
from shrimpcrab.memory.repositories.search import TenantScope
from shrimpcrab.memory.retrieval.lexical import normalize_lexical_text


DREAM_CURATOR_VERSION = "dream-v1"


@dataclass(frozen=True, slots=True)
class ProjectConsolidationState:
    user_id: str
    project_id: str
    current_revision: int
    embedding_generation: int
    last_consolidated_at: datetime | None


class ConsolidationRepository:
    """Snapshot, gate, and apply consolidation work per Project."""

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

    def due_projects(
        self,
        *,
        now: datetime,
        min_interval_hours: int,
        min_executions: int,
        limit: int = 50,
    ) -> tuple[TenantScope, ...]:
        if min_interval_hours < 1 or min_executions < 1 or limit < 1:
            raise ValueError("consolidation gates must be positive")
        with self._database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT state.user_id, state.project_id
                FROM project_memory_state AS state
                LEFT JOIN project_memory_deletions AS deletion
                  ON deletion.user_id = state.user_id
                 AND deletion.project_id = state.project_id
                WHERE deletion.user_id IS NULL
                  AND (
                    state.last_consolidated_at IS NULL
                    OR state.last_consolidated_at <= %(cutoff)s
                  )
                  AND (
                    SELECT count(DISTINCT source.execution_id)
                    FROM memory_sources AS source
                    WHERE source.user_id = state.user_id
                      AND source.project_id = state.project_id
                      AND (
                        state.last_consolidated_at IS NULL
                        OR source.observed_at > state.last_consolidated_at
                      )
                  ) >= %(min_executions)s
                ORDER BY
                  state.last_consolidated_at NULLS FIRST,
                  state.updated_at,
                  state.user_id,
                  state.project_id
                LIMIT %(limit)s
                """,
                {
                    "cutoff": now - timedelta(hours=min_interval_hours),
                    "min_executions": min_executions,
                    "limit": limit,
                },
            ).fetchall()
        return tuple(
            TenantScope(row.user_id, row.project_id) for row in rows
        )

    def state(self, scope: TenantScope) -> ProjectConsolidationState:
        with self._database.transaction() as connection:
            row = ensure_project_state(
                connection,
                scope.user_id,
                scope.project_id,
                self._default_embedding_generation,
            )
        return ProjectConsolidationState(
            user_id=scope.user_id,
            project_id=scope.project_id,
            current_revision=int(row.current_revision),
            embedding_generation=int(row.embedding_generation),
            last_consolidated_at=row.last_consolidated_at,
        )

    def snapshot(
        self,
        scope: TenantScope,
        *,
        limit: int = 200,
    ) -> tuple[MemorySnapshot, ...]:
        if limit < 1:
            raise ValueError("snapshot limit must be positive")
        with self._database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT e.id AS memory_id,
                       e.type,
                       e.topic_key,
                       e.description,
                       e.importance,
                       e.status,
                       v.id AS version_id,
                       v.content,
                       v.confidence,
                       v.authority_rank,
                       v.valid_from,
                       v.execution_id,
                       (
                         SELECT count(*)
                         FROM memory_version_sources AS link
                         WHERE link.version_id = v.id
                           AND link.user_id = e.user_id
                           AND link.project_id = e.project_id
                       ) AS source_count
                FROM memory_entries AS e
                JOIN memory_versions AS v
                  ON v.id = e.current_version_id
                 AND v.user_id = e.user_id
                 AND v.project_id = e.project_id
                WHERE e.user_id = %(user_id)s
                  AND e.project_id = %(project_id)s
                  AND e.status IN ('active', 'disputed')
                  AND v.valid_from <= now()
                  AND (v.valid_to IS NULL OR v.valid_to > now())
                ORDER BY e.updated_at DESC, e.id
                LIMIT %(limit)s
                """,
                {
                    "user_id": scope.user_id,
                    "project_id": scope.project_id,
                    "limit": limit,
                },
            ).fetchall()
        return tuple(
            MemorySnapshot(
                memory_id=row.memory_id,
                version_id=row.version_id,
                type=row.type,
                topic_key=row.topic_key,
                description=row.description or "",
                content=row.content,
                importance=float(row.importance),
                confidence=float(row.confidence),
                authority_rank=int(row.authority_rank),
                valid_from=row.valid_from,
                status=row.status,
                source_count=int(row.source_count),
                execution_id=row.execution_id,
            )
            for row in rows
        )

    def gather_drift(
        self,
        scope: TenantScope,
        *,
        snapshot: Sequence[MemorySnapshot],
        drift_days: int,
        now: datetime | None = None,
    ) -> tuple[DriftSignal, ...]:
        if drift_days < 1:
            raise ValueError("drift window must be positive")
        stamp = now or datetime.now(UTC)
        signals: list[DriftSignal] = []
        for memory in snapshot:
            valid_from = memory.valid_from
            if valid_from.tzinfo is None:
                valid_from = valid_from.replace(tzinfo=UTC)
            age_days = max(0, (stamp - valid_from).total_seconds() / 86_400)
            if age_days >= drift_days:
                signals.append(
                    DriftSignal(
                        version_id=memory.version_id,
                        kind="old",
                        detail=(
                            f"{int(age_days)} days old; verify it still "
                            "holds before trusting it"
                        ),
                    )
                )
            if memory.status == "disputed":
                signals.append(
                    DriftSignal(
                        version_id=memory.version_id,
                        kind="disputed",
                        detail="entry is disputed and needs resolution",
                    )
                )
            if memory.confidence < 0.5:
                signals.append(
                    DriftSignal(
                        version_id=memory.version_id,
                        kind="low_confidence",
                        detail=f"confidence {memory.confidence:.2f}",
                    )
                )
            if memory.importance < 0.25:
                signals.append(
                    DriftSignal(
                        version_id=memory.version_id,
                        kind="low_importance",
                        detail=f"importance {memory.importance:.2f}",
                    )
                )
        feedback_by_topic: dict[str, list[MemorySnapshot]] = {}
        for memory in snapshot:
            if memory.type == "feedback":
                feedback_by_topic.setdefault(memory.topic_key, []).append(
                    memory
                )
        for topic, items in feedback_by_topic.items():
            if len(items) > 3:
                signals.append(
                    DriftSignal(
                        version_id=items[0].version_id,
                        kind="feedback_cluster",
                        detail=(
                            f"{len(items)} feedback memories share topic "
                            f"'{topic}'; consider merging"
                        ),
                    )
                )
        return tuple(signals)

    def apply_plan(
        self,
        scope: TenantScope,
        operations: Sequence[ConsolidationOperation],
        embeddings: dict[str, EmbeddingInput],
        *,
        now: datetime | None = None,
    ) -> ConsolidationResult:
        stamp = now or datetime.now(UTC)
        with self._database.transaction() as connection:
            lock_project_write(connection, scope.user_id, scope.project_id)
            state = ensure_project_state(
                connection,
                scope.user_id,
                scope.project_id,
                self._default_embedding_generation,
            )
            revision = int(state.current_revision)
            applied = 0
            skipped: list[dict[str, str]] = []
            touched_versions: set[str] = set()
            for index, operation in enumerate(operations):
                error = self._apply_operation(
                    connection,
                    scope,
                    operation,
                    embeddings=embeddings,
                    revision=revision + applied + 1,
                    stamp=stamp,
                    touched_versions=touched_versions,
                )
                if error is None:
                    applied += 1
                else:
                    skipped.append(
                        {
                            "op": operation.op,
                            "reason": error,
                        }
                    )
            if applied:
                revision += applied
                connection.execute(
                    """
                    UPDATE project_memory_state
                    SET current_revision = %(revision)s,
                        updated_at = now()
                    WHERE user_id = %(user_id)s
                      AND project_id = %(project_id)s
                    """,
                    {
                        "revision": revision,
                        "user_id": scope.user_id,
                        "project_id": scope.project_id,
                    },
                )
            self._mark_consolidated(
                connection,
                scope,
                revision=revision,
                summary={
                    "applied": applied,
                    "skipped": skipped,
                },
            )
        return ConsolidationResult(
            project_revision=revision,
            applied=applied,
            skipped=len(skipped),
            summary={"skipped": skipped},
        )

    def _apply_operation(
        self,
        connection: Any,
        scope: TenantScope,
        operation: ConsolidationOperation,
        *,
        embeddings: dict[str, EmbeddingInput],
        revision: int,
        stamp: datetime,
        touched_versions: set[str],
    ) -> str | None:
        if operation.op == "merge":
            return self._apply_merge(
                connection,
                scope,
                operation,
                embeddings=embeddings,
                revision=revision,
                stamp=stamp,
                touched_versions=touched_versions,
            )
        if operation.op == "supersede":
            return self._apply_supersede(
                connection,
                scope,
                operation,
                embeddings=embeddings,
                revision=revision,
                stamp=stamp,
                touched_versions=touched_versions,
            )
        if operation.op == "archive":
            return self._apply_archive(
                connection,
                scope,
                operation,
                touched_versions=touched_versions,
            )
        if operation.op == "update_description":
            return self._apply_update_description(
                connection,
                scope,
                operation,
                touched_versions=touched_versions,
            )
        return f"unsupported op {operation.op}"

    def _apply_merge(
        self,
        connection: Any,
        scope: TenantScope,
        operation: ConsolidationOperation,
        *,
        embeddings: dict[str, EmbeddingInput],
        revision: int,
        stamp: datetime,
        touched_versions: set[str],
    ) -> str | None:
        keep_id = operation.keep_version_id
        absorb_ids = tuple(operation.absorb_version_ids)
        if not keep_id or not absorb_ids or not operation.content.strip():
            return "merge requires keepVersionId, absorbVersionIds, and content"
        if keep_id in touched_versions:
            return "keep version already modified in this pass"
        rows = connection.execute(
            """
            SELECT v.id::text, v.memory_id::text, e.type, e.topic_key,
                   v.content, v.confidence, v.authority_rank
            FROM memory_versions AS v
            JOIN memory_entries AS e
              ON e.id = v.memory_id
             AND e.user_id = v.user_id
             AND e.project_id = v.project_id
            WHERE v.id = ANY(%(ids)s::uuid[])
              AND v.user_id = %(user_id)s
              AND v.project_id = %(project_id)s
              AND e.status IN ('active', 'disputed')
              AND v.valid_to IS NULL
            """,
            {
                "ids": [keep_id, *absorb_ids],
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        ).fetchall()
        by_id = {row.id: row for row in rows}
        if keep_id not in by_id:
            return "keep version is not active"
        if any(absorb_id not in by_id for absorb_id in absorb_ids):
            return "absorb version is not active"
        keep = by_id[keep_id]
        if any(
            by_id[absorb_id].type != keep.type for absorb_id in absorb_ids
        ):
            return "merge requires the same memory type"
        new_version_id = _version_uuid(operation, keep_id)
        version_no = self._next_version_no(
            connection, scope, keep.memory_id
        )
        self._insert_dream_version(
            connection,
            scope,
            memory_id=keep.memory_id,
            version_id=new_version_id,
            version_no=version_no,
            content=operation.content,
            authority_rank=max(
                keep.authority_rank,
                *(by_id[absorb_id].authority_rank for absorb_id in absorb_ids),
            ),
            confidence=max(
                keep.confidence,
                *(by_id[absorb_id].confidence for absorb_id in absorb_ids),
            ),
            supersedes_version_id=UUID(keep_id),
            revision=revision,
            stamp=stamp,
            embedding=embeddings.get(new_version_id),
        )
        self._copy_sources(
            connection,
            scope,
            version_id=new_version_id,
            source_version_ids=(keep_id, *absorb_ids),
        )
        connection.execute(
            """
            UPDATE memory_entries
            SET description = %(description)s,
                current_version_id = %(version_id)s,
                status = 'active',
                updated_at = now()
            WHERE user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND id = %(memory_id)s
            """,
            {
                "description": operation.description or keep.description,
                "version_id": new_version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
                "memory_id": keep.memory_id,
            },
        )
        connection.execute(
            """
            UPDATE memory_versions
            SET valid_to = %(stamp)s
            WHERE id = ANY(%(ids)s::uuid[])
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND valid_to IS NULL
            """,
            {
                "stamp": stamp,
                "ids": [keep_id, *absorb_ids],
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        )
        connection.execute(
            """
            UPDATE memory_entries
            SET status = 'archived', updated_at = now()
            WHERE user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND id = ANY(%(memory_ids)s::uuid[])
            """,
            {
                "memory_ids": [
                    by_id[absorb_id].memory_id for absorb_id in absorb_ids
                ],
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        )
        touched_versions.add(keep_id)
        touched_versions.update(absorb_ids)
        return None

    def _apply_supersede(
        self,
        connection: Any,
        scope: TenantScope,
        operation: ConsolidationOperation,
        *,
        embeddings: dict[str, EmbeddingInput],
        revision: int,
        stamp: datetime,
        touched_versions: set[str],
    ) -> str | None:
        version_id = operation.version_id
        if not version_id or not operation.content.strip():
            return "supersede requires versionId and content"
        if version_id in touched_versions:
            return "version already modified in this pass"
        row = connection.execute(
            """
            SELECT v.id::text, v.memory_id::text, v.authority_rank,
                   v.confidence
            FROM memory_versions AS v
            JOIN memory_entries AS e
              ON e.id = v.memory_id
             AND e.user_id = v.user_id
             AND e.project_id = v.project_id
            WHERE v.id = %(version_id)s
              AND v.user_id = %(user_id)s
              AND v.project_id = %(project_id)s
              AND e.status IN ('active', 'disputed')
              AND v.valid_to IS NULL
            """,
            {
                "version_id": version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        ).fetchone()
        if row is None:
            return "version is not active"
        new_version_id = _version_uuid(operation, version_id)
        version_no = self._next_version_no(
            connection, scope, row.memory_id
        )
        self._insert_dream_version(
            connection,
            scope,
            memory_id=row.memory_id,
            version_id=new_version_id,
            version_no=version_no,
            content=operation.content,
            authority_rank=int(row.authority_rank),
            confidence=float(row.confidence),
            supersedes_version_id=UUID(version_id),
            revision=revision,
            stamp=stamp,
            embedding=embeddings.get(new_version_id),
        )
        self._copy_sources(
            connection,
            scope,
            version_id=new_version_id,
            source_version_ids=(version_id,),
        )
        connection.execute(
            """
            UPDATE memory_entries
            SET description = %(description)s,
                current_version_id = %(version_id)s,
                status = 'active',
                updated_at = now()
            WHERE user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND id = %(memory_id)s
            """,
            {
                "description": operation.description or row.description,
                "version_id": new_version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
                "memory_id": row.memory_id,
            },
        )
        connection.execute(
            """
            UPDATE memory_versions
            SET valid_to = %(stamp)s
            WHERE id = %(version_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND valid_to IS NULL
            """,
            {
                "stamp": stamp,
                "version_id": version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        )
        touched_versions.add(version_id)
        return None

    def _apply_archive(
        self,
        connection: Any,
        scope: TenantScope,
        operation: ConsolidationOperation,
        *,
        touched_versions: set[str],
    ) -> str | None:
        version_id = operation.version_id
        if not version_id:
            return "archive requires versionId"
        if version_id in touched_versions:
            return "version already modified in this pass"
        row = connection.execute(
            """
            SELECT v.memory_id::text
            FROM memory_versions AS v
            JOIN memory_entries AS e
              ON e.id = v.memory_id
             AND e.user_id = v.user_id
             AND e.project_id = v.project_id
            WHERE v.id = %(version_id)s
              AND v.user_id = %(user_id)s
              AND v.project_id = %(project_id)s
              AND e.status IN ('active', 'disputed')
              AND v.valid_to IS NULL
            """,
            {
                "version_id": version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        ).fetchone()
        if row is None:
            return "version is not active"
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
                "version_id": version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        )
        connection.execute(
            """
            UPDATE memory_entries
            SET status = 'archived', updated_at = now()
            WHERE user_id = %(user_id)s
              AND project_id = %(project_id)s
              AND current_version_id = %(version_id)s
            """,
            {
                "version_id": version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        )
        touched_versions.add(version_id)
        return None

    def _apply_update_description(
        self,
        connection: Any,
        scope: TenantScope,
        operation: ConsolidationOperation,
        *,
        touched_versions: set[str],
    ) -> str | None:
        version_id = operation.version_id
        if not version_id or not operation.description.strip():
            return "update_description requires versionId and description"
        if version_id in touched_versions:
            return "version already modified in this pass"
        row = connection.execute(
            """
            SELECT e.id::text
            FROM memory_versions AS v
            JOIN memory_entries AS e
              ON e.id = v.memory_id
             AND e.user_id = v.user_id
             AND e.project_id = v.project_id
            WHERE v.id = %(version_id)s
              AND v.user_id = %(user_id)s
              AND v.project_id = %(project_id)s
              AND e.status IN ('active', 'disputed')
              AND v.valid_to IS NULL
            """,
            {
                "version_id": version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        ).fetchone()
        if row is None:
            return "version is not active"
        connection.execute(
            """
            UPDATE memory_entries
            SET description = %(description)s, updated_at = now()
            WHERE id = %(memory_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
            """,
            {
                "description": operation.description,
                "memory_id": row.id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        )
        touched_versions.add(version_id)
        return None

    def _next_version_no(
        self,
        connection: Any,
        scope: TenantScope,
        memory_id: str,
    ) -> int:
        row = connection.execute(
            """
            SELECT coalesce(max(version_no), 0) + 1 AS next_no
            FROM memory_versions
            WHERE memory_id = %(memory_id)s
              AND user_id = %(user_id)s
              AND project_id = %(project_id)s
            """,
            {
                "memory_id": memory_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        ).fetchone()
        return int(row.next_no)

    def _insert_dream_version(
        self,
        connection: Any,
        scope: TenantScope,
        *,
        memory_id: str,
        version_id: str,
        version_no: int,
        content: str,
        authority_rank: int,
        confidence: float,
        supersedes_version_id: UUID,
        revision: int,
        stamp: datetime,
        embedding: EmbeddingInput | None,
    ) -> None:
        search_text = normalize_lexical_text(content)
        connection.execute(
            """
            INSERT INTO memory_versions (
              id, user_id, project_id, memory_id, version_no, content,
              structured_value, confidence, authority_rank, valid_from,
              supersedes_version_id, curator_version, search_text,
              lexical_document, execution_id
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, %(memory_id)s,
              %(version_no)s, %(content)s, '{}'::jsonb, %(confidence)s,
              %(authority_rank)s, %(stamp)s, %(supersedes)s,
              %(curator_version)s, %(search_text)s,
              to_tsvector('simple', %(search_text)s), NULL
            )
            """,
            {
                "id": version_id,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
                "memory_id": memory_id,
                "version_no": version_no,
                "content": content,
                "confidence": confidence,
                "authority_rank": authority_rank,
                "stamp": stamp,
                "supersedes": supersedes_version_id,
                "curator_version": DREAM_CURATOR_VERSION,
                "search_text": search_text,
            },
        )
        if embedding is not None:
            connection.execute(
                """
                INSERT INTO memory_embeddings (
                  id, user_id, project_id, version_id, generation, model,
                  dimension, embedding
                ) VALUES (
                  %(id)s, %(user_id)s, %(project_id)s, %(version_id)s,
                  %(generation)s, %(model)s, %(dimension)s,
                  %(embedding)s
                )
                """,
                {
                    "id": uuid4(),
                    "user_id": scope.user_id,
                    "project_id": scope.project_id,
                    "version_id": version_id,
                    "generation": embedding.generation,
                    "model": embedding.model,
                    "dimension": embedding.dimension,
                    "embedding": Vector(embedding.vector),
                },
            )

    @staticmethod
    def _copy_sources(
        connection: Any,
        scope: TenantScope,
        *,
        version_id: str,
        source_version_ids: tuple[str, ...],
    ) -> None:
        connection.execute(
            """
            INSERT INTO memory_version_sources (
              user_id, project_id, version_id, source_id
            )
            SELECT link.user_id, link.project_id, %(version_id)s,
                   link.source_id
            FROM memory_version_sources AS link
            WHERE link.version_id = ANY(%(source_ids)s::uuid[])
              AND link.user_id = %(user_id)s
              AND link.project_id = %(project_id)s
            ON CONFLICT (version_id, source_id) DO NOTHING
            """,
            {
                "version_id": version_id,
                "source_ids": list(source_version_ids),
                "user_id": scope.user_id,
                "project_id": scope.project_id,
            },
        )

    def _mark_consolidated(
        self,
        connection: Any,
        scope: TenantScope,
        *,
        revision: int,
        summary: dict[str, Any],
    ) -> None:
        connection.execute(
            """
            UPDATE project_memory_state
            SET last_consolidated_at = now(),
                consolidation_revision = %(revision)s,
                updated_at = now()
            WHERE user_id = %(user_id)s
              AND project_id = %(project_id)s
            """,
            {
                "revision": revision,
                "user_id": scope.user_id,
                "project_id": scope.project_id,
                "summary": Jsonb(summary),
            },
        )


def _version_uuid(
    operation: ConsolidationOperation,
    reference_version_id: str,
) -> str:
    if operation.new_version_id:
        return operation.new_version_id
    return str(uuid4())
