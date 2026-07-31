"""Tenant-scoped PostgreSQL recall for current Project Memory versions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from time import monotonic
from typing import Any, Literal, Sequence

from pgvector import Vector
from psycopg import errors, sql

from shrimpcrab.memory.contracts import MemoryType, SourceType
from shrimpcrab.memory.db import (
    Database,
    ensure_project_state,
)
from shrimpcrab.memory.repositories.reviews import (
    ProjectDeletedError,
    _assert_project_not_deleted,
)


class EmbeddingGenerationMismatch(RuntimeError):
    """The query provider is not the Project's active generation."""


class RetrievalTimeout(TimeoutError):
    """PostgreSQL terminated recall at the request-scoped deadline."""


@dataclass(frozen=True, slots=True)
class TenantScope:
    user_id: str
    project_id: str

    def __post_init__(self) -> None:
        if not self.user_id or not self.project_id:
            raise ValueError("tenant scope values must be nonempty")


@dataclass(frozen=True, slots=True)
class SearchSource:
    source_id: str
    source_type: SourceType
    logical_path: str | None
    content_hash: str
    evidence_excerpt: str | None


@dataclass(frozen=True, slots=True)
class SearchCandidate:
    memory_id: str
    version_id: str
    type: MemoryType
    topic_key: str
    content: str
    importance: float
    confidence: float
    authority_rank: int
    valid_from: datetime
    sources: tuple[SearchSource, ...]


@dataclass(frozen=True, slots=True)
class RepositoryHit:
    candidate: SearchCandidate
    retrieval_score: float

    @property
    def version_id(self) -> str:
        return self.candidate.version_id


@dataclass(frozen=True, slots=True)
class RecallSnapshot:
    project_revision: int
    procedural: tuple[SearchCandidate, ...]
    lexical: tuple[RepositoryHit, ...]
    vector: tuple[RepositoryHit, ...]


_CANDIDATE_COLUMNS = """
  e.id::text AS memory_id,
  v.id::text AS version_id,
  e.type,
  e.topic_key,
  v.content,
  e.importance,
  v.confidence,
  v.authority_rank,
  v.valid_from,
  (
    SELECT jsonb_agg(
      jsonb_build_object(
        'sourceId', source.id::text,
        'sourceType', source.source_type,
        'logicalPath', source.logical_path,
        'contentHash', source.content_hash,
        'evidenceExcerpt', source.evidence_excerpt
      )
      ORDER BY source.observed_at DESC, source.id
    )
    FROM memory_version_sources AS link
    JOIN memory_sources AS source
      ON source.id = link.source_id
     AND source.user_id = link.user_id
     AND source.project_id = link.project_id
    WHERE link.version_id = v.id
      AND link.user_id = e.user_id
      AND link.project_id = e.project_id
  ) AS sources
"""

_MANDATORY_FILTERS = """
WHERE e.user_id = %(user_id)s
  AND e.project_id = %(project_id)s
  AND e.status = ANY(%(statuses)s)
  AND v.valid_from <= now()
  AND (v.valid_to IS NULL OR v.valid_to > now())
  AND e.current_version_id = v.id
  AND e.type = ANY(%(types)s)
  AND EXISTS (
    SELECT 1
    FROM memory_version_sources AS evidence
    WHERE evidence.version_id = v.id
      AND evidence.user_id = e.user_id
      AND evidence.project_id = e.project_id
  )
"""


class SearchRepository:
    """Execute all recall channels in one repeatable-read snapshot."""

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

    def active_embedding_generation(
        self,
        scope: TenantScope,
        *,
        connection_timeout_seconds: float | None = None,
    ) -> int:
        with self._database.transaction(
            timeout=connection_timeout_seconds
        ) as connection:
            _assert_project_not_deleted(
                connection, scope.user_id, scope.project_id
            )
            row = ensure_project_state(
                connection,
                scope.user_id,
                scope.project_id,
                self._default_embedding_generation,
            )
        return row.embedding_generation

    def recall(
        self,
        scope: TenantScope,
        *,
        query_tokens: str,
        query_embedding: Sequence[float],
        embedding_generation: int,
        embedding_model: str,
        embedding_dimension: int,
        types: Sequence[MemoryType],
        include_disputed: bool = False,
        limit: int = 20,
        statement_timeout_ms: int = 750,
        connection_timeout_seconds: float | None = None,
    ) -> RecallSnapshot:
        try:
            return self._recall(
                scope,
                query_tokens=query_tokens,
                query_embedding=query_embedding,
                embedding_generation=embedding_generation,
                embedding_model=embedding_model,
                embedding_dimension=embedding_dimension,
                types=types,
                include_disputed=include_disputed,
            limit=limit,
            statement_timeout_ms=statement_timeout_ms,
            connection_timeout_seconds=connection_timeout_seconds,
            )
        except errors.QueryCanceled:
            raise RetrievalTimeout from None

    def _recall(
        self,
        scope: TenantScope,
        *,
        query_tokens: str,
        query_embedding: Sequence[float],
        embedding_generation: int,
        embedding_model: str,
        embedding_dimension: int,
        types: Sequence[MemoryType],
        include_disputed: bool,
        limit: int,
        statement_timeout_ms: int,
        connection_timeout_seconds: float | None,
    ) -> RecallSnapshot:
        if not query_embedding or len(query_embedding) != embedding_dimension:
            raise ValueError("query embedding dimension does not match")
        if embedding_generation < 1 or embedding_dimension < 1:
            raise ValueError("embedding metadata is invalid")
        if not embedding_model:
            raise ValueError("embedding model must be nonempty")
        if not types or limit < 1 or statement_timeout_ms < 1:
            raise ValueError("types and positive limit are required")

        with self._database.transaction(
            timeout=connection_timeout_seconds
        ) as connection:
            deadline = monotonic() + statement_timeout_ms / 1_000
            connection.execute(
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
            )
            _assert_project_not_deleted(
                connection, scope.user_id, scope.project_id
            )
            _set_statement_timeout(
                connection,
                statement_timeout_ms,
            )
            _set_remaining_statement_timeout(connection, deadline)
            state = connection.execute(
                """
                SELECT current_revision, embedding_generation
                FROM project_memory_state
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                """,
                {
                    "user_id": scope.user_id,
                    "project_id": scope.project_id,
                },
            ).fetchone()
            if state is None:
                return RecallSnapshot(0, (), (), ())
            if state.embedding_generation != embedding_generation:
                raise EmbeddingGenerationMismatch(
                    "query provider is not the active embedding generation"
                )

            statuses = (
                ["active", "disputed"]
                if include_disputed
                else ["active"]
            )
            common = {
                "user_id": scope.user_id,
                "project_id": scope.project_id,
                "statuses": statuses,
            }
            if "procedural" in types:
                _set_remaining_statement_timeout(connection, deadline)
                procedural = self._procedural(
                    connection,
                    common,
                    types=types,
                    limit=limit,
                )
            else:
                procedural = ()
            ranked_types = tuple(
                type_ for type_ in types if type_ != "procedural"
            )
            if not ranked_types:
                return RecallSnapshot(
                    state.current_revision,
                    procedural,
                    (),
                    (),
                )
            _set_remaining_statement_timeout(connection, deadline)
            lexical = self._lexical(
                connection,
                common,
                query_tokens=query_tokens,
                types=ranked_types,
                limit=limit,
            )
            _set_remaining_statement_timeout(connection, deadline)
            vector = self._vector(
                connection,
                common,
                query_embedding=query_embedding,
                embedding_generation=embedding_generation,
                embedding_model=embedding_model,
                embedding_dimension=embedding_dimension,
                types=ranked_types,
                limit=limit,
            )
            return RecallSnapshot(
                state.current_revision,
                procedural,
                lexical,
                vector,
            )

    @staticmethod
    def _procedural(
        connection: Any,
        common: dict[str, object],
        *,
        types: Sequence[MemoryType],
        limit: int,
    ) -> tuple[SearchCandidate, ...]:
        rows = connection.execute(
            f"""
            SELECT {_CANDIDATE_COLUMNS}
            FROM memory_entries AS e
            JOIN memory_versions AS v
              ON v.id = e.current_version_id
             AND v.user_id = e.user_id
             AND v.project_id = e.project_id
            {_MANDATORY_FILTERS}
              AND e.type = 'procedural'
            ORDER BY
              e.importance DESC,
              v.authority_rank DESC,
              v.confidence DESC,
              e.topic_key,
              v.id
            LIMIT %(limit)s
            """,
            {
                **common,
                "types": list(types),
                "limit": limit,
            },
        ).fetchall()
        return tuple(_candidate_from_row(row) for row in rows)

    @staticmethod
    def _lexical(
        connection: Any,
        common: dict[str, object],
        *,
        query_tokens: str,
        types: Sequence[MemoryType],
        limit: int,
    ) -> tuple[RepositoryHit, ...]:
        tokens = tuple(query_tokens.split())
        if not tokens:
            return ()
        tsquery = " | ".join(tokens)
        rows = connection.execute(
            f"""
            WITH lexical_query AS (
              SELECT to_tsquery('simple', %(tsquery)s) AS document
            )
            SELECT {_CANDIDATE_COLUMNS},
              GREATEST(
                ts_rank_cd(v.lexical_document, lexical_query.document),
                similarity(v.search_text, %(query_tokens)s)
              ) AS retrieval_score
            FROM memory_entries AS e
            JOIN memory_versions AS v
              ON v.id = e.current_version_id
             AND v.user_id = e.user_id
             AND v.project_id = e.project_id
            CROSS JOIN lexical_query
            {_MANDATORY_FILTERS}
              AND (
                v.lexical_document @@ lexical_query.document
                OR similarity(v.search_text, %(query_tokens)s) >= 0.2
              )
            ORDER BY retrieval_score DESC, v.id
            LIMIT %(limit)s
            """,
            {
                **common,
                "query_tokens": query_tokens,
                "tsquery": tsquery,
                "types": list(types),
                "limit": limit,
            },
        ).fetchall()
        return tuple(
            RepositoryHit(
                candidate=_candidate_from_row(row),
                retrieval_score=float(row.retrieval_score),
            )
            for row in rows
        )

    @staticmethod
    def _vector(
        connection: Any,
        common: dict[str, object],
        *,
        query_embedding: Sequence[float],
        embedding_generation: int,
        embedding_model: str,
        embedding_dimension: int,
        types: Sequence[MemoryType],
        limit: int,
    ) -> tuple[RepositoryHit, ...]:
        if embedding_dimension <= 2_000:
            vector_type = sql.SQL("vector")
        elif embedding_dimension <= 4_000:
            vector_type = sql.SQL("halfvec")
        else:
            raise ValueError("embedding dimension exceeds indexed maximum")
        distance = sql.SQL(
            "(embedding.embedding::{vector_type}({dimension})) "
            "<=> (%(query_embedding)s::{vector_type}({dimension}))"
        ).format(
            vector_type=vector_type,
            dimension=sql.Literal(embedding_dimension),
        )
        query = sql.SQL(
            f"""
            SELECT {_CANDIDATE_COLUMNS},
              GREATEST(0.0, 1.0 - ({{distance}})) AS retrieval_score,
              ({{distance}}) AS distance
            FROM memory_entries AS e
            JOIN memory_versions AS v
              ON v.id = e.current_version_id
             AND v.user_id = e.user_id
             AND v.project_id = e.project_id
            JOIN memory_embeddings AS embedding
              ON embedding.version_id = v.id
             AND embedding.user_id = e.user_id
             AND embedding.project_id = e.project_id
            {_MANDATORY_FILTERS}
              AND embedding.generation = %(embedding_generation)s
              AND embedding.model = %(embedding_model)s
              AND embedding.dimension = %(embedding_dimension)s
            ORDER BY distance, v.id
            LIMIT %(limit)s
            """
        ).format(distance=distance)
        rows = connection.execute(
            query,
            {
                **common,
                "query_embedding": Vector(query_embedding),
                "embedding_generation": embedding_generation,
                "embedding_model": embedding_model,
                "embedding_dimension": embedding_dimension,
                "types": list(types),
                "limit": limit,
            },
        ).fetchall()
        return tuple(
            RepositoryHit(
                candidate=_candidate_from_row(row),
                retrieval_score=float(row.retrieval_score),
            )
            for row in rows
        )


def _candidate_from_row(row: Any) -> SearchCandidate:
    raw_sources = row.sources or []
    sources = tuple(
        SearchSource(
            source_id=source["sourceId"],
            source_type=source["sourceType"],
            logical_path=source.get("logicalPath"),
            content_hash=source["contentHash"],
            evidence_excerpt=source.get("evidenceExcerpt"),
        )
        for source in raw_sources
    )
    return SearchCandidate(
        memory_id=row.memory_id,
        version_id=row.version_id,
        type=row.type,
        topic_key=row.topic_key,
        content=row.content,
        importance=float(row.importance),
        confidence=float(row.confidence),
        authority_rank=int(row.authority_rank),
        valid_from=row.valid_from,
        sources=sources,
    )


def _set_statement_timeout(connection: Any, timeout_ms: int) -> None:
    connection.execute(
        sql.SQL("SET LOCAL statement_timeout = {}").format(
            sql.Literal(f"{timeout_ms}ms")
        )
    )


def _set_remaining_statement_timeout(
    connection: Any,
    deadline: float,
) -> None:
    remaining_ms = int((deadline - monotonic()) * 1_000)
    if remaining_ms < 1:
        raise RetrievalTimeout
    _set_statement_timeout(connection, remaining_ms)
