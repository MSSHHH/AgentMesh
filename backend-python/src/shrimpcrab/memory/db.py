"""PostgreSQL connection-pool helpers."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from hashlib import blake2b
from typing import Any

from pgvector.psycopg import register_vector
from psycopg import Connection
from psycopg.rows import namedtuple_row
from psycopg_pool import ConnectionPool


class ProjectDeletedError(RuntimeError):
    """The Project has been fenced against new memory work."""


def _configure_connection(connection: Connection) -> None:
    register_vector(connection)


def project_write_lock_key(user_id: str, project_id: str) -> int:
    """Stable signed 64-bit tenant/Project advisory-lock key.

    BLAKE2b's 64-bit collision probability is acceptable for a coordination
    lock: a collision only serializes unrelated Projects; it cannot weaken
    isolation or merge their data.
    """

    if not user_id or not project_id:
        raise ValueError("Project write lock requires tenant scope")
    digest = blake2b(
        f"{user_id}\0{project_id}".encode("utf-8"),
        digest_size=8,
        person=b"pmemlock",
    ).digest()
    return int.from_bytes(digest, byteorder="big", signed=True)


def lock_project_write(
    connection: Any, user_id: str, project_id: str
) -> None:
    connection.execute(
        "SELECT pg_advisory_xact_lock(%s)",
        (project_write_lock_key(user_id, project_id),),
    )


def all_embedding_generations_lock_key() -> int:
    digest = blake2b(
        b"all-embedding-generations",
        digest_size=8,
        person=b"pmemgen",
    ).digest()
    return int.from_bytes(digest, "big", signed=True)


def lock_embedding_generation_mutation(connection: Any) -> None:
    connection.execute(
        "SELECT pg_advisory_xact_lock(%s)",
        (all_embedding_generations_lock_key(),),
    )


def mark_embedding_generation_active(
    connection: Any, generation: int
) -> None:
    result = connection.execute(
        """
        INSERT INTO embedding_generation_lifecycle (
          generation, last_activated_at, last_deactivated_at
        ) VALUES (%s, now(), NULL)
        ON CONFLICT (generation) DO UPDATE
        SET last_activated_at = now(),
            last_deactivated_at = NULL,
            updated_at = now()
        WHERE embedding_generation_lifecycle.cleaned_at IS NULL
        """,
        (generation,),
    )
    if result.rowcount == 0:
        from shrimpcrab.memory.embedding_registry import (
            EmbeddingGenerationUnavailable,
        )

        raise EmbeddingGenerationUnavailable(generation)


def ensure_project_state(
    connection: Any,
    user_id: str,
    project_id: str,
    default_generation: int,
) -> Any:
    if default_generation < 1:
        raise ValueError("default embedding generation must be positive")
    existing = connection.execute(
        """
        SELECT current_revision, embedding_generation,
               last_consolidated_at, consolidation_revision
        FROM project_memory_state
        WHERE user_id = %s AND project_id = %s
        """,
        (user_id, project_id),
    ).fetchone()
    if existing is not None:
        return existing
    lock_embedding_generation_mutation(connection)
    lock_project_write(connection, user_id, project_id)
    deleted = connection.execute(
        """
        SELECT 1
        FROM project_memory_deletions
        WHERE user_id = %s AND project_id = %s
        """,
        (user_id, project_id),
    ).fetchone()
    if deleted is not None:
        raise ProjectDeletedError(
            "Project memory has been deleted"
        )
    inserted = connection.execute(
        """
        INSERT INTO project_memory_state (
          user_id, project_id, embedding_generation
        ) VALUES (%s, %s, %s)
        ON CONFLICT (user_id, project_id) DO NOTHING
        RETURNING embedding_generation
        """,
        (user_id, project_id, default_generation),
    ).fetchone()
    if inserted is not None:
        mark_embedding_generation_active(
            connection, inserted.embedding_generation
        )
    return connection.execute(
        """
        SELECT current_revision, embedding_generation,
               last_consolidated_at, consolidation_revision
        FROM project_memory_state
        WHERE user_id = %s AND project_id = %s
        """,
        (user_id, project_id),
    ).fetchone()


class Database:
    """Owns the service's PostgreSQL connection pool."""

    def __init__(
        self, dsn: str, *, min_size: int = 1, max_size: int = 10
    ) -> None:
        self.pool = ConnectionPool(
            conninfo=dsn,
            min_size=min_size,
            max_size=max_size,
            kwargs={"autocommit": True, "row_factory": namedtuple_row},
            configure=_configure_connection,
            open=True,
        )

    @contextmanager
    def transaction(
        self, *, timeout: float | None = None
    ) -> Iterator[Connection]:
        with self.pool.connection(timeout=timeout) as connection:
            with connection.transaction():
                yield connection

    def close(self) -> None:
        self.pool.close()
