"""Resumable embedding-generation rebuild and atomic Project activation."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from hashlib import blake2b
import math
import os
from typing import Any
from uuid import UUID, uuid4

from pgvector import Vector
from psycopg import sql

from shrimpcrab.memory.curation.embedding import (
    EmbeddingProvider,
)
from shrimpcrab.memory.config import Settings
from shrimpcrab.memory.db import (
    Database,
    all_embedding_generations_lock_key,
    lock_project_write,
    mark_embedding_generation_active,
)
from shrimpcrab.memory.embedding_registry import EmbeddingGenerationUnavailable
from shrimpcrab.memory.embedding_indexes import (
    generation_index_matches,
    load_generation_index_metadata,
)
from shrimpcrab.memory.metrics import (
    METRICS,
    configure_json_logging,
    structured_log,
)


class IncompleteEmbeddingGeneration(RuntimeError):
    """A Project is missing at least one current-version embedding."""


class EmbeddingGenerationConflict(RuntimeError):
    """A generation checkpoint exists with different immutable metadata."""


@dataclass(frozen=True, slots=True)
class VersionToEmbed:
    id: UUID
    user_id: str
    project_id: str
    content: str


@dataclass(frozen=True, slots=True)
class ReindexResult:
    embedded_versions: int
    activated_projects: int


class EmbeddingGenerationRepository:
    """SQL checkpoint store for generation rebuilds.

    Each `(version_id, generation)` row is the durable checkpoint. Re-running
    selects only missing rows and conflict-safe inserts make batches idempotent.
    """

    def __init__(self, database: Database) -> None:
        self._database = database
        self._locked_generation: int | None = None

    @contextmanager
    def generation_lock(self, generation: int):
        _validate_generation_number(generation)
        if self._locked_generation is not None:
            if self._locked_generation != generation:
                raise ValueError("repository holds another generation lock")
            yield self
            return
        key = generation_advisory_lock_key(generation)
        global_key = all_embedding_generations_lock_key()
        with self._database.pool.connection() as connection:
            connection.execute(
                "SELECT pg_advisory_lock(%s)", (global_key,)
            )
            connection.execute("SELECT pg_advisory_lock(%s)", (key,))
            self._locked_generation = generation
            try:
                yield self
            finally:
                self._locked_generation = None
                connection.execute("SELECT pg_advisory_unlock(%s)", (key,))
                connection.execute(
                    "SELECT pg_advisory_unlock(%s)", (global_key,)
                )

    def select_missing(
        self,
        *,
        generation: int,
        model: str,
        dimension: int,
        limit: int,
    ) -> tuple[VersionToEmbed, ...]:
        _validate_generation_config(generation, model, dimension)
        if limit < 1:
            raise ValueError("batch size must be positive")
        with self._database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT version.id, version.user_id, version.project_id,
                       version.content
                FROM memory_entries AS entry
                JOIN memory_versions AS version
                  ON version.id = entry.current_version_id
                 AND version.user_id = entry.user_id
                 AND version.project_id = entry.project_id
                LEFT JOIN memory_embeddings AS embedding
                  ON embedding.version_id = version.id
                 AND embedding.user_id = version.user_id
                 AND embedding.project_id = version.project_id
                 AND embedding.generation = %(generation)s
                 AND embedding.model = %(model)s
                 AND embedding.dimension = %(dimension)s
                WHERE entry.status IN ('active', 'disputed')
                  AND version.valid_from <= now()
                  AND (version.valid_to IS NULL OR version.valid_to > now())
                  AND embedding.id IS NULL
                ORDER BY version.user_id, version.project_id, version.id
                LIMIT %(limit)s
                FOR UPDATE OF version SKIP LOCKED
                """,
                {
                    "generation": generation,
                    "model": model,
                    "dimension": dimension,
                    "limit": limit,
                },
            ).fetchall()
        return tuple(
            VersionToEmbed(
                id=row.id,
                user_id=row.user_id,
                project_id=row.project_id,
                content=row.content,
            )
            for row in rows
        )

    def prepare_rebuild(
        self, *, generation: int, rebuild_cleaned: bool
    ) -> bool:
        """Validate the cleanup fence before any generation rows are written.

        A cleaned generation remains unavailable throughout recovery. Only an
        explicit full rebuild may write new checkpoints behind that fence.
        """

        if self._locked_generation is None:
            with self.generation_lock(generation):
                return self.prepare_rebuild(
                    generation=generation,
                    rebuild_cleaned=rebuild_cleaned,
                )
        self._require_generation_lock(generation)
        _validate_generation_number(generation)
        with self._database.transaction() as connection:
            lifecycle = connection.execute(
                """
                SELECT cleaned_at
                FROM embedding_generation_lifecycle
                WHERE generation = %s
                FOR UPDATE
                """,
                (generation,),
            ).fetchone()
        cleaned = (
            lifecycle is not None and lifecycle.cleaned_at is not None
        )
        if cleaned and not rebuild_cleaned:
            raise EmbeddingGenerationUnavailable(generation)
        return cleaned

    def insert(
        self,
        *,
        version_id: UUID,
        generation: int,
        model: str,
        vector: Sequence[float],
    ) -> bool:
        dimension = len(vector)
        _validate_generation_config(generation, model, dimension)
        if any(
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            for value in vector
        ):
            raise ValueError("embedding vector must contain finite numbers")
        with self._database.transaction() as connection:
            version = connection.execute(
                """
                SELECT user_id, project_id
                FROM memory_versions
                WHERE id = %s
                """,
                (version_id,),
            ).fetchone()
            if version is None:
                raise ValueError("embedding version does not exist")
            row = connection.execute(
                """
                INSERT INTO memory_embeddings (
                  id, user_id, project_id, version_id, generation, model,
                  dimension, embedding
                ) VALUES (
                  %(id)s, %(user_id)s, %(project_id)s, %(version_id)s,
                  %(generation)s, %(model)s, %(dimension)s, %(embedding)s
                )
                ON CONFLICT (version_id, generation) DO NOTHING
                RETURNING id
                """,
                {
                    "id": uuid4(),
                    "user_id": version.user_id,
                    "project_id": version.project_id,
                    "version_id": version_id,
                    "generation": generation,
                    "model": model,
                    "dimension": dimension,
                    "embedding": Vector(vector),
                },
            ).fetchone()
            if row is None:
                existing = connection.execute(
                    """
                    SELECT model, dimension
                    FROM memory_embeddings
                    WHERE version_id = %(version_id)s
                      AND generation = %(generation)s
                    """,
                    {
                        "version_id": version_id,
                        "generation": generation,
                    },
                ).fetchone()
                if (
                    existing is None
                    or existing.model != model
                    or existing.dimension != dimension
                ):
                    raise EmbeddingGenerationConflict(
                        "generation checkpoint metadata conflicts"
                    )
        return row is not None

    def build_partial_index(
        self, *, generation: int, model: str, dimension: int
    ) -> None:
        if self._locked_generation is None:
            with self.generation_lock(generation):
                self.build_partial_index(
                    generation=generation,
                    model=model,
                    dimension=dimension,
                )
            return
        self._require_generation_lock(generation)
        _validate_generation_config(generation, model, dimension)
        index_name = _index_name(generation)
        ddl = _generation_index_ddl(
            index_name=index_name,
            generation=generation,
            model=model,
            dimension=dimension,
        )
        with self._database.pool.connection() as connection:
            existing = load_generation_index_metadata(
                connection, generation
            )
            if existing is not None:
                if not generation_index_matches(
                    existing,
                    generation=generation,
                    model=model,
                    dimension=dimension,
                ):
                    raise ValueError(
                        "generation index exists with different model or dimension"
                    )
                return
            connection.execute(ddl)

    def projects_for_generation(
        self, *, generation: int, model: str, dimension: int
    ) -> tuple[tuple[str, str], ...]:
        _validate_generation_config(generation, model, dimension)
        with self._database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT state.user_id, state.project_id
                FROM project_memory_state AS state
                ORDER BY state.user_id, state.project_id
                """
            ).fetchall()
        return tuple((row.user_id, row.project_id) for row in rows)

    def activate_generation(
        self,
        *,
        user_id: str,
        project_id: str,
        generation: int,
        model: str,
        dimension: int,
    ) -> bool:
        if self._locked_generation is None:
            with self.generation_lock(generation):
                return self.activate_generation(
                    user_id=user_id,
                    project_id=project_id,
                    generation=generation,
                    model=model,
                    dimension=dimension,
                )
        self._require_generation_lock(generation)
        _validate_generation_config(generation, model, dimension)
        with self._database.transaction() as connection:
            lock_project_write(connection, user_id, project_id)
            lifecycle = connection.execute(
                """
                SELECT cleaned_at
                FROM embedding_generation_lifecycle
                WHERE generation = %s
                FOR UPDATE
                """,
                (generation,),
            ).fetchone()
            if (
                lifecycle is not None
                and lifecycle.cleaned_at is not None
            ):
                raise EmbeddingGenerationUnavailable(generation)
            state = connection.execute(
                """
                SELECT embedding_generation
                FROM project_memory_state
                WHERE user_id = %s
                  AND project_id = %s
                FOR UPDATE
                """,
                (user_id, project_id),
            ).fetchone()
            counts = connection.execute(
                """
                SELECT
                  count(*) AS active_count,
                  count(embedding.id) FILTER (
                    WHERE embedding.generation = %(generation)s
                      AND embedding.model = %(model)s
                      AND embedding.dimension = %(dimension)s
                  ) AS embedded_count
                FROM memory_entries AS entry
                JOIN memory_versions AS version
                  ON version.id = entry.current_version_id
                 AND version.user_id = entry.user_id
                 AND version.project_id = entry.project_id
                LEFT JOIN memory_embeddings AS embedding
                  ON embedding.version_id = version.id
                 AND embedding.user_id = version.user_id
                 AND embedding.project_id = version.project_id
                 AND embedding.generation = %(generation)s
                WHERE entry.user_id = %(user_id)s
                  AND entry.project_id = %(project_id)s
                  AND entry.status IN ('active', 'disputed')
                  AND version.valid_from <= now()
                  AND (version.valid_to IS NULL OR version.valid_to > now())
                """,
                {
                    "user_id": user_id,
                    "project_id": project_id,
                    "generation": generation,
                    "model": model,
                    "dimension": dimension,
                },
            ).fetchone()
            if (
                state is None
                or counts.active_count != counts.embedded_count
            ):
                raise IncompleteEmbeddingGeneration(
                    "generation is incomplete for Project"
                )
            row = connection.execute(
                """
                UPDATE project_memory_state
                SET embedding_generation = %(generation)s, updated_at = now()
                WHERE user_id = %(user_id)s
                  AND project_id = %(project_id)s
                  AND embedding_generation IS DISTINCT FROM %(generation)s
                RETURNING project_id
                """,
                {
                    "user_id": user_id,
                    "project_id": project_id,
                    "generation": generation,
                },
            ).fetchone()
            mark_embedding_generation_active(connection, generation)
            previous_generation = state.embedding_generation
            if previous_generation != generation:
                previous_still_active = connection.execute(
                    """
                    SELECT 1
                    FROM project_memory_state
                    WHERE embedding_generation = %s
                    LIMIT 1
                    """,
                    (previous_generation,),
                ).fetchone()
                if previous_still_active is None:
                    connection.execute(
                        """
                        INSERT INTO embedding_generation_lifecycle (
                          generation, last_deactivated_at
                        ) VALUES (%s, now())
                        ON CONFLICT (generation) DO UPDATE
                        SET last_deactivated_at = now(),
                            updated_at = now()
                        """,
                        (previous_generation,),
                    )
        return row is not None

    def activate_rebuilt_generation(
        self, *, generation: int, model: str, dimension: int
    ) -> int:
        """Atomically clear a cleanup fence and switch all complete Projects."""

        if self._locked_generation is None:
            with self.generation_lock(generation):
                return self.activate_rebuilt_generation(
                    generation=generation,
                    model=model,
                    dimension=dimension,
                )
        self._require_generation_lock(generation)
        _validate_generation_config(generation, model, dimension)
        with self._database.transaction() as connection:
            lifecycle = connection.execute(
                """
                SELECT cleaned_at
                FROM embedding_generation_lifecycle
                WHERE generation = %s
                FOR UPDATE
                """,
                (generation,),
            ).fetchone()
            if (
                lifecycle is None
                or lifecycle.cleaned_at is None
            ):
                raise EmbeddingGenerationUnavailable(generation)

            project_scopes = connection.execute(
                """
                SELECT user_id, project_id
                FROM project_memory_state
                ORDER BY user_id, project_id
                """
            ).fetchall()
            for scope in project_scopes:
                lock_project_write(
                    connection, scope.user_id, scope.project_id
                )
            states = connection.execute(
                """
                SELECT user_id, project_id, embedding_generation
                FROM project_memory_state
                ORDER BY user_id, project_id
                FOR UPDATE
                """
            ).fetchall()

            for state in states:
                counts = connection.execute(
                    """
                    SELECT
                      count(*) AS active_count,
                      count(embedding.id) FILTER (
                        WHERE embedding.generation = %(generation)s
                          AND embedding.model = %(model)s
                          AND embedding.dimension = %(dimension)s
                      ) AS embedded_count
                    FROM memory_entries AS entry
                    JOIN memory_versions AS version
                      ON version.id = entry.current_version_id
                     AND version.user_id = entry.user_id
                     AND version.project_id = entry.project_id
                    LEFT JOIN memory_embeddings AS embedding
                      ON embedding.version_id = version.id
                     AND embedding.user_id = version.user_id
                     AND embedding.project_id = version.project_id
                     AND embedding.generation = %(generation)s
                    WHERE entry.user_id = %(user_id)s
                      AND entry.project_id = %(project_id)s
                      AND entry.status IN ('active', 'disputed')
                      AND version.valid_from <= now()
                      AND (
                        version.valid_to IS NULL OR version.valid_to > now()
                      )
                    """,
                    {
                        "user_id": state.user_id,
                        "project_id": state.project_id,
                        "generation": generation,
                        "model": model,
                        "dimension": dimension,
                    },
                ).fetchone()
                if counts.active_count != counts.embedded_count:
                    raise IncompleteEmbeddingGeneration(
                        "cleaned generation rebuild is incomplete"
                    )

            previous_generations = {
                state.embedding_generation
                for state in states
                if state.embedding_generation != generation
            }
            activated = connection.execute(
                """
                UPDATE project_memory_state
                SET embedding_generation = %s, updated_at = now()
                WHERE embedding_generation IS DISTINCT FROM %s
                """,
                (generation, generation),
            ).rowcount
            restored = connection.execute(
                """
                UPDATE embedding_generation_lifecycle
                SET cleaned_at = NULL,
                    last_activated_at = now(),
                    last_deactivated_at = NULL,
                    updated_at = now()
                WHERE generation = %s
                  AND cleaned_at IS NOT NULL
                """,
                (generation,),
            )
            if restored.rowcount != 1:
                raise EmbeddingGenerationUnavailable(generation)
            for previous_generation in previous_generations:
                previous_still_active = connection.execute(
                    """
                    SELECT 1
                    FROM project_memory_state
                    WHERE embedding_generation = %s
                    LIMIT 1
                    """,
                    (previous_generation,),
                ).fetchone()
                if previous_still_active is None:
                    connection.execute(
                        """
                        INSERT INTO embedding_generation_lifecycle (
                          generation, last_deactivated_at
                        ) VALUES (%s, now())
                        ON CONFLICT (generation) DO UPDATE
                        SET last_deactivated_at = now(),
                            updated_at = now()
                        """,
                        (previous_generation,),
                    )
        return activated

    def cleanup_generation(
        self, *, generation: int, grace_period: timedelta
    ) -> int:
        if self._locked_generation is None:
            with self.generation_lock(generation):
                return self.cleanup_generation(
                    generation=generation,
                    grace_period=grace_period,
                )
        self._require_generation_lock(generation)
        if generation < 1 or grace_period < timedelta():
            raise ValueError("cleanup generation and grace period are invalid")
        with self._database.transaction() as connection:
            active = connection.execute(
                """
                SELECT 1
                FROM project_memory_state
                WHERE embedding_generation = %s
                LIMIT 1
                """,
                (generation,),
            ).fetchone()
            if active is not None:
                raise ValueError("cannot clean an active embedding generation")
            lifecycle = connection.execute(
                """
                SELECT last_deactivated_at
                FROM embedding_generation_lifecycle
                WHERE generation = %s
                FOR UPDATE
                """,
                (generation,),
            ).fetchone()
            if (
                lifecycle is None
                or lifecycle.last_deactivated_at is None
                or lifecycle.last_deactivated_at
                > connection.execute(
                    "SELECT now() - %s::interval",
                    (grace_period,),
                ).fetchone()[0]
            ):
                raise ValueError(
                    "embedding generation cleanup grace period has not elapsed"
                )
            result = connection.execute(
                """
                DELETE FROM memory_embeddings
                WHERE generation = %(generation)s
                """,
                {
                    "generation": generation,
                },
            )
            connection.execute(
                """
                UPDATE embedding_generation_lifecycle
                SET cleaned_at = now(), updated_at = now()
                WHERE generation = %s
                """,
                (generation,),
            )
        return result.rowcount

    def _require_generation_lock(self, generation: int) -> None:
        if self._locked_generation != generation:
            raise RuntimeError("generation advisory lock is required")


class EmbeddingReindexer:
    def __init__(
        self,
        repository: EmbeddingGenerationRepository,
        provider: EmbeddingProvider,
        *,
        batch_size: int = 100,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch size must be positive")
        _validate_generation_config(
            provider.generation, provider.model, provider.dimension
        )
        self._repository = repository
        self._provider = provider
        self._batch_size = batch_size

    async def run(
        self,
        *,
        switch_only: bool = False,
        rebuild_cleaned: bool = False,
    ) -> ReindexResult:
        if switch_only and rebuild_cleaned:
            raise ValueError(
                "switch-only cannot be combined with rebuild-cleaned"
            )
        with self._repository.generation_lock(
            self._provider.generation
        ) as repository:
            cleaned = repository.prepare_rebuild(
                generation=self._provider.generation,
                rebuild_cleaned=rebuild_cleaned,
            )
            if cleaned and not rebuild_cleaned:
                raise RuntimeError(
                    "cleaned generation requires explicit full rebuild"
                )
            return await self._run_locked(
                repository,
                switch_only=switch_only,
                rebuilding_cleaned=cleaned,
            )

    async def _run_locked(
        self,
        repository: EmbeddingGenerationRepository,
        *,
        switch_only: bool,
        rebuilding_cleaned: bool,
    ) -> ReindexResult:
        embedded = 0
        while True:
            batch = repository.select_missing(
                generation=self._provider.generation,
                model=self._provider.model,
                dimension=self._provider.dimension,
                limit=self._batch_size,
            )
            if not batch:
                break
            if switch_only:
                raise IncompleteEmbeddingGeneration(
                    "switch-only generation has missing embeddings"
                )
            vectors = await self._provider.embed_texts(
                [version.content for version in batch]
            )
            if len(vectors) != len(batch):
                raise ValueError("embedding provider returned wrong batch size")
            for version, vector in zip(batch, vectors, strict=True):
                inserted = repository.insert(
                    version_id=version.id,
                    generation=self._provider.generation,
                    model=self._provider.model,
                    vector=vector,
                )
                if inserted:
                    embedded += 1
                    METRICS.reindex_versions.labels(
                        status="embedded", error_class="none"
                    ).inc()
                else:
                    METRICS.reindex_versions.labels(
                        status="checkpoint", error_class="none"
                    ).inc()

        repository.build_partial_index(
            generation=self._provider.generation,
            model=self._provider.model,
            dimension=self._provider.dimension,
        )
        if rebuilding_cleaned:
            activated = repository.activate_rebuilt_generation(
                generation=self._provider.generation,
                model=self._provider.model,
                dimension=self._provider.dimension,
            )
            if activated:
                METRICS.reindex_projects.labels(
                    status="activated"
                ).inc(activated)
            return ReindexResult(embedded, activated)

        activated = 0
        for user_id, project_id in repository.projects_for_generation(
            generation=self._provider.generation,
            model=self._provider.model,
            dimension=self._provider.dimension,
        ):
            try:
                switched = repository.activate_generation(
                    user_id=user_id,
                    project_id=project_id,
                    generation=self._provider.generation,
                    model=self._provider.model,
                    dimension=self._provider.dimension,
                )
            except IncompleteEmbeddingGeneration:
                METRICS.reindex_projects.labels(status="incomplete").inc()
                continue
            if switched:
                activated += 1
                METRICS.reindex_projects.labels(status="activated").inc()
        return ReindexResult(embedded, activated)


def _validate_generation_config(
    generation: int, model: str, dimension: int
) -> None:
    if generation < 1:
        raise ValueError("embedding generation must be positive")
    if not model or len(model) > 256:
        raise ValueError("embedding model must be nonempty and bounded")
    if not 1 <= dimension <= 4_000:
        raise ValueError("embedding dimension must be between 1 and 4000")


def _validate_generation_number(generation: int) -> None:
    if (
        not isinstance(generation, int)
        or isinstance(generation, bool)
        or not 1 <= generation <= 999_999_999
    ):
        raise ValueError("embedding generation is invalid")


def generation_advisory_lock_key(generation: int) -> int:
    _validate_generation_number(generation)
    digest = blake2b(
        f"embedding-generation:{generation}".encode(),
        digest_size=8,
        person=b"pmemgen",
    ).digest()
    return int.from_bytes(digest, "big", signed=True)


def _index_name(generation: int) -> str:
    if generation > 999_999_999:
        raise ValueError("embedding generation is too large")
    return f"idx_memory_embeddings_g{generation}_hnsw"


def _generation_index_ddl(
    *,
    index_name: str,
    generation: int,
    model: str,
    dimension: int,
) -> sql.Composed:
    vector_type = sql.SQL("vector" if dimension <= 2_000 else "halfvec")
    operator_class = sql.SQL(
        "vector_cosine_ops" if dimension <= 2_000 else "halfvec_cosine_ops"
    )
    return sql.SQL(
        """
        CREATE INDEX {index_name}
        ON memory_embeddings
        USING hnsw (
          (embedding::{vector_type}({dimension})) {operator_class}
        )
        WHERE generation = {generation}
          AND model = {model}
          AND dimension = {dimension}
        """
    ).format(
        index_name=sql.Identifier(index_name),
        vector_type=vector_type,
        dimension=sql.Literal(dimension),
        operator_class=operator_class,
        generation=sql.Literal(generation),
        model=sql.Literal(model),
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generation", type=int, required=True)
    parser.add_argument("--model")
    parser.add_argument("--dimension", type=int)
    parser.add_argument("--batch-size", type=int, default=100)
    activation_mode = parser.add_mutually_exclusive_group()
    activation_mode.add_argument(
        "--switch-only",
        action="store_true",
        help="Rollback/switch only if the generation is already complete.",
    )
    activation_mode.add_argument(
        "--rebuild-cleaned",
        action="store_true",
        help=(
            "Explicitly rebuild a cleaned generation while its fence remains "
            "active, then atomically restore it only when complete."
        ),
    )
    parser.add_argument(
        "--database-url",
        default=os.getenv("PROJECT_MEMORY_DATABASE_URL"),
    )
    parser.add_argument("--cleanup-generation", type=int)
    parser.add_argument("--cleanup-grace-hours", type=int, default=168)
    return parser


def provider_for_reindex(
    settings: Settings,
    *,
    generation: int,
    model: str | None = None,
    dimension: int | None = None,
) -> EmbeddingProvider:
    provider = settings.embedding_registry().require(generation)
    if model is not None and model != provider.model:
        raise ValueError("CLI model does not match generation registry")
    if dimension is not None and dimension != provider.dimension:
        raise ValueError("CLI dimension does not match generation registry")
    return provider


async def _run_cli(args: argparse.Namespace) -> ReindexResult:
    if args.cleanup_generation is not None:
        if args.cleanup_generation == args.generation:
            raise ValueError(
                "target generation cannot be cleaned in the same command"
            )
        if args.rebuild_cleaned or args.switch_only:
            raise ValueError(
                "cleanup must be a separate command from explicit activation"
            )
    if not args.database_url:
        raise ValueError("PROJECT_MEMORY_DATABASE_URL is required")
    settings = Settings(database_url=args.database_url)
    provider = provider_for_reindex(
        settings,
        generation=args.generation,
        model=args.model,
        dimension=args.dimension,
    )
    database = Database(args.database_url)
    try:
        repository = EmbeddingGenerationRepository(database)
        result = await EmbeddingReindexer(
            repository, provider, batch_size=args.batch_size
        ).run(
            switch_only=args.switch_only,
            rebuild_cleaned=args.rebuild_cleaned,
        )
        if args.cleanup_generation is not None:
            repository.cleanup_generation(
                generation=args.cleanup_generation,
                grace_period=timedelta(hours=args.cleanup_grace_hours),
            )
        print(
            structured_log(
                "embedding_reindex_complete",
                status="completed",
                count=result.embedded_versions,
            )
        )
        return result
    finally:
        database.close()


def main() -> None:
    configure_json_logging()
    args = _parser().parse_args()
    asyncio.run(_run_cli(args))


if __name__ == "__main__":
    main()
