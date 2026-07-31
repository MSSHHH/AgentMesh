"""Apply Project Memory PostgreSQL migrations."""

from __future__ import annotations

import argparse
import os
from pathlib import Path

import psycopg
from psycopg import sql

from shrimpcrab.memory.config import Settings
from shrimpcrab.memory.embedding_indexes import (
    generation_index_matches,
    load_generation_index_metadata,
)


MIGRATIONS_DIRECTORY = Path(__file__).with_name("migrations")
INITIAL_MIGRATION = "0001_initial"
MIGRATION_ADVISORY_LOCK_KEY = -7046029254386353131


def acquire_migration_lock(connection) -> None:
    connection.execute(
        "SELECT pg_advisory_xact_lock(%s)",
        (MIGRATION_ADVISORY_LOCK_KEY,),
    )


def _validate_embedding_dimension(embedding_dimension: int) -> int:
    if not 1 <= embedding_dimension <= 4_000:
        raise ValueError("embedding_dimension must be between 1 and 4000")
    return embedding_dimension


def _generation_index_ddl(
    embedding_generation: int,
    embedding_model: str,
    embedding_dimension: int,
) -> sql.Composed:
    dimension = _validate_embedding_dimension(embedding_dimension)
    if embedding_generation < 1 or not embedding_model:
        raise ValueError("embedding generation metadata is invalid")
    if dimension <= 2_000:
        index_type = sql.SQL("vector")
        operator_class = sql.SQL("vector_cosine_ops")
    else:
        index_type = sql.SQL("halfvec")
        operator_class = sql.SQL("halfvec_cosine_ops")
    return sql.SQL(
        """
        CREATE INDEX {index_name}
        ON memory_embeddings
        USING hnsw (
          (embedding::{index_type}({dimension})) {operator_class}
        )
        WHERE generation = {generation}
          AND model = {model}
          AND dimension = {dimension}
        """
    ).format(
        index_name=sql.Identifier(
            f"idx_memory_embeddings_g{embedding_generation}_hnsw"
        ),
        index_type=index_type,
        dimension=sql.Literal(dimension),
        operator_class=operator_class,
        generation=sql.Literal(embedding_generation),
        model=sql.Literal(embedding_model),
    )


def migrate_database(
    dsn: str,
    *,
    embedding_dimension: int,
    embedding_generation: int = 1,
    embedding_model: str = "text-embedding-3-small",
) -> None:
    """Apply pending migrations and reconcile the configured default index."""

    dimension = _validate_embedding_dimension(embedding_dimension)

    with psycopg.connect(dsn) as connection:
        acquire_migration_lock(connection)
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
              version text PRIMARY KEY,
              applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        for migration_path in sorted(MIGRATIONS_DIRECTORY.glob("*.sql")):
            version = migration_path.stem
            applied = connection.execute(
                "SELECT 1 FROM schema_migrations WHERE version = %s",
                (version,),
            ).fetchone()
            if applied is not None:
                continue
            connection.execute(migration_path.read_text())
            if version == INITIAL_MIGRATION:
                connection.execute(
                    _generation_index_ddl(
                        embedding_generation,
                        embedding_model,
                        dimension,
                    )
                )
            connection.execute(
                "INSERT INTO schema_migrations (version) VALUES (%s)",
                (version,),
            )
        connection.execute(
            sql.SQL(
                """
                ALTER TABLE project_memory_state
                ALTER COLUMN embedding_generation SET DEFAULT {}
                """
            ).format(sql.Literal(embedding_generation))
        )
        metadata = load_generation_index_metadata(
            connection, embedding_generation
        )
        if metadata is not None and not generation_index_matches(
            metadata,
            generation=embedding_generation,
            model=embedding_model,
            dimension=dimension,
        ):
            connection.execute(
                sql.SQL("DROP INDEX {}").format(
                    sql.Identifier(
                        "idx_memory_embeddings_"
                        f"g{embedding_generation}_hnsw"
                    )
                )
            )
            metadata = None
        if metadata is None:
            connection.execute(
                _generation_index_ddl(
                    embedding_generation,
                    embedding_model,
                    dimension,
                )
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "dsn",
        nargs="?",
        default=os.getenv("PROJECT_MEMORY_DATABASE_URL"),
    )
    args = parser.parse_args()
    if not args.dsn:
        parser.error(
            "dsn is required (argument or PROJECT_MEMORY_DATABASE_URL)"
        )
    settings = Settings()
    provider = settings.embedding_registry().require(
        settings.new_project_embedding_generation
    )
    migrate_database(
        args.dsn,
        embedding_dimension=provider.dimension,
        embedding_generation=provider.generation,
        embedding_model=provider.model,
    )


if __name__ == "__main__":
    main()
