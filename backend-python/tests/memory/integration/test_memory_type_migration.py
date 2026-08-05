"""Migration 0009: Claude Code taxonomy, description, and dream state."""

from __future__ import annotations

import psycopg
import pytest
from psycopg import errors

from shrimpcrab.memory.migrate import (
    MIGRATIONS_DIRECTORY,
    migrate_database,
)


def apply_migrations_before_0009(dsn: str) -> None:
    """Apply 0001..0008 only, replicating the pre-taxonomy schema."""

    with psycopg.connect(dsn) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
              version text PRIMARY KEY,
              applied_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
        for migration_path in sorted(MIGRATIONS_DIRECTORY.glob("*.sql")):
            if migration_path.stem.startswith("0009"):
                continue
            applied = connection.execute(
                "SELECT 1 FROM schema_migrations WHERE version = %s",
                (migration_path.stem,),
            ).fetchone()
            if applied is None:
                connection.execute(migration_path.read_text())
                connection.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s)",
                    (migration_path.stem,),
                )


def seed_legacy_rows(dsn: str) -> None:
    with psycopg.connect(dsn) as connection:
        connection.execute(
            """
            INSERT INTO memory_jobs (
              id, idempotency_key, user_id, project_id, execution_id,
              curator_version, manifest, status, stage
            ) VALUES (
              '44444444-4444-4444-4444-444444444444',
              'project-legacy:exec-legacy:curator-v1',
              'user-legacy', 'project-legacy', 'exec-legacy',
              'curator-v1', '{}', 'pending', 'collect'
            )
            """
        )
        connection.execute(
            """
            INSERT INTO project_memory_state (
              user_id, project_id, current_revision, embedding_generation
            ) VALUES ('user-legacy', 'project-legacy', 3, 1)
            """
        )
        connection.execute(
            """
            INSERT INTO memory_entries (
              id, user_id, project_id, type, topic_key, status,
              current_version_id, importance, project_revision
            ) VALUES
              ('11111111-1111-1111-1111-111111111111', 'user-legacy',
               'project-legacy', 'semantic', 'database.engine', 'active',
               NULL, 0.9, 1),
              ('22222222-2222-2222-2222-222222222222', 'user-legacy',
               'project-legacy', 'procedural', 'database.engine', 'active',
               NULL, 0.8, 2),
              ('33333333-3333-3333-3333-333333333333', 'user-legacy',
               'project-legacy', 'episodic', 'feedback.deadline', 'active',
               NULL, 0.7, 3)
            """
        )
        connection.execute(
            """
            INSERT INTO memory_candidates (
              id, user_id, project_id, job_id, type, topic_key,
              normalized_content, structured_value, confidence,
              proposed_operation, status
            ) VALUES (
              'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'user-legacy',
              'project-legacy', '44444444-4444-4444-4444-444444444444',
              'semantic', 'database.engine', 'content', '{}', 0.9,
              'AUTO', 'pending'
            )
            """
        )


def test_migration_0009_maps_legacy_types_and_archives_conflicts(
    isolated_postgres_dsn: str,
) -> None:
    apply_migrations_before_0009(isolated_postgres_dsn)
    seed_legacy_rows(isolated_postgres_dsn)

    migrate_database(isolated_postgres_dsn, embedding_dimension=3)

    with psycopg.connect(isolated_postgres_dsn) as connection:
        entries = connection.execute(
            """
            SELECT type, topic_key, status
            FROM memory_entries
            WHERE user_id = 'user-legacy'
            ORDER BY topic_key, status
            """
        ).fetchall()
        by_topic: dict[str, list[tuple[str, str]]] = {}
        for row in entries:
            by_topic.setdefault(row[1], []).append(
                (row[0], row[2])
            )
        assert by_topic["database.engine"] == [("project", "active")]
        assert by_topic["archived.database.engine"] == [
            ("project", "archived")
        ]
        assert by_topic["feedback.deadline"] == [("feedback", "active")]

        candidate_type = connection.execute(
            """
            SELECT type FROM memory_candidates
            WHERE user_id = 'user-legacy'
            """
        ).fetchone()
        assert candidate_type[0] == "project"


def test_migration_0009_adds_description_and_dream_state_columns(
    isolated_postgres_dsn: str,
) -> None:
    apply_migrations_before_0009(isolated_postgres_dsn)

    migrate_database(isolated_postgres_dsn, embedding_dimension=3)

    with psycopg.connect(isolated_postgres_dsn) as connection:
        entry_description = connection.execute(
            """
            SELECT data_type
            FROM information_schema.columns
            WHERE table_name = 'memory_entries'
              AND column_name = 'description'
            """
        ).fetchone()
        assert entry_description[0] == "text"
        candidate_description = connection.execute(
            """
            SELECT column_default
            FROM information_schema.columns
            WHERE table_name = 'memory_candidates'
              AND column_name = 'description'
            """
        ).fetchone()
        assert candidate_description[0] == "''::text"
        state_columns = {
            row[0]
            for row in connection.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = 'project_memory_state'
                """
            ).fetchall()
        }
        assert "last_consolidated_at" in state_columns
        assert "consolidation_revision" in state_columns
        index = connection.execute(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE indexname = 'idx_memory_versions_feedback_execution'
            """
        ).fetchone()
        assert index is not None


def test_migration_0009_rejects_legacy_type_values(
    isolated_postgres_dsn: str,
) -> None:
    migrate_database(isolated_postgres_dsn, embedding_dimension=3)

    with psycopg.connect(isolated_postgres_dsn) as connection:
        with pytest.raises(errors.CheckViolation):
            connection.execute(
                """
                INSERT INTO memory_entries (
                  id, user_id, project_id, type, topic_key, status,
                  importance, project_revision
                ) VALUES (
                  gen_random_uuid(), 'user-a', 'project-a', 'semantic',
                  'database.engine', 'active', 0.8, 1
                )
                """
            )
