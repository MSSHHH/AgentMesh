from __future__ import annotations

from uuid import uuid4

import pytest
import psycopg
from pydantic import ValidationError
from psycopg import errors

from shrimpcrab.memory.config import Settings
from shrimpcrab.memory.embedding_indexes import (
    generation_index_matches,
    load_generation_index_metadata,
)
from shrimpcrab.memory.migrate import migrate_database


def test_initial_migration_enables_required_extensions(db_connection) -> None:
    rows = db_connection.execute(
        "select extname from pg_extension where extname in ('vector', 'pg_trgm')"
    ).fetchall()
    assert {row[0] for row in rows} == {"vector", "pg_trgm"}


def test_initial_migration_creates_approved_relational_tables(db_connection) -> None:
    rows = db_connection.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name LIKE 'memory_%'
        """
    ).fetchall()
    assert {row[0] for row in rows} == {
        "memory_candidate_sources",
        "memory_candidates",
        "memory_embeddings",
        "memory_entries",
        "memory_jobs",
        "memory_review_items",
        "memory_sources",
        "memory_version_sources",
        "memory_versions",
    }
    state_table = db_connection.execute(
        "SELECT to_regclass('public.project_memory_state')"
    ).fetchone()
    assert state_table[0] == "project_memory_state"


def test_memory_entry_identity_is_unique_within_tenant(db_connection) -> None:
    columns = db_connection.execute(
        """
        SELECT array_agg(attribute.attname ORDER BY key.ordinality)
        FROM pg_constraint AS pgc
        CROSS JOIN LATERAL unnest(pgc.conkey)
          WITH ORDINALITY AS key(attnum, ordinality)
        JOIN pg_attribute AS attribute
          ON attribute.attrelid = pgc.conrelid
         AND attribute.attnum = key.attnum
        WHERE pgc.conrelid = 'memory_entries'::regclass
          AND pgc.contype = 'u'
        GROUP BY pgc.oid
        """
    ).fetchall()
    assert ["user_id", "project_id", "type", "topic_key"] in [
        list(row[0]) for row in columns
    ]


def test_job_idempotency_is_enforced_by_database(db_connection) -> None:
    constraints = db_connection.execute(
        """
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'memory_jobs'::regclass
        """
    ).fetchall()
    names = {row[0] for row in constraints}
    assert "memory_jobs_idempotency_key_matches_request" in names
    assert "memory_jobs_logical_request_key" in names

    with pytest.raises(errors.CheckViolation):
        with db_connection.transaction():
            db_connection.execute(
                """
                INSERT INTO memory_jobs (
                  id, idempotency_key, user_id, project_id, execution_id,
                  curator_version, manifest, status, stage
                ) VALUES (
                  gen_random_uuid(), 'caller-controlled', 'user-a',
                  'project-a', 'execution-a', 'curator-v1', '{}',
                  'pending', 'accepted'
                )
                """
            )


def test_tenant_scoped_indexes_start_with_tenant_columns(db_connection) -> None:
    index_definitions = db_connection.execute(
        """
        SELECT indexdef
        FROM pg_indexes
        WHERE schemaname = 'public'
          AND indexname IN (
            'idx_memory_jobs_tenant_status',
            'idx_memory_entries_tenant_status',
            'idx_memory_versions_tenant_memory',
            'idx_memory_embeddings_tenant_generation',
            'idx_memory_sources_tenant_execution',
            'idx_memory_version_sources_tenant',
            'idx_memory_candidates_tenant_status',
            'idx_memory_review_items_tenant_status',
            'idx_project_memory_state_tenant'
          )
        """
    ).fetchall()
    assert len(index_definitions) == 9
    assert all("(user_id, project_id" in row[0] for row in index_definitions)


def test_generation_one_vector_index_uses_configured_dimension(db_connection) -> None:
    row = db_connection.execute(
        """
        SELECT indexdef
        FROM pg_indexes
        WHERE schemaname = 'public'
          AND indexname = 'idx_memory_embeddings_g1_hnsw'
        """
    ).fetchone()
    assert row is not None
    assert "vector(3)" in row[0]
    assert "generation = 1" in row[0]
    assert "model = 'text-embedding-3-small'::text" in row[0]
    assert "dimension = 3" in row[0]


def test_generation_one_large_index_uses_halfvec(
    isolated_postgres_dsn,
) -> None:
    migrate_database(isolated_postgres_dsn, embedding_dimension=3000)
    with psycopg.connect(isolated_postgres_dsn) as connection:
        row = connection.execute(
            """
            SELECT indexdef
            FROM pg_indexes
            WHERE schemaname = 'public'
              AND indexname = 'idx_memory_embeddings_g1_hnsw'
            """
        ).fetchone()
    assert row is not None
    assert "halfvec(3000)" in row[0]
    assert "halfvec_cosine_ops" in row[0]


def test_migration_sets_database_default_and_index_for_configured_generation(
    isolated_postgres_dsn,
) -> None:
    migrate_database(
        isolated_postgres_dsn,
        embedding_dimension=3,
        embedding_generation=2,
        embedding_model="embedding-v2",
    )
    with psycopg.connect(isolated_postgres_dsn) as connection:
        column_default = connection.execute(
            """
            SELECT column_default
            FROM information_schema.columns
            WHERE table_name = 'project_memory_state'
              AND column_name = 'embedding_generation'
            """
        ).fetchone()[0]
        indexes = {
            row[0]
            for row in connection.execute(
                """
                SELECT indexname
                FROM pg_indexes
                WHERE tablename = 'memory_embeddings'
                """
            ).fetchall()
        }

    assert column_default == "2"
    assert "idx_memory_embeddings_g2_hnsw" in indexes
    assert "idx_memory_embeddings_g1_hnsw" not in indexes


def test_migration_rebuilds_legacy_index_with_exact_generation_metadata(
    isolated_postgres_dsn,
) -> None:
    migrate_database(
        isolated_postgres_dsn,
        embedding_dimension=3,
        embedding_generation=1,
        embedding_model="embedding-v1",
    )
    with psycopg.connect(
        isolated_postgres_dsn, autocommit=True
    ) as connection:
        connection.execute("DROP INDEX idx_memory_embeddings_g1_hnsw")
        connection.execute(
            """
            CREATE INDEX idx_memory_embeddings_g1_hnsw
            ON memory_embeddings
            USING hnsw ((embedding::vector(3)) vector_cosine_ops)
            WHERE generation = 1
            """
        )

    migrate_database(
        isolated_postgres_dsn,
        embedding_dimension=3,
        embedding_generation=1,
        embedding_model="embedding-v1",
    )

    with psycopg.connect(isolated_postgres_dsn) as connection:
        metadata = load_generation_index_metadata(connection, 1)
    assert metadata is not None
    assert generation_index_matches(
        metadata,
        generation=1,
        model="embedding-v1",
        dimension=3,
    )


def test_catalog_lookup_ignores_same_named_index_in_another_schema(
    isolated_postgres_dsn,
) -> None:
    migrate_database(
        isolated_postgres_dsn,
        embedding_dimension=3,
        embedding_generation=1,
        embedding_model="embedding-v1",
    )
    with psycopg.connect(
        isolated_postgres_dsn, autocommit=True
    ) as connection:
        connection.execute("DROP INDEX idx_memory_embeddings_g1_hnsw")
        connection.execute("CREATE SCHEMA decoy")
        connection.execute(
            """
            CREATE TABLE decoy.memory_embeddings (
              embedding vector,
              generation integer,
              model text,
              dimension integer
            )
            """
        )
        connection.execute(
            """
            CREATE INDEX idx_memory_embeddings_g1_hnsw
            ON decoy.memory_embeddings
            USING hnsw ((embedding::vector(3)) vector_cosine_ops)
            WHERE generation = 1
              AND model = 'embedding-v1'
              AND dimension = 3
            """
        )

        metadata = load_generation_index_metadata(connection, 1)

    assert metadata is None


def test_migration_runner_records_migration_once(postgres_dsn, db_connection) -> None:
    migrate_database(postgres_dsn, embedding_dimension=3)
    rows = db_connection.execute(
        "SELECT version FROM schema_migrations ORDER BY version"
    ).fetchall()
    assert rows == [
        ("0001_initial",),
        ("0002_episodic_identity",),
        ("0003_curation_stages",),
        ("0004_extraction_checkpoint",),
        ("0005_reviews_and_project_deletions",),
        ("0006_workflow_completed_at",),
            ("0007_embedding_generation_lifecycle",),
            ("0008_embedding_generation_cleanup_fence",),
            ("0009_claude_code_memory_types",),
        ]


def test_episodic_identity_survives_a_migration_rerun(
    postgres_dsn, db_connection
) -> None:
    migrate_database(postgres_dsn, embedding_dimension=3)

    candidate_column = db_connection.execute(
        """
        SELECT is_nullable
        FROM information_schema.columns
        WHERE table_name = 'memory_candidates'
          AND column_name = 'execution_id'
        """
    ).fetchone()
    version_column = db_connection.execute(
        """
        SELECT is_nullable
        FROM information_schema.columns
        WHERE table_name = 'memory_versions'
          AND column_name = 'execution_id'
        """
    ).fetchone()
    association_order_column = db_connection.execute(
        """
        SELECT is_nullable
        FROM information_schema.columns
        WHERE table_name = 'memory_candidate_sources'
          AND column_name = 'source_order'
        """
    ).fetchone()
    assert candidate_column == ("YES",)
    assert version_column == ("YES",)
    assert association_order_column == ("NO",)


def test_candidate_execution_identity_must_match_its_job(
    db_connection,
) -> None:
    job_id = uuid4()
    source_id = uuid4()
    db_connection.execute(
        """
        INSERT INTO memory_jobs (
          id, idempotency_key, user_id, project_id, execution_id,
          curator_version, manifest, status, stage
        ) VALUES (
          %s, 'project-execution-fk:trusted:curator-v1',
          'user-execution-fk', 'project-execution-fk', 'trusted',
          'curator-v1', '{}', 'processing', 'extract'
        )
        """,
        (job_id,),
    )
    db_connection.execute(
        """
        INSERT INTO memory_sources (
          id, user_id, project_id, source_type, execution_id,
          content_hash, observed_at, authority_rank
        ) VALUES (
          %s, 'user-execution-fk', 'project-execution-fk',
          'platform_execution', 'trusted', %s, now(), 90
        )
        """,
        (source_id, "sha256:" + ("c" * 64)),
    )

    with pytest.raises(errors.ForeignKeyViolation):
        with db_connection.transaction():
            db_connection.execute(
                """
                INSERT INTO memory_candidates (
                  id, user_id, project_id, job_id, type, topic_key,
                  normalized_content, confidence, proposed_operation,
                  status, execution_id
                ) VALUES (
                  gen_random_uuid(), 'user-execution-fk',
                  'project-execution-fk', %s, 'feedback', 'episode.forged',
                  'content', 0.9, 'AUTO', 'pending', 'forged'
                )
                """,
                (job_id,),
            )


def test_candidate_execution_identity_must_match_its_source(
    db_connection,
) -> None:
    job_id = uuid4()
    source_id = uuid4()
    db_connection.execute(
        """
        INSERT INTO memory_jobs (
          id, idempotency_key, user_id, project_id, execution_id,
          curator_version, manifest, status, stage
        ) VALUES (
          %s, 'project-source-fk:trusted:curator-v1',
          'user-source-fk', 'project-source-fk', 'trusted',
          'curator-v1', '{}', 'processing', 'extract'
        )
        """,
        (job_id,),
    )
    db_connection.execute(
        """
        INSERT INTO memory_sources (
          id, user_id, project_id, source_type, execution_id,
          content_hash, observed_at, authority_rank
        ) VALUES (
          %s, 'user-source-fk', 'project-source-fk',
          'platform_execution', 'other-execution', %s, now(), 90
        )
        """,
        (source_id, "sha256:" + ("d" * 64)),
    )

    candidate_id = uuid4()
    db_connection.execute(
        """
        INSERT INTO memory_candidates (
          id, user_id, project_id, job_id, type, topic_key,
          normalized_content, confidence, proposed_operation,
          status, execution_id
        ) VALUES (
          %s, 'user-source-fk', 'project-source-fk', %s,
          'feedback', 'episode.forged', 'content', 0.9,
          'AUTO', 'pending', 'trusted'
        )
        """,
        (candidate_id, job_id),
    )

    with pytest.raises(errors.ForeignKeyViolation):
        with db_connection.transaction():
            db_connection.execute(
                """
                INSERT INTO memory_candidate_sources (
                  user_id, project_id, candidate_id, source_id,
                  execution_id, source_order
                ) VALUES (
                  'user-source-fk', 'project-source-fk', %s, %s,
                  'trusted', 0
                )
                """,
                (candidate_id, source_id),
            )


def test_settings_reads_and_validates_embedding_dimension(monkeypatch) -> None:
    monkeypatch.setenv("PROJECT_MEMORY_EMBEDDING_DIMENSION", "3")
    assert Settings().embedding_dimension == 3

    monkeypatch.setenv("PROJECT_MEMORY_EMBEDDING_DIMENSION", "0")
    with pytest.raises(ValidationError):
        Settings()

    monkeypatch.setenv("PROJECT_MEMORY_EMBEDDING_DIMENSION", "4000")
    assert Settings().embedding_dimension == 4000

    monkeypatch.setenv("PROJECT_MEMORY_EMBEDDING_DIMENSION", "4001")
    with pytest.raises(ValidationError):
        Settings()
