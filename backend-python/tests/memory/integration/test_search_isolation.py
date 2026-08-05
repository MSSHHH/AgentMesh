from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

import psycopg
import pytest

from shrimpcrab.memory.db import Database
from shrimpcrab.memory.contracts import MemorySearchRequest, WorkflowNodeContext
from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.embedding_registry import EmbeddingProviderRegistry
from shrimpcrab.memory.migrate import migrate_database
from shrimpcrab.memory.repositories.search import RetrievalTimeout
from shrimpcrab.memory.repositories.search import SearchRepository, TenantScope
from shrimpcrab.memory.retrieval.lexical import normalize_lexical_text
from shrimpcrab.memory.retrieval.service import MemoryRetrievalService


class _WordCounter:
    encoding_name = "words"

    def count(self, text: str) -> int:
        return len(text.split())


class _WordTokenizers:
    def counter_for(self, _target_model: str) -> _WordCounter:
        return _WordCounter()


def insert_memory(
    connection,
    *,
    user_id: str,
    project_id: str,
    content: str,
    memory_type: str = "project",
    status: str = "active",
    generation: int = 1,
    vector: tuple[float, ...] = (1.0, 0.0, 0.0),
    current: bool = True,
) -> tuple[UUID, UUID]:
    connection.execute(
        """
        INSERT INTO project_memory_state (
          user_id, project_id, current_revision, embedding_generation
        ) VALUES (%s, %s, 7, %s)
        ON CONFLICT (user_id, project_id) DO UPDATE
        SET current_revision = EXCLUDED.current_revision,
            embedding_generation = EXCLUDED.embedding_generation
        """,
        (user_id, project_id, generation),
    )
    memory_id = uuid4()
    version_id = uuid4()
    source_id = uuid4()
    connection.execute(
        """
        INSERT INTO memory_entries (
          id, user_id, project_id, type, topic_key, status,
          importance, project_revision
        ) VALUES (%s, %s, %s, %s, %s, %s, 0.9, 7)
        """,
        (
            memory_id,
            user_id,
            project_id,
            memory_type,
            f"topic-{memory_id}",
            status,
        ),
    )
    search_text = normalize_lexical_text(content)
    connection.execute(
        """
        INSERT INTO memory_versions (
          id, user_id, project_id, memory_id, version_no, content,
          confidence, authority_rank, valid_from, curator_version,
          search_text, lexical_document
        ) VALUES (
          %s, %s, %s, %s, 1, %s, 0.95, 80, %s, 'curator-v1',
          %s, to_tsvector('simple', %s)
        )
        """,
        (
            version_id,
            user_id,
            project_id,
            memory_id,
            content,
            datetime(2026, 7, 25, tzinfo=UTC),
            search_text,
            search_text,
        ),
    )
    if current:
        connection.execute(
            """
            UPDATE memory_entries SET current_version_id = %s WHERE id = %s
            """,
            (version_id, memory_id),
        )
    connection.execute(
        """
        INSERT INTO memory_embeddings (
          id, user_id, project_id, version_id, generation,
          model, dimension, embedding
        ) VALUES (%s, %s, %s, %s, %s, 'test-embedding', %s, %s)
        """,
        (
            uuid4(),
            user_id,
            project_id,
            version_id,
            generation,
            len(vector),
            list(vector),
        ),
    )
    connection.execute(
        """
        INSERT INTO memory_sources (
          id, user_id, project_id, source_type, logical_path,
          content_hash, evidence_excerpt, observed_at, authority_rank
        ) VALUES (
          %s, %s, %s, 'project_document', 'docs/architecture.md',
          %s, %s, %s, 80
        )
        """,
        (
            source_id,
            user_id,
            project_id,
            "sha256:" + ("c" * 64),
            content,
            datetime(2026, 7, 25, tzinfo=UTC),
        ),
    )
    connection.execute(
        """
        INSERT INTO memory_version_sources (
          user_id, project_id, version_id, source_id
        ) VALUES (%s, %s, %s, %s)
        """,
        (user_id, project_id, version_id, source_id),
    )
    return memory_id, version_id


def test_dual_recall_is_tenant_scoped_current_and_active(database) -> None:
    requested = ("user-search", "project-search")
    with database.transaction() as connection:
        _, expected_version = insert_memory(
            connection,
            user_id=requested[0],
            project_id=requested[1],
            content="PostgreSQL 报错 E_CONN_RESET",
        )
        insert_memory(
            connection,
            user_id=requested[0],
            project_id="project-other",
            content="PostgreSQL 报错 E_CONN_RESET",
        )
        insert_memory(
            connection,
            user_id="user-other",
            project_id=requested[1],
            content="PostgreSQL 报错 E_CONN_RESET",
        )
        insert_memory(
            connection,
            user_id=requested[0],
            project_id=requested[1],
            content="PostgreSQL archived",
            status="archived",
        )
        insert_memory(
            connection,
            user_id=requested[0],
            project_id=requested[1],
            content="PostgreSQL stale",
            current=False,
        )

    recalled = SearchRepository(database).recall(
        TenantScope(user_id=requested[0], project_id=requested[1]),
        query_tokens=normalize_lexical_text(
            "PostgreSQL 报错 E_CONN_RESET"
        ),
        query_embedding=(1.0, 0.0, 0.0),
        embedding_generation=1,
        embedding_model="test-embedding",
        embedding_dimension=3,
        types=("project", "feedback"),
    )

    found = {
        hit.version_id for hit in recalled.lexical + recalled.vector
    }
    assert found == {str(expected_version)}
    assert recalled.project_revision == 7


def test_disputed_memory_requires_explicit_opt_in(database) -> None:
    with database.transaction() as connection:
        _, disputed_version = insert_memory(
            connection,
            user_id="user-dispute",
            project_id="project-dispute",
            content="investigate conflict marker",
            status="disputed",
        )
    repository = SearchRepository(database)
    arguments = dict(
        query_tokens=normalize_lexical_text(
            "investigate conflict marker"
        ),
        query_embedding=(1.0, 0.0, 0.0),
        embedding_generation=1,
        embedding_model="test-embedding",
        embedding_dimension=3,
        types=("project",),
    )

    normal = repository.recall(
        TenantScope("user-dispute", "project-dispute"),
        **arguments,
    )
    investigation = repository.recall(
        TenantScope("user-dispute", "project-dispute"),
        include_disputed=True,
        **arguments,
    )

    assert normal.lexical == normal.vector == ()
    assert {
        hit.version_id
        for hit in investigation.lexical + investigation.vector
    } == {str(disputed_version)}


def test_vector_recall_uses_active_embedding_generation(database) -> None:
    with database.transaction() as connection:
        _, expected_version = insert_memory(
            connection,
            user_id="user-generation",
            project_id="project-generation",
            content="semantically related but no lexical query term",
            generation=2,
            vector=(0.0, 1.0, 0.0),
        )

    recalled = SearchRepository(database).recall(
        TenantScope("user-generation", "project-generation"),
        query_tokens=normalize_lexical_text("unmatched"),
        query_embedding=(0.0, 1.0, 0.0),
        embedding_generation=2,
        embedding_model="test-embedding",
        embedding_dimension=3,
        types=("project",),
        statement_timeout_ms=500,
    )

    assert [hit.version_id for hit in recalled.vector] == [
        str(expected_version)
    ]


@pytest.mark.anyio
async def test_new_project_search_uses_configured_generation_without_gen1(
    database,
) -> None:
    scope = TenantScope("user-new-default", "project-new-default")
    service = MemoryRetrievalService(
        SearchRepository(database, default_embedding_generation=2),
        EmbeddingProviderRegistry.single(
            DeterministicEmbeddingProvider(
                model="embedding-v2", dimension=3, generation=2
            )
        ),
        tokenizers=_WordTokenizers(),
        mode="hybrid",
    )

    response = await service.search(
        MemorySearchRequest(
            user_id=scope.user_id,
            project_id=scope.project_id,
            workflow_task="continue",
            node=WorkflowNodeContext(
                id="node-a", role="builder", task="build"
            ),
            types=["project"],
            max_tokens=100,
            available_input_tokens=1_000,
            target_model="gpt-4o",
        )
    )

    with database.transaction() as connection:
        state = connection.execute(
            """
            SELECT embedding_generation
            FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (scope.user_id, scope.project_id),
        ).fetchone()
    assert response.metadata.embedding_generation == 2
    assert response.results == []
    assert state.embedding_generation == 2


def test_new_project_state_clears_stale_generation_deactivation(
    database,
) -> None:
    scope = TenantScope("user-lifecycle-new", "project-lifecycle-new")
    with database.transaction() as connection:
        connection.execute(
            """
            DELETE FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (scope.user_id, scope.project_id),
        )
        connection.execute(
            """
            INSERT INTO embedding_generation_lifecycle (
              generation, last_deactivated_at
            ) VALUES (2, now() - interval '30 days')
            ON CONFLICT (generation) DO UPDATE
            SET last_deactivated_at = EXCLUDED.last_deactivated_at
            """
        )

    generation = SearchRepository(
        database, default_embedding_generation=2
    ).active_embedding_generation(scope)

    with database.transaction() as connection:
        lifecycle = connection.execute(
            """
            SELECT last_deactivated_at
            FROM embedding_generation_lifecycle
            WHERE generation = 2
            """
        ).fetchone()
    assert generation == 2
    assert lifecycle.last_deactivated_at is None


def test_statement_timeout_cancels_lock_wait_and_connection_is_reusable(
    database,
    postgres_dsn,
) -> None:
    with database.transaction() as connection:
        insert_memory(
            connection,
            user_id="user-timeout",
            project_id="project-timeout",
            content="database lock timeout",
        )
    locker = psycopg.connect(postgres_dsn)
    try:
        locker.execute("BEGIN")
        locker.execute("LOCK TABLE memory_entries IN ACCESS EXCLUSIVE MODE")

        with pytest.raises(RetrievalTimeout):
            SearchRepository(database).recall(
                TenantScope("user-timeout", "project-timeout"),
                query_tokens=normalize_lexical_text(
                    "database lock timeout"
                ),
                query_embedding=(1.0, 0.0, 0.0),
                embedding_generation=1,
                embedding_model="test-embedding",
                embedding_dimension=3,
                types=("project",),
                statement_timeout_ms=50,
            )

        with database.transaction() as connection:
            assert connection.execute("SELECT 1").fetchone()[0] == 1
            assert connection.execute(
                "SHOW statement_timeout"
            ).fetchone()[0] == "0"
    finally:
        locker.rollback()
        locker.close()


def test_halfvec_recall_supports_active_dimensions_above_two_thousand(
    isolated_postgres_dsn,
) -> None:
    migrate_database(isolated_postgres_dsn, embedding_dimension=2_001)
    isolated_database = Database(isolated_postgres_dsn)
    vector = (1.0,) + ((0.0,) * 2_000)
    try:
        with isolated_database.transaction() as connection:
            _, expected_version = insert_memory(
                connection,
                user_id="user-halfvec",
                project_id="project-halfvec",
                content="large embedding generation",
                vector=vector,
            )

        recalled = SearchRepository(isolated_database).recall(
            TenantScope("user-halfvec", "project-halfvec"),
            query_tokens=normalize_lexical_text("unmatched"),
            query_embedding=vector,
            embedding_generation=1,
            embedding_model="test-embedding",
            embedding_dimension=2_001,
            types=("project",),
            statement_timeout_ms=2_000,
        )

        assert [hit.version_id for hit in recalled.vector] == [
            str(expected_version)
        ]
    finally:
        isolated_database.close()
