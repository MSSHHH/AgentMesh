from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from datetime import timedelta
from threading import Event
from uuid import uuid4

import pytest

from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.reindex import (
    EmbeddingGenerationRepository,
    EmbeddingReindexer,
    IncompleteEmbeddingGeneration,
)
from shrimpcrab.memory.embedding_registry import (
    EmbeddingGenerationUnavailable,
    EmbeddingProviderRegistry,
)
from shrimpcrab.memory.repositories.search import SearchRepository, TenantScope
from shrimpcrab.memory.runtime import EmbeddingRoutesReadiness


@pytest.fixture
def generation_repo(database) -> EmbeddingGenerationRepository:
    with database.transaction() as connection:
        connection.execute(
            """
            TRUNCATE memory_entries, memory_sources,
                     project_memory_state,
                     embedding_generation_lifecycle CASCADE
            """
        )
        connection.execute(
            "DROP INDEX IF EXISTS idx_memory_embeddings_g2_hnsw"
        )
    return EmbeddingGenerationRepository(database)


def _insert_active_versions(
    database,
    *,
    user_id: str = "user-reindex",
    project_id: str = "project-reindex",
    count: int = 3,
) -> list:
    version_ids = []
    with database.transaction() as connection:
        connection.execute(
            """
            INSERT INTO project_memory_state (
              user_id, project_id, embedding_generation
            ) VALUES (%s, %s, 1)
            """,
            (user_id, project_id),
        )
        for index in range(count):
            memory_id = uuid4()
            version_id = uuid4()
            version_ids.append(version_id)
            connection.execute(
                """
                INSERT INTO memory_entries (
                  id, user_id, project_id, type, topic_key, status,
                  importance, project_revision
                ) VALUES (%s, %s, %s, 'semantic', %s, 'active', 0.8, %s)
                """,
                (
                    memory_id,
                    user_id,
                    project_id,
                    f"reindex.topic.{index}",
                    index + 1,
                ),
            )
            connection.execute(
                """
                INSERT INTO memory_versions (
                  id, user_id, project_id, memory_id, version_no, content,
                  confidence, authority_rank, valid_from, curator_version,
                  search_text, lexical_document
                ) VALUES (
                  %s, %s, %s, %s, 1, %s, 0.9, 80, now(), 'curator-v1',
                  %s, to_tsvector('simple', %s)
                )
                """,
                (
                    version_id,
                    user_id,
                    project_id,
                    memory_id,
                    f"Memory content {index}",
                    f"memory content {index}",
                    f"memory content {index}",
                ),
            )
            connection.execute(
                "UPDATE memory_entries SET current_version_id = %s WHERE id = %s",
                (version_id, memory_id),
            )
            connection.execute(
                """
                INSERT INTO memory_embeddings (
                  id, user_id, project_id, version_id, generation, model,
                  dimension, embedding
                ) VALUES (%s, %s, %s, %s, 1, 'old-model', 3, %s)
                """,
                (
                    uuid4(),
                    user_id,
                    project_id,
                    version_id,
                    [0.1, 0.2, 0.3],
                ),
            )
    return version_ids


def _embed_generation(
    generation_repo: EmbeddingGenerationRepository,
    version_ids: list,
    *,
    generation: int,
    model: str,
) -> None:
    for version_id in version_ids:
        generation_repo.insert(
            version_id=version_id,
            generation=generation,
            model=model,
            vector=[0.1, 0.2, 0.3],
        )


def _mark_generation_cleaned(database, generation: int) -> None:
    with database.transaction() as connection:
        connection.execute(
            """
            INSERT INTO embedding_generation_lifecycle (
              generation, last_deactivated_at, cleaned_at
            ) VALUES (%s, now() - interval '2 hours', now())
            ON CONFLICT (generation) DO UPDATE
            SET last_deactivated_at = EXCLUDED.last_deactivated_at,
                cleaned_at = EXCLUDED.cleaned_at,
                updated_at = now()
            """,
            (generation,),
        )


def test_generation_switch_requires_complete_embedding_set(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    generation_repo.insert(
        version_id=versions[0],
        generation=2,
        model="test-embedding-v2",
        vector=[0.1, 0.2, 0.3],
    )

    with pytest.raises(IncompleteEmbeddingGeneration):
        generation_repo.activate_generation(
            user_id="user-reindex",
            project_id="project-reindex",
            generation=2,
            model="test-embedding-v2",
            dimension=3,
        )


def test_readiness_fails_when_active_generation_has_no_provider(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    _insert_active_versions(database)
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE project_memory_state
            SET embedding_generation = 2
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        )
    registry = EmbeddingProviderRegistry.single(
        DeterministicEmbeddingProvider(
            model="test-embedding-v1", dimension=3, generation=1
        )
    )

    with pytest.raises(RuntimeError, match="active embedding generation"):
        EmbeddingRoutesReadiness(database, registry).check()


def test_readiness_allows_configured_generation_without_current_embeddings(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    with database.transaction() as connection:
        connection.execute(
            """
            INSERT INTO project_memory_state (
              user_id, project_id, embedding_generation
            ) VALUES ('user-empty', 'project-empty', 2)
            """
        )
    registry = EmbeddingProviderRegistry.single(
        DeterministicEmbeddingProvider(
            model="test-embedding-v2", dimension=3, generation=2
        )
    )

    EmbeddingRoutesReadiness(
        database, registry, default_generation=2
    ).check()


def test_readiness_rejects_mixed_model_metadata_in_active_generation(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    for index, version_id in enumerate(versions):
        generation_repo.insert(
            version_id=version_id,
            generation=2,
            model=("foo" if index < 2 else "foobar"),
            vector=[0.1, 0.2, 0.3],
        )
    generation_repo.build_partial_index(
        generation=2, model="foo", dimension=3
    )
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE project_memory_state
            SET embedding_generation = 2
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        )
    registry = EmbeddingProviderRegistry.single(
        DeterministicEmbeddingProvider(
            model="foo", dimension=3, generation=2
        )
    )

    with pytest.raises(RuntimeError, match="embedding metadata"):
        EmbeddingRoutesReadiness(
            database, registry, default_generation=2
        ).check()


def test_readiness_accepts_exact_active_metadata_and_catalog_index(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    for version_id in versions:
        generation_repo.insert(
            version_id=version_id,
            generation=2,
            model="foo",
            vector=[0.1, 0.2, 0.3],
        )
    generation_repo.build_partial_index(
        generation=2, model="foo", dimension=3
    )
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE project_memory_state
            SET embedding_generation = 2
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        )
    registry = EmbeddingProviderRegistry.single(
        DeterministicEmbeddingProvider(
            model="foo", dimension=3, generation=2
        )
    )

    EmbeddingRoutesReadiness(
        database, registry, default_generation=2
    ).check()


@pytest.mark.parametrize("embedded_count", [0, 2])
def test_readiness_rejects_missing_active_current_embeddings(
    database,
    generation_repo: EmbeddingGenerationRepository,
    embedded_count: int,
) -> None:
    versions = _insert_active_versions(database)
    _embed_generation(
        generation_repo,
        versions[:embedded_count],
        generation=2,
        model="foo",
    )
    generation_repo.build_partial_index(
        generation=2, model="foo", dimension=3
    )
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE project_memory_state
            SET embedding_generation = 2
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        )
    registry = EmbeddingProviderRegistry.single(
        DeterministicEmbeddingProvider(
            model="foo", dimension=3, generation=2
        )
    )

    with pytest.raises(RuntimeError, match="incomplete"):
        EmbeddingRoutesReadiness(
            database, registry, default_generation=2
        ).check()


@pytest.mark.anyio
async def test_rebuild_is_resumable_switches_after_index_and_keeps_old_generation(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    generation_repo.insert(
        version_id=versions[0],
        generation=2,
        model="test-embedding-v2",
        vector=[0.1, 0.2, 0.3],
    )
    reindexer = EmbeddingReindexer(
        generation_repo,
        DeterministicEmbeddingProvider(
            model="test-embedding-v2", dimension=3, generation=2
        ),
        batch_size=2,
    )

    result = await reindexer.run()
    repeated = await reindexer.run()

    assert result.embedded_versions == 2
    assert result.activated_projects == 1
    assert repeated.embedded_versions == 0
    with database.transaction() as connection:
        state = connection.execute(
            """
            SELECT embedding_generation
            FROM project_memory_state
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        ).fetchone()
        counts = connection.execute(
            """
            SELECT generation, count(*)
            FROM memory_embeddings
            GROUP BY generation
            ORDER BY generation
            """
        ).fetchall()
        index = connection.execute(
            """
            SELECT indexdef
            FROM pg_indexes
            WHERE indexname = 'idx_memory_embeddings_g2_hnsw'
            """
        ).fetchone()
    assert state.embedding_generation == 2
    assert counts == [(1, 3), (2, 3)]
    assert index is not None
    assert "WHERE ((generation = 2)" in index.indexdef
    assert "vector(3)" in index.indexdef


def test_concurrent_reindex_runners_share_generation_checkpoint_safely(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    _insert_active_versions(database)
    provider = DeterministicEmbeddingProvider(
        model="test-embedding-v2", dimension=3, generation=2
    )

    def run_once():
        return asyncio.run(
            EmbeddingReindexer(
                EmbeddingGenerationRepository(database),
                provider,
                batch_size=1,
            ).run()
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(lambda _: run_once(), range(2)))

    assert sum(result.embedded_versions for result in results) == 3
    assert sum(result.activated_projects for result in results) == 1
    with database.transaction() as connection:
        count = connection.execute(
            """
            SELECT count(*)
            FROM memory_embeddings
            WHERE generation = 2
            """
        ).fetchone()[0]
    assert count == 3


def test_cleanup_and_switch_race_never_removes_active_generation(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    for version_id in versions:
        generation_repo.insert(
            version_id=version_id,
            generation=2,
            model="test-embedding-v2",
            vector=[0.1, 0.2, 0.3],
        )

    def switch():
        return EmbeddingGenerationRepository(database).activate_generation(
            user_id="user-reindex",
            project_id="project-reindex",
            generation=2,
            model="test-embedding-v2",
            dimension=3,
        )

    def cleanup():
        try:
            return EmbeddingGenerationRepository(
                database
            ).cleanup_generation(
                generation=1, grace_period=timedelta()
            )
        except ValueError:
            return "active"

    with ThreadPoolExecutor(max_workers=2) as executor:
        switch_result = executor.submit(switch)
        cleanup_result = executor.submit(cleanup)
        assert switch_result.result() is True
        cleanup_outcome = cleanup_result.result()

    with database.transaction() as connection:
        state = connection.execute(
            """
            SELECT embedding_generation
            FROM project_memory_state
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        ).fetchone()
        counts = dict(
            connection.execute(
                """
                SELECT generation, count(*)
                FROM memory_embeddings
                GROUP BY generation
                """
            ).fetchall()
        )
    assert state.embedding_generation == 2
    assert counts[2] == 3
    assert cleanup_outcome in {"active", 3}
    assert counts.get(1, 0) == (3 if cleanup_outcome == "active" else 0)


def test_cleanup_grace_starts_when_last_project_leaves_generation(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    _embed_generation(
        generation_repo,
        versions,
        generation=2,
        model="test-embedding-v2",
    )
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE memory_embeddings
            SET created_at = now() - interval '30 days'
            WHERE generation = 1
            """
        )

    generation_repo.activate_generation(
        user_id="user-reindex",
        project_id="project-reindex",
        generation=2,
        model="test-embedding-v2",
        dimension=3,
    )

    with pytest.raises(ValueError, match="grace period"):
        generation_repo.cleanup_generation(
            generation=1,
            grace_period=timedelta(hours=1),
        )

    with database.transaction() as connection:
        remaining = connection.execute(
            """
            SELECT count(*)
            FROM memory_embeddings
            WHERE generation = 1
            """
        ).fetchone()[0]
    assert remaining == 3


def test_cleanup_deletes_whole_generation_after_lifecycle_grace(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    _embed_generation(
        generation_repo,
        versions,
        generation=2,
        model="test-embedding-v2",
    )
    generation_repo.activate_generation(
        user_id="user-reindex",
        project_id="project-reindex",
        generation=2,
        model="test-embedding-v2",
        dimension=3,
    )
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE embedding_generation_lifecycle
            SET last_deactivated_at = now() - interval '2 hours'
            WHERE generation = 1
            """
        )

    deleted = generation_repo.cleanup_generation(
        generation=1,
        grace_period=timedelta(hours=1),
    )

    assert deleted == 3
    with database.transaction() as connection:
        remaining = connection.execute(
            """
            SELECT count(*)
            FROM memory_embeddings
            WHERE generation = 1
            """
        ).fetchone()[0]
    assert remaining == 0


def test_rollback_reactivates_generation_and_resets_cleanup_safety(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    _embed_generation(
        generation_repo,
        versions,
        generation=2,
        model="test-embedding-v2",
    )
    generation_repo.activate_generation(
        user_id="user-reindex",
        project_id="project-reindex",
        generation=2,
        model="test-embedding-v2",
        dimension=3,
    )
    generation_repo.activate_generation(
        user_id="user-reindex",
        project_id="project-reindex",
        generation=1,
        model="old-model",
        dimension=3,
    )

    with pytest.raises(ValueError, match="active"):
        generation_repo.cleanup_generation(
            generation=1,
            grace_period=timedelta(),
        )
    with pytest.raises(ValueError, match="grace period"):
        generation_repo.cleanup_generation(
            generation=2,
            grace_period=timedelta(hours=1),
        )


def test_lifecycle_deactivates_generation_only_after_last_project_leaves(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    first_versions = _insert_active_versions(
        database,
        user_id="user-first",
        project_id="project-first",
        count=1,
    )
    second_versions = _insert_active_versions(
        database,
        user_id="user-second",
        project_id="project-second",
        count=1,
    )
    _embed_generation(
        generation_repo,
        first_versions + second_versions,
        generation=2,
        model="test-embedding-v2",
    )

    generation_repo.activate_generation(
        user_id="user-first",
        project_id="project-first",
        generation=2,
        model="test-embedding-v2",
        dimension=3,
    )
    with database.transaction() as connection:
        after_first = connection.execute(
            """
            SELECT last_deactivated_at
            FROM embedding_generation_lifecycle
            WHERE generation = 1
            """
        ).fetchone()

    generation_repo.activate_generation(
        user_id="user-second",
        project_id="project-second",
        generation=2,
        model="test-embedding-v2",
        dimension=3,
    )
    with database.transaction() as connection:
        after_last = connection.execute(
            """
            SELECT last_deactivated_at
            FROM embedding_generation_lifecycle
            WHERE generation = 1
            """
        ).fetchone()

    assert after_first is None or after_first.last_deactivated_at is None
    assert after_last is not None
    assert after_last.last_deactivated_at is not None


@pytest.mark.anyio
async def test_empty_search_project_rolls_forward_and_releases_old_generation(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    scope = TenantScope("user-empty-rollout", "project-empty-rollout")
    assert SearchRepository(
        database, default_embedding_generation=1
    ).active_embedding_generation(scope) == 1
    reindexer = EmbeddingReindexer(
        generation_repo,
        DeterministicEmbeddingProvider(
            model="empty-v2", dimension=3, generation=2
        ),
    )

    result = await reindexer.run()
    deleted = generation_repo.cleanup_generation(
        generation=1, grace_period=timedelta()
    )
    with pytest.raises(EmbeddingGenerationUnavailable):
        SearchRepository(
            database, default_embedding_generation=1
        ).active_embedding_generation(
            TenantScope("user-after-cleanup", "project-after-cleanup")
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
    assert result.activated_projects == 1
    assert state.embedding_generation == 2
    assert deleted == 0


@pytest.mark.anyio
async def test_cleaned_generation_rejects_ordinary_reindex_and_switch_only(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    _insert_active_versions(database)
    _mark_generation_cleaned(database, 3)
    reindexer = EmbeddingReindexer(
        generation_repo,
        DeterministicEmbeddingProvider(
            model="recovered-v3", dimension=3, generation=3
        ),
    )

    with pytest.raises(EmbeddingGenerationUnavailable):
        await reindexer.run()
    with pytest.raises(EmbeddingGenerationUnavailable):
        await reindexer.run(switch_only=True)

    with database.transaction() as connection:
        count = connection.execute(
            "SELECT count(*) FROM memory_embeddings WHERE generation = 3"
        ).fetchone()[0]
        state = connection.execute(
            """
            SELECT embedding_generation
            FROM project_memory_state
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        ).fetchone()
    assert count == 0
    assert state.embedding_generation == 1


@pytest.mark.anyio
async def test_incomplete_cleaned_full_rebuild_keeps_fence_and_state(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    _insert_active_versions(database)
    _mark_generation_cleaned(database, 3)

    class IncompleteRepository(EmbeddingGenerationRepository):
        calls = 0

        def select_missing(self, **kwargs):
            self.calls += 1
            if self.calls > 1:
                return ()
            return super().select_missing(**kwargs)

    reindexer = EmbeddingReindexer(
        IncompleteRepository(database),
        DeterministicEmbeddingProvider(
            model="recovered-v3", dimension=3, generation=3
        ),
        batch_size=1,
    )

    with pytest.raises(IncompleteEmbeddingGeneration):
        await reindexer.run(rebuild_cleaned=True)

    with database.transaction() as connection:
        lifecycle = connection.execute(
            """
            SELECT cleaned_at, last_activated_at
            FROM embedding_generation_lifecycle
            WHERE generation = 3
            """
        ).fetchone()
        count = connection.execute(
            "SELECT count(*) FROM memory_embeddings WHERE generation = 3"
        ).fetchone()[0]
        state = connection.execute(
            """
            SELECT embedding_generation
            FROM project_memory_state
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        ).fetchone()
    assert lifecycle.cleaned_at is not None
    assert lifecycle.last_activated_at is None
    assert count == 1
    assert state.embedding_generation == 1


@pytest.mark.anyio
async def test_cleaned_full_rebuild_clears_fence_switches_and_is_idempotent(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    versions = _insert_active_versions(database)
    _mark_generation_cleaned(database, 3)
    reindexer = EmbeddingReindexer(
        generation_repo,
        DeterministicEmbeddingProvider(
            model="recovered-v3", dimension=3, generation=3
        ),
        batch_size=2,
    )

    rebuilt = await reindexer.run(rebuild_cleaned=True)
    repeated = await reindexer.run(rebuild_cleaned=True)

    assert rebuilt.embedded_versions == len(versions)
    assert rebuilt.activated_projects == 1
    assert repeated.embedded_versions == 0
    assert repeated.activated_projects == 0
    with database.transaction() as connection:
        lifecycle = connection.execute(
            """
            SELECT cleaned_at, last_activated_at, last_deactivated_at
            FROM embedding_generation_lifecycle
            WHERE generation = 3
            """
        ).fetchone()
        state = connection.execute(
            """
            SELECT embedding_generation
            FROM project_memory_state
            WHERE user_id = 'user-reindex'
              AND project_id = 'project-reindex'
            """
        ).fetchone()
    assert lifecycle.cleaned_at is None
    assert lifecycle.last_activated_at is not None
    assert lifecycle.last_deactivated_at is None
    assert state.embedding_generation == 3

    generation_repo.activate_generation(
        user_id="user-reindex",
        project_id="project-reindex",
        generation=1,
        model="old-model",
        dimension=3,
    )
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE embedding_generation_lifecycle
            SET last_deactivated_at = now() - interval '2 hours'
            WHERE generation = 3
            """
        )
    assert generation_repo.cleanup_generation(
        generation=3, grace_period=timedelta(hours=1)
    ) == len(versions)
    assert generation_repo.cleanup_generation(
        generation=3, grace_period=timedelta(hours=1)
    ) == 0
    rebuilt_again = await reindexer.run(rebuild_cleaned=True)
    assert rebuilt_again.embedded_versions == len(versions)
    assert rebuilt_again.activated_projects == 1


def test_cleaned_rebuild_serializes_new_state_and_cleanup(
    database, generation_repo: EmbeddingGenerationRepository
) -> None:
    _insert_active_versions(database)
    _mark_generation_cleaned(database, 3)
    started = Event()
    release = Event()

    class BlockingProvider(DeterministicEmbeddingProvider):
        async def embed_texts(self, texts):
            started.set()
            await asyncio.to_thread(release.wait)
            return await super().embed_texts(texts)

    reindexer = EmbeddingReindexer(
        generation_repo,
        BlockingProvider(
            model="recovered-v3", dimension=3, generation=3
        ),
    )

    def rebuild():
        return asyncio.run(reindexer.run(rebuild_cleaned=True))

    def create_state():
        return SearchRepository(
            database, default_embedding_generation=3
        ).active_embedding_generation(
            TenantScope("user-concurrent", "project-concurrent")
        )

    def cleanup():
        return EmbeddingGenerationRepository(database).cleanup_generation(
            generation=3, grace_period=timedelta()
        )

    with ThreadPoolExecutor(max_workers=3) as executor:
        rebuild_future = executor.submit(rebuild)
        assert started.wait(timeout=5)
        state_future = executor.submit(create_state)
        cleanup_future = executor.submit(cleanup)
        with pytest.raises(FutureTimeout):
            state_future.result(timeout=0.1)
        with pytest.raises(FutureTimeout):
            cleanup_future.result(timeout=0.1)
        release.set()

        assert rebuild_future.result(timeout=5).activated_projects == 1
        assert state_future.result(timeout=5) == 3
        with pytest.raises(ValueError, match="active"):
            cleanup_future.result(timeout=5)

    with database.transaction() as connection:
        fenced = connection.execute(
            """
            SELECT cleaned_at
            FROM embedding_generation_lifecycle
            WHERE generation = 3
            """
        ).fetchone()
        active = connection.execute(
            """
            SELECT count(*)
            FROM project_memory_state
            WHERE embedding_generation = 3
            """
        ).fetchone()[0]
    assert fenced.cleaned_at is None
    assert active == 2
