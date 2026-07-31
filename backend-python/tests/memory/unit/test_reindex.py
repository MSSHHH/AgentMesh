from __future__ import annotations

from contextlib import contextmanager
from uuid import uuid4

import pytest

from shrimpcrab.memory import reindex as reindex_module
from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.reindex import (
    EmbeddingGenerationConflict,
    EmbeddingReindexer,
    IncompleteEmbeddingGeneration,
    VersionToEmbed,
    _generation_index_ddl,
    _parser,
    _run_cli,
    provider_for_reindex,
)
from shrimpcrab.memory.config import Settings


class RecordingGenerationRepository:
    def __init__(self, *, cleaned: bool = False) -> None:
        self.missing = [
            VersionToEmbed(
                uuid4(), "user-a", "project-a", "first memory"
            ),
            VersionToEmbed(
                uuid4(), "user-a", "project-a", "second memory"
            ),
        ]
        self.events: list[str] = []
        self.cleaned = cleaned

    @contextmanager
    def generation_lock(self, generation: int):
        self.events.append(f"lock:{generation}")
        try:
            yield self
        finally:
            self.events.append(f"unlock:{generation}")

    def select_missing(self, **_):
        batch, self.missing = self.missing, []
        return tuple(batch)

    def prepare_rebuild(self, **_):
        return self.cleaned

    def insert(self, **_):
        self.events.append("insert")
        return True

    def build_partial_index(self, **_):
        self.events.append("index")

    def projects_for_generation(self, **_):
        return (("user-a", "project-a"),)

    def activate_generation(self, **_):
        assert self.events[-1] == "index"
        self.events.append("activate")
        return True

    def activate_rebuilt_generation(self, **_):
        assert self.events[-1] == "index"
        self.events.append("activate-rebuilt")
        return 1


@pytest.mark.anyio
async def test_reindex_builds_index_before_project_activation() -> None:
    repository = RecordingGenerationRepository()
    reindexer = EmbeddingReindexer(
        repository,
        DeterministicEmbeddingProvider(
            model="embedding-v2", dimension=3, generation=2
        ),
        batch_size=100,
    )

    result = await reindexer.run()

    assert result.embedded_versions == 2
    assert result.activated_projects == 1
    assert repository.events == [
        "lock:2",
        "insert",
        "insert",
        "index",
        "activate",
        "unlock:2",
    ]


def test_generation_index_uses_halfvec_above_vector_limit() -> None:
    ddl = _generation_index_ddl(
        index_name="idx_memory_embeddings_g2_hnsw",
        generation=2,
        model="embedding-v2",
        dimension=3_072,
    ).as_string()

    assert "embedding::halfvec(3072)" in ddl
    assert "halfvec_cosine_ops" in ddl
    assert "generation = 2" in ddl
    assert "model = 'embedding-v2'" in ddl


@pytest.mark.anyio
async def test_reindex_stops_on_conflicting_generation_checkpoint() -> None:
    repository = RecordingGenerationRepository()
    def conflict(**_):
        raise EmbeddingGenerationConflict

    repository.insert = conflict
    reindexer = EmbeddingReindexer(
        repository,
        DeterministicEmbeddingProvider(
            model="embedding-v2", dimension=3, generation=2
        ),
    )

    with pytest.raises(EmbeddingGenerationConflict):
        await reindexer.run()


@pytest.mark.anyio
async def test_switch_only_refuses_incomplete_rollback_generation() -> None:
    repository = RecordingGenerationRepository()
    reindexer = EmbeddingReindexer(
        repository,
        DeterministicEmbeddingProvider(
            model="embedding-v1", dimension=3, generation=1
        ),
    )

    with pytest.raises(IncompleteEmbeddingGeneration):
        await reindexer.run(switch_only=True)

    assert repository.events == ["lock:1", "unlock:1"]


@pytest.mark.anyio
async def test_cleaned_generation_requires_explicit_full_rebuild() -> None:
    repository = RecordingGenerationRepository(cleaned=True)
    reindexer = EmbeddingReindexer(
        repository,
        DeterministicEmbeddingProvider(
            model="embedding-v2", dimension=3, generation=2
        ),
    )

    with pytest.raises(RuntimeError, match="cleaned"):
        await reindexer.run()

    assert repository.events == ["lock:2", "unlock:2"]


@pytest.mark.anyio
async def test_cleaned_full_rebuild_activates_projects_atomically() -> None:
    repository = RecordingGenerationRepository(cleaned=True)
    reindexer = EmbeddingReindexer(
        repository,
        DeterministicEmbeddingProvider(
            model="embedding-v2", dimension=3, generation=2
        ),
    )

    result = await reindexer.run(rebuild_cleaned=True)

    assert result.embedded_versions == 2
    assert result.activated_projects == 1
    assert repository.events == [
        "lock:2",
        "insert",
        "insert",
        "index",
        "activate-rebuilt",
        "unlock:2",
    ]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("mode_args", "message"),
    [
        (
            ["--rebuild-cleaned", "--cleanup-generation", "2"],
            "cleanup must be a separate command",
        ),
        (
            ["--switch-only", "--cleanup-generation", "2"],
            "cleanup must be a separate command",
        ),
        (
            ["--cleanup-generation", "1"],
            "target generation cannot be cleaned",
        ),
    ],
)
async def test_cli_rejects_dangerous_cleanup_combinations_before_database_work(
    monkeypatch, mode_args, message
) -> None:
    args = _parser().parse_args(
        [
            "--generation",
            "1",
            *mode_args,
            "--database-url",
            "postgresql://must-not-connect",
        ]
    )

    def unexpected_database(_dsn):
        pytest.fail("invalid CLI combination reached database construction")

    monkeypatch.setattr(reindex_module, "Database", unexpected_database)

    with pytest.raises(ValueError, match=message):
        await _run_cli(args)


def test_reindex_provider_comes_from_generation_registry(monkeypatch) -> None:
    monkeypatch.setenv("GENERATION_TWO_KEY", "secret")
    settings = Settings(
        embedding_providers_json=(
            '{"2":{"provider":"openai-compatible",'
            '"model":"embedding-v2","dimension":4,'
            '"baseUrl":"https://embedding.example/v1",'
            '"apiKeyEnv":"GENERATION_TWO_KEY"}}'
        )
    )

    provider = provider_for_reindex(settings, generation=2)

    assert provider.generation == 2
    assert provider.model == "embedding-v2"
    assert provider.dimension == 4
