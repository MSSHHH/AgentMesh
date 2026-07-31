from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest

from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.curation.pipeline import CurationPipeline
from shrimpcrab.memory.domain.models import CommitResult, MemoryCandidate
from shrimpcrab.memory.embedding_registry import (
    EmbeddingGenerationUnavailable,
    EmbeddingProviderRegistry,
)


class RecordingJobs:
    def start_stage(self, *_args) -> bool:
        return True

    def finish_stage(self, *_args, **_kwargs) -> bool:
        return True

    def complete(self, *_args, **_kwargs):
        return SimpleNamespace()


@dataclass(frozen=True)
class Match:
    current: None = None
    relation: str = "none"


class RoutingMemories:
    def __init__(self, generation: int) -> None:
        self.generation = generation
        self.commits: list[tuple[int, str, int]] = []
        self.candidate = MemoryCandidate(
            id=uuid4(),
            job_id=uuid4(),
            user_id="user-a",
            project_id="project-a",
            type="semantic",
            topic_key="architecture.database",
            content="PostgreSQL is selected.",
            confidence=0.9,
            authority_rank=80,
            source_ids=(uuid4(),),
            execution_id="execution-a",
        )

    def checkpointed_candidates(self, _job):
        return [self.candidate]

    def active_embedding_generation(self, _job) -> int:
        return self.generation

    def match_candidate(self, *_args, **_kwargs) -> Match:
        return Match()

    def commit_decision(self, *_args, **kwargs) -> CommitResult:
        vector = kwargs["embedding"]
        self.commits.append(
            (
                kwargs["embedding_generation"],
                kwargs["embedding_model"],
                len(vector),
            )
        )
        return CommitResult(
            memory_id=uuid4(),
            version_id=uuid4(),
            project_revision=1,
            operation="INSERT",
        )


def _job():
    return SimpleNamespace(
        id=uuid4(),
        user_id="user-a",
        project_id="project-a",
        execution_id="execution-a",
        lease_owner="worker-a",
        created_at=datetime(2026, 7, 26, tzinfo=UTC),
    )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("generation", "model", "dimension"),
    [(1, "embedding-v1", 3), (2, "embedding-v2", 4)],
)
async def test_curation_writes_with_project_active_generation(
    generation: int, model: str, dimension: int
) -> None:
    memories = RoutingMemories(generation)
    pipeline = CurationPipeline(
        jobs=RecordingJobs(),
        source_client=SimpleNamespace(),
        extractor=SimpleNamespace(),
        embedding_registry=EmbeddingProviderRegistry(
            {
                1: DeterministicEmbeddingProvider(
                    model="embedding-v1", dimension=3, generation=1
                ),
                2: DeterministicEmbeddingProvider(
                    model="embedding-v2", dimension=4, generation=2
                ),
            }
        ),
        memories=memories,
    )

    await pipeline.run(_job())

    assert memories.commits == [(generation, model, dimension)]


@pytest.mark.anyio
async def test_curation_missing_generation_route_fails_before_commit() -> None:
    memories = RoutingMemories(2)
    pipeline = CurationPipeline(
        jobs=RecordingJobs(),
        source_client=SimpleNamespace(),
        extractor=SimpleNamespace(),
        embedding_registry=EmbeddingProviderRegistry(
            {
                1: DeterministicEmbeddingProvider(
                    model="embedding-v1", dimension=3, generation=1
                )
            }
        ),
        memories=memories,
    )

    with pytest.raises(EmbeddingGenerationUnavailable):
        await pipeline.run(_job())
    assert memories.commits == []
