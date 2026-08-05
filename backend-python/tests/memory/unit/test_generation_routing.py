from __future__ import annotations

from datetime import UTC, datetime

import pytest

from shrimpcrab.memory.contracts import MemorySearchRequest, WorkflowNodeContext
from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.embedding_registry import (
    EmbeddingGenerationUnavailable,
    EmbeddingProviderRegistry,
)
from shrimpcrab.memory.repositories.search import RecallSnapshot
from shrimpcrab.memory.retrieval.service import MemoryRetrievalService


class MixedGenerationRepository:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int, str, int]] = []

    def active_embedding_generation(self, scope, **_) -> int:
        return {"project-old": 1, "project-new": 2, "project-bad": 3}[
            scope.project_id
        ]

    def recall(self, scope, **kwargs) -> RecallSnapshot:
        self.calls.append(
            (
                scope.project_id,
                kwargs["embedding_generation"],
                kwargs["embedding_model"],
                kwargs["embedding_dimension"],
            )
        )
        return RecallSnapshot(0, (), ())


class WordCounter:
    encoding_name = "words"

    def count(self, text: str) -> int:
        return len(text.split())


class WordTokenizers:
    def counter_for(self, _target_model: str) -> WordCounter:
        return WordCounter()


def _request(project_id: str) -> MemorySearchRequest:
    return MemorySearchRequest(
        user_id="user-a",
        project_id=project_id,
        workflow_task="continue",
        node=WorkflowNodeContext(id="node-a", role="builder", task="build"),
        types=["project"],
        max_tokens=100,
        available_input_tokens=1_000,
        target_model="gpt-4o",
    )


@pytest.mark.anyio
async def test_mixed_projects_search_with_their_active_generation() -> None:
    repository = MixedGenerationRepository()
    registry = EmbeddingProviderRegistry(
        {
            1: DeterministicEmbeddingProvider(
                model="embedding-v1", dimension=3, generation=1
            ),
            2: DeterministicEmbeddingProvider(
                model="embedding-v2", dimension=4, generation=2
            ),
        }
    )
    service = MemoryRetrievalService(
        repository,
        registry,
        tokenizers=WordTokenizers(),
        now=lambda: datetime(2026, 7, 26, tzinfo=UTC),
        mode="hybrid",
    )

    await service.search(_request("project-old"))
    await service.search(_request("project-new"))

    assert repository.calls == [
        ("project-old", 1, "embedding-v1", 3),
        ("project-new", 2, "embedding-v2", 4),
    ]


@pytest.mark.anyio
async def test_search_missing_generation_route_fails_closed() -> None:
    service = MemoryRetrievalService(
        MixedGenerationRepository(),
        EmbeddingProviderRegistry(
            {
                1: DeterministicEmbeddingProvider(
                    model="embedding-v1", dimension=3, generation=1
                )
            }
        ),
        tokenizers=WordTokenizers(),
        mode="hybrid",
    )

    with pytest.raises(EmbeddingGenerationUnavailable):
        await service.search(_request("project-bad"))
