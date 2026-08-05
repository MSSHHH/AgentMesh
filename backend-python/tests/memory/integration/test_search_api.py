from __future__ import annotations

import asyncio
import time

from fastapi.testclient import TestClient
import pytest
import psycopg

from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.db import Database
from shrimpcrab.memory.embedding_registry import EmbeddingProviderRegistry
from shrimpcrab.memory.main import create_app
from shrimpcrab.memory.metrics import MetricRegistry, create_metrics
from shrimpcrab.memory.migrate import migrate_database
from shrimpcrab.memory.repositories.search import SearchRepository
from shrimpcrab.memory.repositories.search import RecallSnapshot
from shrimpcrab.memory.retrieval.packing import UnknownTokenizerProfile
from shrimpcrab.memory.retrieval.service import MemoryRetrievalService

from test_search_isolation import insert_memory


class WordCounter:
    encoding_name = "test_words"

    def count(self, text: str) -> int:
        return len(text.split())


class WordTokenizerRegistry:
    def counter_for(self, target_model: str) -> WordCounter:
        if target_model != "test-target-model":
            raise UnknownTokenizerProfile(target_model)
        return WordCounter()


def search_payload(**overrides):
    payload = {
        "userId": "user-api-search",
        "projectId": "project-api-search",
        "workflowTask": "Implement the PostgreSQL persistence layer",
        "node": {
            "id": "agent-backend",
            "role": "backend engineer",
            "task": "Create persistence",
        },
        "upstreamSummary": "Architecture selected PostgreSQL.",
        "types": ["user", "project", "reference", "feedback"],
        "maxTokens": 1000,
        "availableInputTokens": 10000,
        "targetModel": "test-target-model",
    }
    payload.update(overrides)
    return payload


def test_search_api_returns_revision_sources_scores_tokens_and_metadata(
    database,
) -> None:
    with database.transaction() as connection:
        _, version_id = insert_memory(
            connection,
            user_id="user-api-search",
            project_id="project-api-search",
            content="The database is PostgreSQL.",
            vector=(0.1, 0.2, 0.3),
        )
    service = MemoryRetrievalService(
        SearchRepository(database),
        DeterministicEmbeddingProvider(
            model="test-embedding",
            dimension=3,
            generation=1,
        ),
        tokenizers=WordTokenizerRegistry(),
        mode="hybrid",
    )
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
        )
    )

    response = client.post(
        "/internal/v1/memories/search",
        json=search_payload(),
        headers={"Authorization": "Bearer search-service-token"},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["projectRevision"] == 7
    assert [item["versionId"] for item in body["results"]] == [
        str(version_id)
    ]
    assert body["results"][0]["sources"][0]["logicalPath"] == (
        "docs/architecture.md"
    )
    assert body["results"][0]["scoreBreakdown"]["authority"] == 0.8
    assert body["results"][0]["tokenCount"] > 0
    assert body["metadata"]["packedTokenCount"] == sum(
        item["tokenCount"] for item in body["results"]
    )
    assert body["metadata"]["embeddingGeneration"] == 1
    assert body["metadata"]["targetModel"] == "test-target-model"
    assert body["metadata"]["tokenizerEncoding"] == "test_words"
    assert body["metadata"]["retrievalLatencyMs"] >= 0


def test_search_authentication_precedes_malformed_json(database) -> None:
    service = MemoryRetrievalService(
        SearchRepository(database),
        DeterministicEmbeddingProvider(
            model="test-embedding",
            dimension=3,
        ),
        tokenizers=WordTokenizerRegistry(),
        mode="hybrid",
    )


def test_lexical_mode_search_works_without_embeddings(database) -> None:
    with database.transaction() as connection:
        _, version_id = insert_memory(
            connection,
            user_id="user-api-search",
            project_id="project-api-search",
            content="The database is PostgreSQL with pgvector.",
        )
    service = MemoryRetrievalService(
        SearchRepository(database),
        EmbeddingProviderRegistry.empty(),
        tokenizers=WordTokenizerRegistry(),
        mode="lexical",
    )
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
        )
    )

    response = client.post(
        "/internal/v1/memories/search",
        json=search_payload(),
        headers={"Authorization": "Bearer search-service-token"},
    )

    assert response.status_code == 200
    body = response.json()
    assert str(version_id) in {
        item["versionId"] for item in body["results"]
    }
    assert body["metadata"]["embeddingGeneration"] is None
    assert body["metadata"]["embeddingModel"] is None
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
        )
    )

    unauthorized = client.post(
        "/internal/v1/memories/search",
        content="{",
        headers={"Content-Type": "application/json"},
    )
    authenticated = client.post(
        "/internal/v1/memories/search",
        content="{",
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer search-service-token",
        },
    )

    assert unauthorized.status_code == 401
    assert unauthorized.json() == {"detail": "Unauthorized"}
    assert authenticated.status_code == 422


class SlowRetrievalService:
    async def search(self, request, *, deadline_seconds):
        await asyncio.sleep(0.05)
        raise AssertionError("timeout failed to cancel retrieval")


def test_search_timeout_is_injectable() -> None:
    client = TestClient(
        create_app(
            retrieval_service=SlowRetrievalService(),
            service_token="search-service-token",
            search_timeout_seconds=0.001,
        )
    )

    response = client.post(
        "/internal/v1/memories/search",
        json=search_payload(),
        headers={"Authorization": "Bearer search-service-token"},
    )

    assert response.status_code == 504
    assert response.json() == {"detail": "Project Memory search timed out"}


class BlockingRepository:
    def recall(self, scope, **arguments):
        time.sleep(0.05)
        return RecallSnapshot(0, (), (), ())


def test_search_timeout_covers_blocking_database_recall() -> None:
    service = MemoryRetrievalService(
        BlockingRepository(),
        DeterministicEmbeddingProvider(
            model="test-embedding",
            dimension=3,
        ),
        tokenizers=WordTokenizerRegistry(),
        mode="hybrid",
    )
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
            search_timeout_seconds=0.001,
        )
    )

    response = client.post(
        "/internal/v1/memories/search",
        json=search_payload(),
        headers={"Authorization": "Bearer search-service-token"},
    )

    assert response.status_code == 504


def test_service_enforces_twenty_percent_input_budget(database) -> None:
    service = MemoryRetrievalService(
        SearchRepository(database),
        DeterministicEmbeddingProvider(
            model="test-embedding",
            dimension=3,
        ),
        tokenizers=WordTokenizerRegistry(),
        mode="hybrid",
    )
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
        )
    )

    response = client.post(
        "/internal/v1/memories/search",
        json=search_payload(
            maxTokens=1000,
            availableInputTokens=100,
        ),
        headers={"Authorization": "Bearer search-service-token"},
    )

    assert response.status_code == 200
    assert response.json()["metadata"]["memoryBudgetTokens"] == 20


def test_unknown_target_tokenizer_is_rejected_without_search(database) -> None:
    service = MemoryRetrievalService(
        SearchRepository(database),
        DeterministicEmbeddingProvider(
            model="test-embedding",
            dimension=3,
        ),
        tokenizers=WordTokenizerRegistry(),
        mode="hybrid",
    )
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
        )
    )

    response = client.post(
        "/internal/v1/memories/search",
        json=search_payload(targetModel="unknown-target-model"),
        headers={"Authorization": "Bearer search-service-token"},
    )

    assert response.status_code == 422
    assert response.json() == {"detail": "Unsupported target tokenizer"}


class InvalidEmbeddingProvider:
    generation = 1
    model = "test-embedding"
    dimension = 3

    def __init__(self, vectors) -> None:
        self._vectors = vectors

    async def embed_texts(self, texts):
        return self._vectors


class MissingModelEmbeddingProvider:
    generation = 1
    dimension = 3

    async def embed_texts(self, texts):
        return [[0.1, 0.2, 0.3]]


@pytest.mark.parametrize(
    "provider",
    [
        InvalidEmbeddingProvider([]),
        InvalidEmbeddingProvider(
            [[0.1, 0.2, 0.3], [0.1, 0.2, 0.3]]
        ),
        InvalidEmbeddingProvider([[0.1, 0.2]]),
        MissingModelEmbeddingProvider(),
    ],
)
def test_invalid_embedding_contract_returns_stable_unavailable(
    database,
    provider,
) -> None:
    service = MemoryRetrievalService(
        SearchRepository(database),
        provider,
        tokenizers=WordTokenizerRegistry(),
        mode="hybrid",
    )
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
        ),
        raise_server_exceptions=False,
    )

    response = client.post(
        "/internal/v1/memories/search",
        json=search_payload(),
        headers={"Authorization": "Bearer search-service-token"},
    )

    assert response.status_code == 503
    assert response.json() == {
        "detail": "Project Memory retrieval is unavailable"
    }


def test_http_deadline_terminates_database_lock_wait_and_releases_connection(
    database,
    postgres_dsn,
) -> None:
    with database.transaction() as connection:
        insert_memory(
            connection,
            user_id="user-api-deadline",
            project_id="project-api-deadline",
            content="locked database memory",
        )
    service = MemoryRetrievalService(
        SearchRepository(database),
        DeterministicEmbeddingProvider(
            model="test-embedding",
            dimension=3,
        ),
        tokenizers=WordTokenizerRegistry(),
        mode="hybrid",
    )
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
            search_timeout_seconds=0.2,
        )
    )
    locker = psycopg.connect(postgres_dsn)
    try:
        locker.execute("BEGIN")
        locker.execute("LOCK TABLE memory_entries IN ACCESS EXCLUSIVE MODE")

        response = client.post(
            "/internal/v1/memories/search",
            json=search_payload(
                userId="user-api-deadline",
                projectId="project-api-deadline",
                types=["project"],
            ),
            headers={"Authorization": "Bearer search-service-token"},
        )

        assert response.status_code == 504
        with database.transaction() as connection:
            assert connection.execute("SELECT 1").fetchone()[0] == 1
            assert connection.execute(
                "SHOW statement_timeout"
            ).fetchone()[0] == "0"
    finally:
        locker.rollback()
        locker.close()


def test_pool_acquisition_respects_search_deadline_and_recovers(
    isolated_postgres_dsn,
) -> None:
    migrate_database(isolated_postgres_dsn, embedding_dimension=3)
    constrained = Database(
        isolated_postgres_dsn, min_size=1, max_size=1
    )
    registry = MetricRegistry()
    metrics = create_metrics(registry)
    service = MemoryRetrievalService(
        SearchRepository(constrained),
        DeterministicEmbeddingProvider(
            model="test-embedding", dimension=3, generation=1
        ),
        tokenizers=WordTokenizerRegistry(),
        mode="hybrid",
    )
    client = TestClient(
        create_app(
            retrieval_service=service,
            service_token="search-service-token",
            search_timeout_seconds=0.75,
            metric_registry=registry,
            metrics=metrics,
        )
    )
    try:
        with constrained.pool.connection():
            started = time.perf_counter()
            unavailable = client.post(
                "/internal/v1/memories/search",
                json=search_payload(
                    userId="user-pool-deadline",
                    projectId="project-pool-deadline",
                ),
                headers={"Authorization": "Bearer search-service-token"},
            )
            elapsed = time.perf_counter() - started

        recovered = client.post(
            "/internal/v1/memories/search",
            json=search_payload(
                userId="user-pool-deadline",
                projectId="project-pool-deadline",
            ),
            headers={"Authorization": "Bearer search-service-token"},
        )
    finally:
        constrained.close()

    assert elapsed < 0.75
    assert unavailable.status_code == 503
    assert recovered.status_code == 200
    assert (
        'project_memory_search_degraded_total'
        '{error_class="database_unavailable"} 1.0'
    ) in registry.render()
