from __future__ import annotations

import json

import pytest

from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.embedding_registry import (
    EmbeddingGenerationUnavailable,
    EmbeddingProviderRegistry,
)


def test_registry_routes_generations_to_distinct_models_and_dimensions() -> None:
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

    assert registry.require(1).model == "embedding-v1"
    assert registry.require(1).dimension == 3
    assert registry.require(2).model == "embedding-v2"
    assert registry.require(2).dimension == 4


def test_registry_fails_closed_when_active_generation_is_unconfigured() -> None:
    registry = EmbeddingProviderRegistry(
        {
            1: DeterministicEmbeddingProvider(
                model="embedding-v1", dimension=3, generation=1
            )
        }
    )

    with pytest.raises(EmbeddingGenerationUnavailable):
        registry.require(2)


def test_registry_json_references_key_environment_without_secret_values() -> None:
    raw = json.dumps(
        {
            "1": {
                "provider": "openai-compatible",
                "model": "embedding-v1",
                "dimension": 3,
                "baseUrl": "https://embeddings.example/v1",
                "apiKeyEnv": "EMBEDDING_V1_API_KEY",
            }
        }
    )

    registry = EmbeddingProviderRegistry.from_json(
        raw, environ={"EMBEDDING_V1_API_KEY": "secret-value"}
    )

    assert registry.require(1).model == "embedding-v1"
    assert "secret-value" not in registry.safe_summary()


@pytest.mark.parametrize(
    "entry",
    [
        {
            "provider": "openai-compatible",
            "model": "embedding-v1",
            "dimension": 3,
            "baseUrl": "https://embeddings.example/v1",
            "apiKey": "inline-secret",
        },
        {
            "provider": "openai-compatible",
            "model": "embedding-v1",
            "dimension": 3,
            "baseUrl": "https://embeddings.example/v1",
            "apiKeyEnv": "MISSING_KEY",
        },
    ],
)
def test_registry_rejects_inline_or_missing_credentials(entry) -> None:
    with pytest.raises(ValueError):
        EmbeddingProviderRegistry.from_json(
            json.dumps({"1": entry}), environ={}
        )


@pytest.mark.parametrize(
    ("base_url", "key_env"),
    [
        ("https://user:password@embeddings.example/v1", "EMBEDDING_KEY"),
        ("https://embeddings.example/v1#fragment", "EMBEDDING_KEY"),
        ("https://embeddings.example/v1?region=us", "EMBEDDING_KEY"),
        ("https:///v1", "EMBEDDING_KEY"),
        (
            "https://embeddings.example/v1",
            "PROJECT_MEMORY_CURATOR_API_KEY",
        ),
        (
            "https://embeddings.example/v1",
            "PROJECT_MEMORY_CURATOR_FALLBACK_KEY",
        ),
    ],
)
def test_registry_rejects_credential_bearing_urls_and_curator_key_names(
    base_url: str, key_env: str
) -> None:
    raw = json.dumps(
        {
            "2": {
                "provider": "openai-compatible",
                "model": "embedding-v2",
                "dimension": 3,
                "baseUrl": base_url,
                "apiKeyEnv": key_env,
            }
        }
    )

    with pytest.raises(ValueError):
        EmbeddingProviderRegistry.from_json(
            raw, environ={key_env: "secret-value"}
        )
