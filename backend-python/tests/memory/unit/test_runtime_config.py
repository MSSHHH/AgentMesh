from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from shrimpcrab.memory.config import Settings
from shrimpcrab.memory.repositories.jobs import retry_delay_seconds
from shrimpcrab.memory.runtime import (
    ConfigurationReadiness,
    DependencyReadiness,
)


def test_runtime_settings_map_documented_environment(monkeypatch) -> None:
    monkeypatch.setenv(
        "PROJECT_MEMORY_DATABASE_URL", "postgresql://memory@postgres/memory"
    )
    monkeypatch.setenv("PROJECT_MEMORY_SERVICE_TOKEN", "service-secret")
    monkeypatch.setenv(
        "PLATFORM_INTERNAL_BASE_URL", "http://backend:3002"
    )
    monkeypatch.setenv("EMBEDDING_V1_KEY", "embedding-secret")
    monkeypatch.setenv(
        "PROJECT_MEMORY_EMBEDDING_PROVIDERS_JSON",
        json.dumps(
            {
                "1": {
                    "provider": "openai-compatible",
                    "model": "embedding-v1",
                    "dimension": 3,
                    "baseUrl": "https://embedding.example/v1",
                    "apiKeyEnv": "EMBEDDING_V1_KEY",
                }
            }
        ),
    )
    monkeypatch.setenv("PROJECT_MEMORY_HEARTBEAT_SECONDS", "10")
    monkeypatch.setenv("PROJECT_MEMORY_LEASE_SECONDS", "30")

    settings = Settings()

    assert settings.database_url.endswith("/memory")
    assert settings.platform_internal_base_url == "http://backend:3002"
    assert settings.embedding_registry().require(1).dimension == 3
    assert settings.heartbeat_seconds == 10


def test_runtime_settings_reject_heartbeat_not_shorter_than_lease() -> None:
    with pytest.raises(ValidationError, match="heartbeat"):
        Settings(lease_seconds=20, heartbeat_seconds=20)


def test_retry_delay_accepts_runtime_bounds() -> None:
    assert retry_delay_seconds(1, initial_seconds=3, maximum_seconds=20) == 3
    assert retry_delay_seconds(4, initial_seconds=3, maximum_seconds=20) == 20


def test_runtime_settings_reject_contract_limit_drift() -> None:
    with pytest.raises(ValidationError, match="contract limits"):
        Settings(source_max_items=100)


def test_worker_requires_separate_curator_credentials(monkeypatch) -> None:
    monkeypatch.setenv(
        "PROJECT_MEMORY_EMBEDDING_V1_API_KEY", "embedding-secret"
    )
    settings = Settings(
        database_url="postgresql://memory@postgres/memory",
        service_token="service-secret",
        curator_provider="openai-compatible",
        curator_model="gpt-4.1-mini",
        curator_base_url="https://curator.example/v1",
        curator_api_key="",
    )

    with pytest.raises(ValueError, match="curator API key"):
        settings.require_worker_runtime()


def test_api_readiness_does_not_require_worker_only_dependencies(
    monkeypatch,
) -> None:
    monkeypatch.setenv("EMBEDDING_V1_KEY", "embedding-secret")
    settings = Settings(
        database_url="postgresql://memory@postgres/memory",
        service_token="service-secret",
        platform_internal_base_url="not-an-api-dependency",
        curator_api_key="",
        embedding_providers_json=json.dumps(
            {
                "1": {
                    "provider": "openai-compatible",
                    "model": "embedding-v1",
                    "dimension": 3,
                    "baseUrl": "https://embedding.example/v1",
                    "apiKeyEnv": "EMBEDDING_V1_KEY",
                }
            }
        ),
    )

    ConfigurationReadiness(settings).check()
    DependencyReadiness(settings).check()


def test_new_project_generation_must_exist_in_registry(monkeypatch) -> None:
    monkeypatch.setenv("EMBEDDING_V2_KEY", "embedding-secret")
    registry = json.dumps(
        {
            "2": {
                "provider": "openai-compatible",
                "model": "embedding-v2",
                "dimension": 3,
                "baseUrl": "https://embedding.example/v1",
                "apiKeyEnv": "EMBEDDING_V2_KEY",
            }
        }
    )
    configured = Settings(
        database_url="postgresql://memory@postgres/memory",
        service_token="service-secret",
        new_project_embedding_generation=2,
        embedding_providers_json=registry,
        retrieval_mode="hybrid",
    )
    missing = configured.model_copy(
        update={
            "new_project_embedding_generation": 1,
            "retrieval_mode": "hybrid",
        }
    )

    assert configured.require_api_runtime() is configured
    with pytest.raises(ValueError, match="new Project embedding generation"):
        missing.require_api_runtime()


def test_new_project_generation_must_be_positive() -> None:
    with pytest.raises(ValidationError):
        Settings(new_project_embedding_generation=0)
