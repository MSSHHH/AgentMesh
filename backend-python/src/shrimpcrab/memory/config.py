"""Configuration shared by the Project Memory service."""

import os
from collections.abc import Mapping

from pydantic import AliasChoices, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

SERVICE_NAME = "project-memory"
API_VERSION = "1.0.0"


class Settings(BaseSettings):
    """Environment-backed service settings."""

    model_config = SettingsConfigDict(
        env_prefix="PROJECT_MEMORY_",
        populate_by_name=True,
        extra="ignore",
    )

    database_url: str = ""
    service_token: str = ""
    platform_internal_base_url: str = Field(
        default="http://backend:3002",
        validation_alias=AliasChoices(
            "PLATFORM_INTERNAL_BASE_URL",
            "PROJECT_MEMORY_PLATFORM_INTERNAL_BASE_URL",
        ),
    )
    curator_provider: str = "openai-compatible"
    curator_model: str = "gpt-4.1-mini"
    curator_base_url: str = "https://api.openai.com/v1"
    curator_api_key: str = ""
    curator_version: str = "curator-v1"
    embedding_base_url: str = "https://api.openai.com/v1"
    embedding_api_key: str = ""
    embedding_model: str = "text-embedding-3-small"
    embedding_dimension: int = Field(default=1536, ge=1, le=4_000)
    embedding_generation: int = Field(default=1, ge=1)
    new_project_embedding_generation: int = Field(default=1, ge=1)
    embedding_providers_json: str = (
        '{"1":{"provider":"openai-compatible",'
        '"model":"text-embedding-3-small","dimension":1536,'
        '"baseUrl":"https://api.openai.com/v1",'
        '"apiKeyEnv":"PROJECT_MEMORY_EMBEDDING_V1_API_KEY"}}'
    )
    lease_seconds: int = Field(default=60, ge=1, le=3_600)
    heartbeat_seconds: int = Field(default=20, ge=1, le=3_600)
    max_attempts: int = Field(default=5, ge=1, le=100)
    retry_initial_seconds: int = Field(default=5, ge=1, le=300)
    retry_max_seconds: int = Field(default=300, ge=1, le=3_600)
    worker_poll_seconds: float = Field(default=1.0, gt=0, le=60)
    worker_metrics_port: int = Field(default=8_011, ge=1, le=65_535)
    worker_shutdown_grace_seconds: float = Field(
        default=25.0, gt=0, le=300
    )
    search_timeout_seconds: float = Field(default=0.75, gt=0, le=30)
    source_max_items: int = Field(default=200, ge=1, le=200)
    source_max_item_bytes: int = Field(
        default=1_048_576, ge=1, le=1_048_576
    )
    source_max_total_bytes: int = Field(
        default=10_485_760, ge=1, le=10_485_760
    )
    memory_max_tokens: int = Field(default=4_000, ge=1)
    memory_input_fraction: float = Field(default=0.20, gt=0, le=1)
    procedural_token_fraction: float = Field(default=0.25, ge=0, le=1)
    semantic_token_fraction: float = Field(default=0.55, ge=0, le=1)
    episodic_token_fraction: float = Field(default=0.20, ge=0, le=1)

    @model_validator(mode="after")
    def validate_runtime_relationships(self) -> "Settings":
        if self.heartbeat_seconds >= self.lease_seconds:
            raise ValueError("heartbeat must be shorter than lease")
        if self.retry_initial_seconds > self.retry_max_seconds:
            raise ValueError("initial retry must not exceed retry maximum")
        if not math_isclose(
            self.procedural_token_fraction
            + self.semantic_token_fraction
            + self.episodic_token_fraction,
            1.0,
        ):
            raise ValueError("memory token fractions must sum to one")
        contract_limits = (
            self.source_max_items == 200
            and self.source_max_item_bytes == 1_048_576
            and self.source_max_total_bytes == 10_485_760
            and self.memory_max_tokens == 4_000
            and math_isclose(self.memory_input_fraction, 0.20)
            and math_isclose(self.procedural_token_fraction, 0.25)
            and math_isclose(self.semantic_token_fraction, 0.55)
            and math_isclose(self.episodic_token_fraction, 0.20)
        )
        if not contract_limits:
            raise ValueError(
                "source and token contract limits require a versioned release"
            )
        return self

    def embedding_registry(
        self, environ: Mapping[str, str] | None = None
    ):
        from shrimpcrab.memory.embedding_registry import (
            EmbeddingProviderRegistry,
        )

        return EmbeddingProviderRegistry.from_json(
            self.embedding_providers_json,
            environ=os.environ if environ is None else environ,
        )

    def require_api_runtime(self) -> "Settings":
        from shrimpcrab.memory.embedding_registry import (
            EmbeddingGenerationUnavailable,
        )

        required = {
            "database URL": self.database_url,
            "service token": self.service_token,
        }
        missing = [name for name, value in required.items() if not value.strip()]
        if missing:
            raise ValueError(
                "missing Project Memory runtime configuration: "
                + ", ".join(missing)
            )
        registry = self.embedding_registry()
        try:
            registry.require(self.new_project_embedding_generation)
        except EmbeddingGenerationUnavailable:
            raise ValueError(
                "new Project embedding generation is not configured"
            ) from None
        return self

    def require_worker_runtime(self) -> "Settings":
        self.require_api_runtime()
        required = {
            "Platform internal base URL": self.platform_internal_base_url,
            "curator provider": self.curator_provider,
            "curator model": self.curator_model,
            "curator base URL": self.curator_base_url,
            "curator API key": self.curator_api_key,
        }
        missing = [name for name, value in required.items() if not value.strip()]
        if missing:
            raise ValueError(
                "missing Project Memory worker configuration: "
                + ", ".join(missing)
            )
        if self.curator_provider != "openai-compatible":
            raise ValueError("unsupported curator provider")
        if not self.curator_base_url.startswith(("http://", "https://")):
            raise ValueError("curator base URL is invalid")
        return self

    def require_runtime(self) -> "Settings":
        """Backward-compatible alias for worker-complete validation."""

        return self.require_worker_runtime()


def math_isclose(value: float, expected: float) -> bool:
    return abs(value - expected) <= 1e-9
