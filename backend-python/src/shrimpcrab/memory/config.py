"""Configuration shared by the Project Memory service."""

import os
from collections.abc import Mapping
from typing import Literal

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
    selector_enabled: bool = True
    selector_provider: str = "openai-compatible"
    selector_model: str = ""
    selector_base_url: str = ""
    selector_api_key: str = ""
    selector_timeout_seconds: float = Field(default=2.0, gt=0, le=30)
    selector_max_selected: int = Field(default=5, ge=1, le=20)
    retrieval_mode: Literal["hybrid", "lexical"] = "lexical"
    # 轻量 CC 式 auto dream：后台确定性去重整理（无 LLM 规划），默认开启。
    dream_enabled: bool = True
    dream_min_interval_hours: int = Field(default=24, ge=1, le=8_760)
    dream_min_executions: int = Field(default=5, ge=1, le=10_000)
    dream_drift_days: int = Field(default=30, ge=1, le=3_650)
    dream_batch_limit: int = Field(default=200, ge=1, le=2_000)
    dream_max_operations: int = Field(default=50, ge=1, le=500)
    dream_poll_seconds: float = Field(default=300.0, ge=1, le=3_600)
    dream_timeout_seconds: float = Field(default=60.0, ge=1, le=600)
    dream_model: str = ""
    dream_base_url: str = ""
    dream_api_key: str = ""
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
    user_token_fraction: float = Field(default=0.15, ge=0, le=1)
    project_token_fraction: float = Field(default=0.45, ge=0, le=1)
    reference_token_fraction: float = Field(default=0.20, ge=0, le=1)
    feedback_token_fraction: float = Field(default=0.20, ge=0, le=1)

    @model_validator(mode="after")
    def validate_runtime_relationships(self) -> "Settings":
        if self.heartbeat_seconds >= self.lease_seconds:
            raise ValueError("heartbeat must be shorter than lease")
        if self.retry_initial_seconds > self.retry_max_seconds:
            raise ValueError("initial retry must not exceed retry maximum")
        if not math_isclose(
            self.user_token_fraction
            + self.project_token_fraction
            + self.reference_token_fraction
            + self.feedback_token_fraction,
            1.0,
        ):
            raise ValueError("memory token fractions must sum to one")
        contract_limits = (
            self.source_max_items == 200
            and self.source_max_item_bytes == 1_048_576
            and self.source_max_total_bytes == 10_485_760
            and self.memory_max_tokens == 4_000
            and math_isclose(self.memory_input_fraction, 0.20)
            and math_isclose(self.user_token_fraction, 0.15)
            and math_isclose(self.project_token_fraction, 0.45)
            and math_isclose(self.reference_token_fraction, 0.20)
            and math_isclose(self.feedback_token_fraction, 0.20)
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

        try:
            return EmbeddingProviderRegistry.from_json(
                self.embedding_providers_json,
                environ=os.environ if environ is None else environ,
            )
        except ValueError:
            return EmbeddingProviderRegistry.empty()

    def require_api_runtime(self) -> "Settings":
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
        if self.retrieval_mode == "hybrid":
            self.require_embedding_generation()
        return self

    def require_embedding_generation(self) -> "Settings":
        from shrimpcrab.memory.embedding_registry import (
            EmbeddingGenerationUnavailable,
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

    def dream_runtime(self) -> tuple[str, str, str]:
        """Resolve the dream planner model settings (curator defaults)."""

        return (
            self.dream_model or self.curator_model,
            self.dream_base_url or self.curator_base_url,
            self.dream_api_key or self.curator_api_key,
        )

    def require_selector_runtime(self) -> "Settings":
        """Validate the optional LLM relevance-selector configuration."""

        if not self.selector_enabled:
            return self
        if self.selector_provider != "openai-compatible":
            raise ValueError("unsupported selector provider")
        model, base_url, api_key = self.selector_runtime()
        required = {
            "selector model": model,
            "selector base URL": base_url,
            "selector API key": api_key,
        }
        missing = [
            name for name, value in required.items() if not value.strip()
        ]
        if missing:
            raise ValueError(
                "missing Project Memory selector configuration: "
                + ", ".join(missing)
            )
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("selector base URL is invalid")
        return self

    def selector_runtime(self) -> tuple[str, str, str]:
        """Resolve selector model settings (curator defaults)."""

        return (
            self.selector_model or self.curator_model,
            self.selector_base_url or self.curator_base_url,
            self.selector_api_key or self.curator_api_key,
        )

    def require_runtime(self) -> "Settings":
        """Backward-compatible alias for worker-complete validation."""

        return self.require_worker_runtime()


def math_isclose(value: float, expected: float) -> bool:
    return abs(value - expected) <= 1e-9
