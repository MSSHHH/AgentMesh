"""Generation-aware embedding provider routing without inline credentials."""

from __future__ import annotations

from collections.abc import Mapping
import json
import re
from typing import Any
from urllib.parse import urlsplit

from shrimpcrab.memory.curation.embedding import (
    EmbeddingProvider,
    OpenAICompatibleEmbeddingProvider,
)


_ENV_NAME = re.compile(r"^[A-Z][A-Z0-9_]{0,127}$")
_ENTRY_KEYS = {
    "provider",
    "model",
    "dimension",
    "baseUrl",
    "apiKeyEnv",
}


class EmbeddingGenerationUnavailable(RuntimeError):
    code = "embedding_generation_unavailable"
    retryable = False

    def __init__(self, generation: int) -> None:
        self.generation = generation
        super().__init__(self.code)


class EmbeddingProviderRegistry:
    def __init__(
        self, providers: Mapping[int, EmbeddingProvider]
    ) -> None:
        normalized: dict[int, EmbeddingProvider] = {}
        for generation, provider in providers.items():
            if (
                not isinstance(generation, int)
                or isinstance(generation, bool)
                or generation < 1
                or getattr(provider, "generation", None) != generation
            ):
                raise ValueError("embedding provider generation is invalid")
            normalized[generation] = provider
        self._providers = normalized

    @classmethod
    def empty(cls) -> "EmbeddingProviderRegistry":
        """A registry with no providers; recall degrades to lexical-only."""

        registry = object.__new__(cls)
        registry._providers = {}
        return registry

    @classmethod
    def single(
        cls, provider: EmbeddingProvider
    ) -> "EmbeddingProviderRegistry":
        return cls({provider.generation: provider})

    @classmethod
    def from_json(
        cls,
        raw: str,
        *,
        environ: Mapping[str, str],
    ) -> "EmbeddingProviderRegistry":
        try:
            document: Any = json.loads(raw)
        except (TypeError, ValueError):
            raise ValueError("embedding provider registry must be JSON") from None
        if not isinstance(document, dict) or not document:
            raise ValueError("embedding provider registry must be an object")
        providers: dict[int, EmbeddingProvider] = {}
        for raw_generation, raw_entry in document.items():
            if (
                not isinstance(raw_generation, str)
                or not raw_generation.isdigit()
                or not isinstance(raw_entry, dict)
                or set(raw_entry) != _ENTRY_KEYS
            ):
                raise ValueError("embedding provider registry entry is invalid")
            generation = int(raw_generation)
            provider = raw_entry["provider"]
            model = raw_entry["model"]
            dimension = raw_entry["dimension"]
            base_url = raw_entry["baseUrl"]
            key_env = raw_entry["apiKeyEnv"]
            try:
                parsed_url = urlsplit(base_url)
                parsed_url.port
            except (TypeError, ValueError):
                raise ValueError(
                    "embedding provider registry entry is invalid"
                ) from None
            if (
                provider != "openai-compatible"
                or not isinstance(model, str)
                or not model.strip()
                or not isinstance(dimension, int)
                or isinstance(dimension, bool)
                or not 1 <= dimension <= 4_000
                or not isinstance(base_url, str)
                or parsed_url.scheme not in {"http", "https"}
                or not parsed_url.hostname
                or parsed_url.username is not None
                or parsed_url.password is not None
                or bool(parsed_url.query)
                or bool(parsed_url.fragment)
                or not isinstance(key_env, str)
                or not _ENV_NAME.fullmatch(key_env)
                or key_env.startswith("PROJECT_MEMORY_CURATOR_")
                or not environ.get(key_env, "").strip()
            ):
                raise ValueError("embedding provider registry entry is invalid")
            providers[generation] = OpenAICompatibleEmbeddingProvider(
                base_url=base_url,
                api_key=environ[key_env],
                model=model,
                dimension=dimension,
                generation=generation,
            )
        return cls(providers)

    @property
    def default_generation(self) -> int:
        return min(self._providers)

    @property
    def generations(self) -> tuple[int, ...]:
        return tuple(sorted(self._providers))

    def require(self, generation: int) -> EmbeddingProvider:
        try:
            return self._providers[generation]
        except KeyError:
            raise EmbeddingGenerationUnavailable(generation) from None

    def __bool__(self) -> bool:
        return bool(self._providers)

    def safe_summary(self) -> str:
        return json.dumps(
            {
                str(generation): {
                    "model": getattr(provider, "model", "invalid"),
                    "dimension": getattr(provider, "dimension", "invalid"),
                }
                for generation, provider in sorted(self._providers.items())
            },
            sort_keys=True,
            separators=(",", ":"),
        )
