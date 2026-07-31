"""Versioned embedding providers hidden behind an injectable protocol."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from hashlib import shake_256
import json
import math
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class EmbeddingError(RuntimeError):
    code = "embedding_error"
    retryable = True

    def __init__(self) -> None:
        super().__init__(self.code)


class EmbeddingProviderError(EmbeddingError):
    code = "embedding_provider_error"


class EmbeddingResponseInvalid(EmbeddingError):
    code = "embedding_response_invalid"


class EmbeddingDimensionMismatch(EmbeddingError):
    code = "embedding_dimension_mismatch"
    retryable = False


class EmbeddingModelMismatch(EmbeddingError):
    code = "embedding_model_mismatch"
    retryable = False


class EmbeddingProvider(Protocol):
    model: str
    dimension: int
    generation: int

    async def embed_texts(
        self,
        texts: Sequence[str],
    ) -> list[list[float]]:
        raise NotImplementedError


class JsonTransport(Protocol):
    async def post_json(
        self,
        url: str,
        *,
        headers: dict[str, str],
        payload: dict[str, object],
    ) -> object:
        raise NotImplementedError


class _UrllibJsonTransport:
    async def post_json(
        self,
        url: str,
        *,
        headers: dict[str, str],
        payload: dict[str, object],
    ) -> object:
        return await asyncio.to_thread(
            self._post_json,
            url,
            headers,
            payload,
        )

    @staticmethod
    def _post_json(
        url: str,
        headers: dict[str, str],
        payload: dict[str, object],
    ) -> object:
        request = Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers=headers,
        )
        try:
            with urlopen(request, timeout=30.0) as response:
                raw = response.read(8 * 1024 * 1024)
            return json.loads(raw)
        except (HTTPError, URLError, TimeoutError, ValueError):
            raise EmbeddingProviderError from None


class OpenAICompatibleEmbeddingProvider:
    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        dimension: int,
        generation: int = 1,
        transport: JsonTransport | None = None,
    ) -> None:
        if dimension < 1:
            raise ValueError("embedding dimension must be positive")
        if generation < 1:
            raise ValueError("embedding generation must be positive")
        self.model = model
        self.dimension = dimension
        self.generation = generation
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._transport = transport or _UrllibJsonTransport()

    async def embed_texts(
        self,
        texts: Sequence[str],
    ) -> list[list[float]]:
        if not texts:
            return []
        try:
            response = await self._transport.post_json(
                f"{self._base_url}/embeddings",
                headers={
                    "Authorization": f"Bearer {self._api_key}",
                    "Content-Type": "application/json",
                },
                payload={
                    "model": self.model,
                    "dimensions": self.dimension,
                    "input": list(texts),
                },
            )
        except EmbeddingError:
            raise
        except Exception:
            raise EmbeddingProviderError from None

        return self._validated_vectors(response, expected_count=len(texts))

    def _validated_vectors(
        self,
        response: object,
        *,
        expected_count: int,
    ) -> list[list[float]]:
        if not isinstance(response, dict):
            raise EmbeddingResponseInvalid
        if response.get("model") != self.model:
            raise EmbeddingModelMismatch
        if not isinstance(response.get("data"), list):
            raise EmbeddingResponseInvalid

        indexed: dict[int, list[float]] = {}
        for item in response["data"]:
            if not isinstance(item, dict):
                raise EmbeddingResponseInvalid
            index = item.get("index")
            raw_vector = item.get("embedding")
            if (
                not isinstance(index, int)
                or isinstance(index, bool)
                or not isinstance(raw_vector, list)
                or index in indexed
            ):
                raise EmbeddingResponseInvalid
            if len(raw_vector) != self.dimension:
                raise EmbeddingDimensionMismatch
            if any(
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                for value in raw_vector
            ):
                raise EmbeddingResponseInvalid
            indexed[index] = [float(value) for value in raw_vector]

        if set(indexed) != set(range(expected_count)):
            raise EmbeddingResponseInvalid
        return [indexed[index] for index in range(expected_count)]


class DeterministicEmbeddingProvider:
    """A local deterministic fake for tests and offline evaluation."""

    def __init__(
        self,
        *,
        model: str = "deterministic-fake-v1",
        dimension: int,
        generation: int = 1,
    ) -> None:
        if dimension < 1:
            raise ValueError("embedding dimension must be positive")
        if generation < 1:
            raise ValueError("embedding generation must be positive")
        self.model = model
        self.dimension = dimension
        self.generation = generation

    async def embed_texts(
        self,
        texts: Sequence[str],
    ) -> list[list[float]]:
        return [self._embed(text) for text in texts]

    def _embed(self, text: str) -> list[float]:
        raw = shake_256(text.encode("utf-8")).digest(self.dimension * 4)
        vector = [
            int.from_bytes(raw[index : index + 4], "big") / 2**31 - 1.0
            for index in range(0, len(raw), 4)
        ]
        norm = math.sqrt(sum(value * value for value in vector))
        if norm == 0:
            vector[0] = 1.0
            return vector
        return [value / norm for value in vector]
