from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4
import warnings

import pytest

from shrimpcrab.memory.curation.embedding import (
    DeterministicEmbeddingProvider,
    EmbeddingDimensionMismatch,
    EmbeddingModelMismatch,
    OpenAICompatibleEmbeddingProvider,
)
from shrimpcrab.memory.curation.evidence import sha256_text
from shrimpcrab.memory.curation.extractor import (
    ExtractedMemoryCandidate,
    ExtractionProviderError,
    ExtractionSchemaError,
)
from shrimpcrab.memory.curation.langmem_adapter import LangMemCandidateExtractor
from shrimpcrab.memory.curation.source_client import (
    SourceContent,
    SourceHashMismatch,
)


class SequenceBackend:
    def __init__(self, *responses: object) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, object]] = []

    async def extract(
        self,
        sources: list[dict[str, object]],
        *,
        repair: dict[str, object] | None = None,
    ) -> object:
        self.calls.append({"sources": sources, "repair": repair})
        response = self._responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def source_content(
    *,
    source_id: str | None = None,
    content: str = "The selected database is PostgreSQL with pgvector.",
    authority_rank: int = 80,
) -> SourceContent:
    return SourceContent(
        source_id=source_id or str(uuid4()),
        content=content,
        content_hash=sha256_text(content),
        source_type="project_document",
        logical_path="docs/architecture.md",
        authority_rank=authority_rank,
        observed_at=datetime(2026, 7, 26, tzinfo=UTC),
    )


def candidate_payload(source_id: str, **overrides: Any) -> dict[str, object]:
    payload: dict[str, object] = {
        "type": "semantic",
        "topic_key": "architecture.database.engine",
        "normalized_content": "The database is PostgreSQL.",
        "structured_value": {"engine": "postgresql"},
        "source_id": source_id,
        "evidence_quote": "selected database is PostgreSQL",
        "confidence": 0.94,
        "temporal_scope": "current",
        "proposed_operation": "INSERT",
    }
    payload.update(overrides)
    return payload


@pytest.mark.anyio
async def test_extractor_returns_grounded_candidate_with_source_authority() -> None:
    source = source_content(authority_rank=80)
    backend = SequenceBackend([candidate_payload(source.source_id)])

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert len(result) == 1
    assert result[0].topic_key == "architecture.database.engine"
    assert result[0].content == "The database is PostgreSQL."
    assert result[0].authority_rank == 80
    assert result[0].source_ids == (UUID(source.source_id),)
    assert backend.calls[0]["repair"] is None


@pytest.mark.anyio
async def test_extractor_ignores_model_supplied_authority() -> None:
    source = source_content(authority_rank=40)
    backend = SequenceBackend(
        [candidate_payload(source.source_id, authority_rank=100)]
    )

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert result[0].authority_rank == 40


@pytest.mark.anyio
async def test_extractor_unwraps_real_langmem_result_contract() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        from langmem.knowledge.extraction import ExtractedMemory

    source = source_content()
    extracted = ExtractedMemoryCandidate.model_validate(
        candidate_payload(source.source_id)
    )
    backend = SequenceBackend([ExtractedMemory("generated-id", extracted)])

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert len(result) == 1
    assert result[0].topic_key == "architecture.database.engine"


def test_langmem_factory_is_configured_as_insertion_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        import langmem

    captured: dict[str, object] = {}

    def fake_create_memory_manager(
        model: str,
        **options: object,
    ) -> object:
        captured.update({"model": model, **options})
        return object()

    monkeypatch.setattr(langmem, "create_memory_manager", fake_create_memory_manager)

    LangMemCandidateExtractor("provider:curator-v1")

    assert captured["model"] == "provider:curator-v1"
    assert captured["schemas"] == [ExtractedMemoryCandidate]
    assert captured["enable_inserts"] is True
    assert captured["enable_updates"] is False
    assert captured["enable_deletes"] is False


@pytest.mark.anyio
@pytest.mark.parametrize(
    "changes",
    [
        {"evidence_quote": ""},
        {"evidence_quote": "database is MySQL"},
        {"source_id": "not-in-manifest"},
    ],
)
async def test_extractor_rejects_ungrounded_output_without_repair(
    changes: dict[str, object],
) -> None:
    source = source_content()
    payload = candidate_payload(source.source_id)
    payload.update(changes)
    backend = SequenceBackend([payload])

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert result == []
    assert len(backend.calls) == 1


@pytest.mark.anyio
async def test_extractor_repairs_schema_failure_only_once() -> None:
    source = source_content()
    backend = SequenceBackend(
        [candidate_payload(source.source_id, confidence="not-a-number")],
        [candidate_payload(source.source_id)],
    )

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert len(result) == 1
    assert len(backend.calls) == 2
    repair = backend.calls[1]["repair"]
    assert isinstance(repair, dict)
    assert repair["attempt"] == 1


@pytest.mark.anyio
async def test_extractor_classifies_schema_failure_after_one_repair() -> None:
    source = source_content()
    invalid = candidate_payload(source.source_id, confidence="not-a-number")
    backend = SequenceBackend([invalid], [invalid])

    with pytest.raises(ExtractionSchemaError) as error:
        await LangMemCandidateExtractor(backend).extract([source])

    assert error.value.code == "extraction_schema_error"
    assert error.value.retryable is True
    assert len(backend.calls) == 2


@pytest.mark.anyio
@pytest.mark.parametrize("invalid_content", ["invalid", object()])
async def test_extractor_uses_json_safe_diagnostics_and_classifies_bad_repair(
    invalid_content: object,
) -> None:
    class InvalidWrapper:
        def __init__(self, content: object) -> None:
            self.content = content

        def __repr__(self) -> str:
            raise AssertionError("repair diagnostics must not call repr")

    class JsonCheckingBackend(SequenceBackend):
        async def extract(
            self,
            sources: list[dict[str, object]],
            *,
            repair: dict[str, object] | None = None,
        ) -> object:
            if repair is not None:
                import json

                encoded = json.dumps(repair).encode("utf-8")
                assert len(encoded) <= 16_384
            return await super().extract(sources, repair=repair)

    source = source_content()
    invalid = InvalidWrapper(invalid_content)
    backend = JsonCheckingBackend([invalid], [invalid])

    with pytest.raises(ExtractionSchemaError):
        await LangMemCandidateExtractor(backend).extract([source])

    assert len(backend.calls) == 2


@pytest.mark.anyio
async def test_extractor_truncates_oversized_repair_diagnostics() -> None:
    source = source_content()
    invalid = candidate_payload(
        source.source_id,
        confidence="invalid",
        normalized_content="x" * 1_000_000,
    )
    backend = SequenceBackend([invalid], [candidate_payload(source.source_id)])

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert len(result) == 1
    repair = backend.calls[1]["repair"]
    assert isinstance(repair, dict)
    import json

    encoded = json.dumps(repair).encode("utf-8")
    assert len(encoded) <= 16_384
    assert b"x" * 4097 not in encoded


@pytest.mark.anyio
async def test_extractor_deduplicates_valid_candidate_repeated_by_repair() -> None:
    source = source_content()
    first = candidate_payload(source.source_id)
    invalid = candidate_payload(source.source_id, confidence="invalid")
    distinct = candidate_payload(
        source.source_id,
        topic_key="architecture.database.extension",
        normalized_content="The vector extension is pgvector.",
        evidence_quote="PostgreSQL with pgvector",
    )
    backend = SequenceBackend(
        [first, invalid],
        [first, distinct],
    )

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert [candidate.topic_key for candidate in result] == [
        "architecture.database.engine",
        "architecture.database.extension",
    ]


@pytest.mark.anyio
async def test_extractor_identity_preserves_long_structured_value_tail() -> None:
    source = source_content()
    common = "x" * 1_024
    first = candidate_payload(
        source.source_id,
        structured_value={"value": f"{common}a"},
    )
    second = candidate_payload(
        source.source_id,
        structured_value={"value": f"{common}b"},
    )
    invalid = candidate_payload(source.source_id, confidence="invalid")
    backend = SequenceBackend(
        [first, invalid],
        [first, second],
    )

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert [candidate.structured_value["value"][-1] for candidate in result] == [
        "a",
        "b",
    ]


@pytest.mark.anyio
async def test_extractor_identity_preserves_mapping_items_after_sixteenth() -> None:
    source = source_content()
    first_value = {f"key_{index:02d}": index for index in range(16)}
    first_value["key_16"] = "first"
    second_value = dict(first_value)
    second_value["key_16"] = "second"
    first = candidate_payload(
        source.source_id,
        structured_value=first_value,
    )
    second = candidate_payload(
        source.source_id,
        structured_value=second_value,
    )
    invalid = candidate_payload(source.source_id, confidence="invalid")
    backend = SequenceBackend(
        [first, invalid],
        [first, second],
    )

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert [candidate.structured_value["key_16"] for candidate in result] == [
        "first",
        "second",
    ]


@pytest.mark.anyio
async def test_extractor_normalizes_topic_key_before_returning_candidate() -> None:
    source = source_content()
    backend = SequenceBackend(
        [
            candidate_payload(
                source.source_id,
                topic_key=" Architecture / Database Engine ",
            )
        ]
    )

    result = await LangMemCandidateExtractor(backend).extract([source])

    assert result[0].topic_key == "architecture.database.engine"


@pytest.mark.anyio
async def test_extractor_rejects_corrupted_source_before_model_call() -> None:
    source = source_content()
    corrupted = source.model_copy(
        update={"content_hash": "sha256:" + ("c" * 64)}
    )
    backend = SequenceBackend([])

    with pytest.raises(SourceHashMismatch) as error:
        await LangMemCandidateExtractor(backend).extract([corrupted])

    assert error.value.code == "source_hash_mismatch"
    assert error.value.retryable is False
    assert backend.calls == []


@pytest.mark.anyio
async def test_extractor_classifies_backend_failure_as_retryable() -> None:
    source = source_content()
    backend = SequenceBackend(RuntimeError("provider unavailable"))

    with pytest.raises(ExtractionProviderError) as error:
        await LangMemCandidateExtractor(backend).extract([source])

    assert error.value.code == "extraction_provider_error"
    assert error.value.retryable is True
    assert "provider unavailable" not in str(error.value)


@pytest.mark.anyio
async def test_embedding_dimension_is_enforced() -> None:
    class FakeTransport:
        async def post_json(
            self,
            url: str,
            *,
            headers: dict[str, str],
            payload: dict[str, object],
        ) -> object:
            return {
                "model": "test-embedding",
                "data": [
                    {"index": 0, "embedding": [0.1, 0.2]},
                ]
            }

    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://embeddings.example/v1",
        api_key="test-embedding-token",
        model="test-embedding",
        dimension=3,
        transport=FakeTransport(),
    )

    with pytest.raises(EmbeddingDimensionMismatch) as error:
        await provider.embed_texts(["database decision"])

    assert error.value.code == "embedding_dimension_mismatch"
    assert error.value.retryable is False


@pytest.mark.anyio
async def test_embedding_adapter_sends_versioned_model_and_dimension() -> None:
    class RecordingTransport:
        def __init__(self) -> None:
            self.request: dict[str, object] | None = None

        async def post_json(
            self,
            url: str,
            *,
            headers: dict[str, str],
            payload: dict[str, object],
        ) -> object:
            self.request = {
                "url": url,
                "headers": headers,
                "payload": payload,
            }
            return {
                "model": "text-embedding-v3",
                "data": [
                    {"index": 1, "embedding": [0.3, 0.4, 0.5]},
                    {"index": 0, "embedding": [0.0, 0.1, 0.2]},
                ]
            }

    transport = RecordingTransport()
    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://embeddings.example/v1/",
        api_key="secret-token",
        model="text-embedding-v3",
        dimension=3,
        generation=7,
        transport=transport,
    )

    vectors = await provider.embed_texts(["first", "second"])

    assert vectors == [[0.0, 0.1, 0.2], [0.3, 0.4, 0.5]]
    assert provider.model == "text-embedding-v3"
    assert provider.dimension == 3
    assert provider.generation == 7
    assert transport.request == {
        "url": "https://embeddings.example/v1/embeddings",
        "headers": {
            "Authorization": "Bearer secret-token",
            "Content-Type": "application/json",
        },
        "payload": {
            "model": "text-embedding-v3",
            "dimensions": 3,
            "input": ["first", "second"],
        },
    }


@pytest.mark.anyio
async def test_deterministic_fake_embedding_is_repeatable_and_dimensioned() -> None:
    provider = DeterministicEmbeddingProvider(
        model="fake-v1",
        dimension=4,
        generation=2,
    )

    first = await provider.embed_texts(["same text", "other text"])
    second = await provider.embed_texts(["same text"])

    assert first[0] == second[0]
    assert first[0] != first[1]
    assert all(len(vector) == 4 for vector in first)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "response",
    [
        {},
        {"data": [{"index": 0, "embedding": [0.1, 0.2, 0.3]}]},
        {
            "model": "text-embedding-v2",
            "data": [{"index": 0, "embedding": [0.1, 0.2, 0.3]}],
        },
    ],
)
async def test_embedding_rejects_missing_or_mismatched_model_version(
    response: dict[str, object],
) -> None:
    class FakeTransport:
        async def post_json(
            self,
            url: str,
            *,
            headers: dict[str, str],
            payload: dict[str, object],
        ) -> object:
            return response

    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://embeddings.example/v1",
        api_key="test-token",
        model="text-embedding-v3",
        dimension=3,
        generation=7,
        transport=FakeTransport(),
    )

    with pytest.raises(EmbeddingModelMismatch) as error:
        await provider.embed_texts(["database decision"])

    assert error.value.code == "embedding_model_mismatch"
    assert error.value.retryable is False
