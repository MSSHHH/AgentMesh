from datetime import UTC, datetime

import pytest

from shrimpcrab.memory.repositories.search import SearchCandidate, SearchSource
from shrimpcrab.memory.retrieval.packing import (
    PackableMemory,
    TokenizerUnavailable,
    TokenizerRegistry,
    UnknownTokenizerProfile,
    build_packable_memory,
    pack_results,
    project_memory_budget,
)
from shrimpcrab.memory.retrieval.rerank import RankedCandidate
from shrimpcrab.memory.contracts import ScoreBreakdown


def memory(
    version_id: str,
    *,
    type: str,
    tokens: int,
    score: float = 0.8,
    topic: str | None = None,
) -> PackableMemory:
    return PackableMemory(
        memory_id=f"memory-{version_id}",
        version_id=version_id,
        type=type,
        topic_key=topic or f"topic-{version_id}",
        score=score,
        token_count=tokens,
        envelope=f"complete-envelope-{version_id}",
    )


def test_current_task_budget_is_not_consumed_by_memory() -> None:
    packed = pack_results(
        user=[memory("u", type="user", tokens=100)],
        project=[memory("p", type="project", tokens=400)],
        reference=[memory("r", type="reference", tokens=150)],
        feedback=[memory("e", type="feedback", tokens=150)],
        max_tokens=1000,
    )

    assert packed.total_tokens <= 1000
    assert packed.by_type["user"] == 100
    assert packed.by_type["project"] == 400
    assert packed.by_type["reference"] == 150
    assert packed.by_type["feedback"] == 150
    assert all(item.token_count < 1000 for item in packed.items)


def test_budget_is_twenty_percent_of_input_capped_at_four_thousand() -> None:
    assert project_memory_budget(9_999) == 1_999
    assert project_memory_budget(100_000) == 4_000
    assert project_memory_budget(3) == 0


def test_unused_completed_quota_flows_to_another_type() -> None:
    packed = pack_results(
        user=[],
        project=[
            memory("s1", type="project", tokens=350),
            memory("s2", type="project", tokens=300),
        ],
        reference=[],
        feedback=[],
        max_tokens=1000,
    )

    assert [item.version_id for item in packed.items] == ["s1", "s2"]
    assert packed.by_type == {
        "user": 0,
        "project": 650,
        "reference": 0,
        "feedback": 0,
    }


def test_single_memory_over_forty_percent_is_skipped_not_truncated() -> None:
    packed = pack_results(
        user=[],
        project=[
            memory("oversized", type="project", tokens=401, score=1.0),
            memory("complete", type="project", tokens=200, score=0.9),
        ],
        reference=[],
        feedback=[],
        max_tokens=1000,
    )

    assert [item.version_id for item in packed.items] == ["complete"]
    assert packed.items[0].envelope == "complete-envelope-complete"


def test_packing_diversifies_topics_before_repeating_one() -> None:
    packed = pack_results(
        user=[],
        project=[
            memory("a1", type="project", tokens=200, score=1.0, topic="a"),
            memory("a2", type="project", tokens=200, score=0.9, topic="a"),
            memory("b1", type="project", tokens=200, score=0.8, topic="b"),
        ],
        reference=[],
        feedback=[],
        max_tokens=500,
    )

    assert [item.version_id for item in packed.items] == ["a1", "b1"]


class CharacterCounter:
    def count(self, text: str) -> int:
        return len(text)


def test_injection_count_covers_complete_content_and_evidence() -> None:
    candidate = SearchCandidate(
        memory_id="memory-complete",
        version_id="version-complete",
        type="project",
        description="database architecture",
        topic_key="architecture.database",
        content="完整的事实内容",
        importance=0.9,
        confidence=0.95,
        authority_rank=80,
        valid_from=datetime(2026, 7, 26, tzinfo=UTC),
        sources=(
            SearchSource(
                source_id="source-complete",
                source_type="project_document",
                logical_path="docs/architecture.md",
                content_hash="sha256:" + ("b" * 64),
                evidence_excerpt="完整的证据摘录，不允许被截断",
            ),
        ),
    )
    ranked = RankedCandidate(
        candidate=candidate,
        score=0.91,
        breakdown=ScoreBreakdown(
            fused_relevance=0.9,
            authority=0.8,
            importance=0.9,
            confidence=0.95,
            type_aware_recency=0.0,
        ),
    )

    packable = build_packable_memory(ranked, CharacterCounter())

    assert candidate.content in packable.envelope
    assert candidate.sources[0].evidence_excerpt in packable.envelope
    assert packable.token_count == len(packable.envelope)


class NamedEncoding:
    def __init__(self, multiplier: int) -> None:
        self.multiplier = multiplier

    def encode(self, text: str) -> list[int]:
        return list(range(len(text) * self.multiplier))


def test_tokenizer_registry_selects_configured_encoding_per_target_model() -> None:
    loaded: list[str] = []

    def load_encoding(name: str) -> NamedEncoding:
        loaded.append(name)
        return NamedEncoding(1 if name == "cl100k_base" else 2)

    registry = TokenizerRegistry(
        {
            "model-cl": "cl100k_base",
            "model-o": "o200k_base",
        },
        encoding_loader=load_encoding,
    )

    assert registry.counter_for("model-cl").count("中文") == 2
    assert registry.counter_for("model-o").count("中文") == 4
    assert loaded == ["cl100k_base", "o200k_base"]


def test_tokenizer_registry_rejects_unknown_target_model() -> None:
    registry = TokenizerRegistry(
        {"known-model": "cl100k_base"},
        encoding_loader=lambda name: NamedEncoding(1),
    )

    with pytest.raises(UnknownTokenizerProfile):
        registry.counter_for("unknown-model")


def test_tokenizer_registry_reports_configured_encoding_unavailable() -> None:
    def unavailable_encoding(name: str):
        raise OSError

    registry = TokenizerRegistry(
        {"known-model": "cl100k_base"},
        encoding_loader=unavailable_encoding,
    )

    with pytest.raises(TokenizerUnavailable):
        registry.counter_for("known-model")
