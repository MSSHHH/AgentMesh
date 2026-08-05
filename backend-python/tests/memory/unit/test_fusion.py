from datetime import UTC, datetime

import pytest

from shrimpcrab.memory.repositories.search import SearchCandidate, SearchSource
from shrimpcrab.memory.retrieval.fusion import (
    RecallHit,
    reciprocal_rank_fusion,
)
from shrimpcrab.memory.retrieval.rerank import RerankCandidate, rerank


def candidate(version_id: str) -> SearchCandidate:
    return SearchCandidate(
        memory_id=f"memory-{version_id}",
        version_id=version_id,
        type="feedback",
        description=f"description-{version_id}",
        topic_key=f"topic-{version_id}",
        content=f"content-{version_id}",
        importance=0.6,
        confidence=0.9,
        authority_rank=80,
        valid_from=datetime(2026, 7, 26, tzinfo=UTC),
        sources=(
            SearchSource(
                source_id=f"source-{version_id}",
                source_type="project_document",
                logical_path="docs/architecture.md",
                content_hash="sha256:" + ("a" * 64),
                evidence_excerpt="grounded evidence",
            ),
        ),
    )


def hit(version_id: str, rank: int) -> RecallHit:
    return RecallHit(
        candidate=candidate(version_id),
        rank=rank,
        retrieval_score=1.0 / rank,
    )


def test_rrf_merges_and_deduplicates_by_version() -> None:
    lexical = [hit("memv_a", 1), hit("memv_b", 2)]
    vector = [hit("memv_b", 1), hit("memv_c", 2)]

    fused = reciprocal_rank_fusion(lexical, vector, k=60)

    assert [item.version_id for item in fused] == [
        "memv_b",
        "memv_a",
        "memv_c",
    ]
    assert len({item.version_id for item in fused}) == len(fused)


def test_rrf_deduplicates_repeated_channel_hits_and_breaks_ties_stably() -> None:
    fused = reciprocal_rank_fusion(
        [hit("memv_b", 1), hit("memv_b", 2), hit("memv_a", 1)],
        [],
        k=60,
    )

    assert [item.version_id for item in fused] == ["memv_a", "memv_b"]
    assert fused[0].fused_relevance == fused[1].fused_relevance == 1.0


def test_deterministic_score_breakdown() -> None:
    result = rerank(
        RerankCandidate(
            candidate=candidate("memv_score"),
            fused_relevance=0.8,
            authority=0.8,
            importance=0.6,
            confidence=0.9,
            type_aware_recency=1.0,
        )
    )

    assert result.score == pytest.approx(0.80)
    assert result.breakdown.fused_relevance == 0.8
    assert result.breakdown.authority == 0.8


def test_rerank_rejects_out_of_range_components() -> None:
    with pytest.raises(ValueError, match="between 0 and 1"):
        rerank(
            RerankCandidate(
                candidate=candidate("memv_invalid"),
                fused_relevance=1.1,
                authority=0.8,
                importance=0.6,
                confidence=0.9,
                type_aware_recency=1.0,
            )
        )
