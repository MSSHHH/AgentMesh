"""Versioned deterministic score policy for fused memory candidates."""

from __future__ import annotations

from dataclasses import dataclass

from shrimpcrab.memory.contracts import ScoreBreakdown
from shrimpcrab.memory.repositories.search import SearchCandidate


@dataclass(frozen=True, slots=True)
class RerankCandidate:
    candidate: SearchCandidate
    fused_relevance: float
    authority: float
    importance: float
    confidence: float
    type_aware_recency: float


@dataclass(frozen=True, slots=True)
class RankedCandidate:
    candidate: SearchCandidate
    score: float
    breakdown: ScoreBreakdown

    @property
    def version_id(self) -> str:
        return self.candidate.version_id


def rerank(candidate: RerankCandidate) -> RankedCandidate:
    """Apply the approved v1 weights without an LLM reranker."""

    components = (
        candidate.fused_relevance,
        candidate.authority,
        candidate.importance,
        candidate.confidence,
        candidate.type_aware_recency,
    )
    if any(value < 0.0 or value > 1.0 for value in components):
        raise ValueError("rerank components must be between 0 and 1")
    score = (
        0.45 * candidate.fused_relevance
        + 0.20 * candidate.authority
        + 0.15 * candidate.importance
        + 0.10 * candidate.confidence
        + 0.10 * candidate.type_aware_recency
    )
    return RankedCandidate(
        candidate=candidate.candidate,
        score=score,
        breakdown=ScoreBreakdown(
            fused_relevance=candidate.fused_relevance,
            authority=candidate.authority,
            importance=candidate.importance,
            confidence=candidate.confidence,
            type_aware_recency=candidate.type_aware_recency,
        ),
    )
