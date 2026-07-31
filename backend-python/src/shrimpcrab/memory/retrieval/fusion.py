"""Deterministic reciprocal-rank fusion across lexical and vector recall."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Sequence

from shrimpcrab.memory.repositories.search import SearchCandidate


@dataclass(frozen=True, slots=True)
class RecallHit:
    candidate: SearchCandidate
    rank: int
    retrieval_score: float

    def __post_init__(self) -> None:
        if self.rank < 1:
            raise ValueError("recall rank must be positive")

    @property
    def version_id(self) -> str:
        return self.candidate.version_id


@dataclass(frozen=True, slots=True)
class FusedCandidate:
    candidate: SearchCandidate
    fused_relevance: float
    lexical_rank: int | None
    vector_rank: int | None

    @property
    def version_id(self) -> str:
        return self.candidate.version_id


def reciprocal_rank_fusion(
    lexical: Sequence[RecallHit],
    vector: Sequence[RecallHit],
    *,
    k: int = 60,
) -> tuple[FusedCandidate, ...]:
    """Fuse each channel once per immutable version with stable ties."""

    if k < 1:
        raise ValueError("RRF k must be positive")
    lexical_by_version = _best_by_version(lexical)
    vector_by_version = _best_by_version(vector)
    candidates: dict[str, SearchCandidate] = {}
    raw_scores: dict[str, float] = {}
    for channel in (lexical_by_version, vector_by_version):
        for version_id, hit in channel.items():
            candidates.setdefault(version_id, hit.candidate)
            raw_scores[version_id] = raw_scores.get(version_id, 0.0) + (
                1.0 / (k + hit.rank)
            )
    if not raw_scores:
        return ()
    maximum = max(raw_scores.values())
    fused = [
        FusedCandidate(
            candidate=candidates[version_id],
            fused_relevance=raw_score / maximum,
            lexical_rank=(
                lexical_by_version[version_id].rank
                if version_id in lexical_by_version
                else None
            ),
            vector_rank=(
                vector_by_version[version_id].rank
                if version_id in vector_by_version
                else None
            ),
        )
        for version_id, raw_score in raw_scores.items()
    ]
    return tuple(
        sorted(
            fused,
            key=lambda item: (
                -item.fused_relevance,
                item.version_id,
            ),
        )
    )


def _best_by_version(
    hits: Iterable[RecallHit],
) -> dict[str, RecallHit]:
    best: dict[str, RecallHit] = {}
    for hit in hits:
        current = best.get(hit.version_id)
        if current is None or (
            hit.rank,
            -hit.retrieval_score,
        ) < (
            current.rank,
            -current.retrieval_score,
        ):
            best[hit.version_id] = hit
    return best
