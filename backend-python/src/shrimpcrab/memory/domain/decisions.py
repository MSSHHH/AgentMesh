"""Deterministic Curator decisions, independent of storage and models."""

from shrimpcrab.memory.domain.authority import activation_threshold
from shrimpcrab.memory.domain.models import (
    CuratorDecision,
    MemoryCandidate,
    MemoryRelation,
    MemoryVersion,
)


def decide_candidate(
    candidate: MemoryCandidate,
    current: MemoryVersion | None,
    relation: MemoryRelation = "none",
) -> CuratorDecision:
    if (
        candidate.type == "episodic"
        and current is not None
        and candidate.execution_id is not None
        and candidate.execution_id == current.execution_id
    ):
        return CuratorDecision("IGNORE", "duplicate_execution_episode")
    if candidate.authority_rank < activation_threshold(candidate.type):
        return CuratorDecision(
            "REVIEW", "source_authority_below_activation_threshold"
        )
    if current is None:
        return CuratorDecision("INSERT", "new_grounded_topic")
    if relation in {"equivalent", "supports"}:
        return CuratorDecision(
            "MERGE", "consistent_additional_evidence"
        )
    if candidate.authority_rank > current.authority_rank:
        return CuratorDecision(
            "SUPERSEDE", "higher_authority_contradiction"
        )
    if candidate.authority_rank == current.authority_rank:
        return CuratorDecision(
            "DISPUTE", "equal_authority_contradiction"
        )
    return CuratorDecision("REVIEW", "lower_authority_contradiction")
