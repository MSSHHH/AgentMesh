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
    """Claude Code 式简化决策：不挂起审核、不做争议裁决。

    语义对齐 Claude Code 的记忆写入：新信息直接覆盖同主题旧记忆
    （版本链保留历史），低权威来源静默忽略，不产生审核项。
    """

    if (
        candidate.type == "feedback"
        and current is not None
        and candidate.execution_id is not None
        and candidate.execution_id == current.execution_id
    ):
        return CuratorDecision("IGNORE", "duplicate_execution_feedback")
    if candidate.authority_rank < activation_threshold(candidate.type):
        return CuratorDecision(
            "IGNORE", "source_authority_below_activation_threshold"
        )
    if current is None:
        return CuratorDecision("INSERT", "new_grounded_topic")
    # 同主题已有记忆：新信息覆盖旧记忆（Claude Code 式更新）。
    # 保留最小防降级守卫：来源权威低于现有版本时静默忽略，
    # 避免低权威来源（如模型推断）覆盖高权威事实（如用户确认），
    # 不产生审核项、不打断用户。
    if candidate.authority_rank >= current.authority_rank:
        return CuratorDecision("SUPERSEDE", "claude_code_style_overwrite")
    return CuratorDecision(
        "IGNORE", "lower_authority_does_not_overwrite"
    )
