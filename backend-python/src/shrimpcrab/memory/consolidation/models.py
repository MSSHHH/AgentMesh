"""Data contracts shared by the auto-dream phases."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from shrimpcrab.memory.contracts import MemoryType


@dataclass(frozen=True, slots=True)
class MemorySnapshot:
    """One active memory as seen by the orient phase."""

    memory_id: str
    version_id: str
    type: MemoryType
    topic_key: str
    description: str
    content: str
    importance: float
    confidence: float
    authority_rank: int
    valid_from: datetime
    status: str
    source_count: int
    execution_id: str | None = None


@dataclass(frozen=True, slots=True)
class DriftSignal:
    """A gather-phase signal that a memory may need consolidation."""

    version_id: str
    kind: Literal[
        "old", "disputed", "low_confidence", "low_importance", "feedback_cluster"
    ]
    detail: str


ConsolidationOp = Literal[
    "merge", "supersede", "archive", "update_description"
]


@dataclass(frozen=True, slots=True)
class ConsolidationOperation:
    op: ConsolidationOp
    reason: str
    version_id: str | None = None
    keep_version_id: str | None = None
    absorb_version_ids: tuple[str, ...] = ()
    content: str = ""
    description: str = ""
    new_version_id: str | None = None


@dataclass(frozen=True, slots=True)
class EmbeddingInput:
    generation: int
    model: str
    dimension: int
    vector: tuple[float, ...]


@dataclass(frozen=True, slots=True)
class ConsolidationPlan:
    operations: tuple[ConsolidationOperation, ...] = ()
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ConsolidationResult:
    project_revision: int
    applied: int
    skipped: int
    summary: dict[str, Any]
