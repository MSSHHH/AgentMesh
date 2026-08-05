"""Values consumed and produced by the deterministic Curator policy."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

MemoryType = Literal["user", "project", "reference", "feedback"]
MemoryRelation = Literal[
    "none", "equivalent", "supports", "contradicts"
]
CuratorOperation = Literal[
    "INSERT", "MERGE", "SUPERSEDE", "DISPUTE", "IGNORE", "REVIEW"
]


@dataclass(frozen=True, slots=True)
class MemoryCandidate:
    type: MemoryType
    topic_key: str
    content: str
    description: str = ""
    structured_value: dict[str, Any] = field(default_factory=dict)
    confidence: float = 0.0
    authority_rank: int = 0
    source_ids: tuple[UUID, ...] = ()
    execution_id: str | None = None
    id: UUID | None = None
    job_id: UUID | None = None
    user_id: str | None = None
    project_id: str | None = None
    importance: float = 0.5


@dataclass(frozen=True, slots=True)
class MemoryVersion:
    content: str
    authority_rank: int
    execution_id: str | None = None


@dataclass(frozen=True, slots=True)
class CuratorDecision:
    operation: CuratorOperation
    reason: str


@dataclass(frozen=True, slots=True)
class CommitResult:
    memory_id: UUID | None
    version_id: UUID | None
    project_revision: int
    operation: CuratorOperation


@dataclass(frozen=True, slots=True)
class MemoryEntryRecord:
    id: UUID
    user_id: str
    project_id: str
    type: MemoryType
    topic_key: str
    status: str
    current_version_id: UUID | None
    importance: float
    project_revision: int


@dataclass(frozen=True, slots=True)
class MemoryVersionRecord:
    id: UUID
    user_id: str
    project_id: str
    memory_id: UUID
    version_no: int
    content: str
    structured_value: dict[str, Any]
    confidence: float
    authority_rank: int
    valid_from: datetime
    valid_to: datetime | None
    supersedes_version_id: UUID | None
    curator_version: str
    execution_id: str | None
