"""Provider-neutral extraction contracts and schemas."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field

from shrimpcrab.memory.curation.source_client import SourceContent
from shrimpcrab.memory.domain.models import MemoryCandidate


class ExtractionError(RuntimeError):
    code = "extraction_error"
    retryable = True

    def __init__(self) -> None:
        super().__init__(self.code)


class ExtractionProviderError(ExtractionError):
    code = "extraction_provider_error"


class ExtractionSchemaError(ExtractionError):
    code = "extraction_schema_error"


class ExtractedMemoryCandidate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    type: Literal["user", "project", "reference", "feedback"]
    topic_key: str = Field(min_length=1)
    description: str = Field(default="", max_length=300)
    normalized_content: str = Field(min_length=1)
    structured_value: dict[str, Any] = Field(default_factory=dict)
    source_id: str = Field(min_length=1)
    evidence_quote: str = Field(min_length=1)
    confidence: float = Field(ge=0, le=1)
    temporal_scope: str = Field(min_length=1)
    proposed_operation: Literal[
        "INSERT",
        "MERGE",
        "SUPERSEDE",
        "DISPUTE",
        "IGNORE",
        "REVIEW",
    ]


class CandidateExtractor(Protocol):
    async def extract(
        self,
        sources: Sequence[SourceContent],
    ) -> list[MemoryCandidate]:
        raise NotImplementedError


class ExtractionBackend(Protocol):
    async def extract(
        self,
        sources: list[dict[str, object]],
        *,
        repair: dict[str, object] | None = None,
    ) -> object:
        raise NotImplementedError
