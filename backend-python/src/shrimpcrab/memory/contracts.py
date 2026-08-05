"""Pydantic models for the versioned Project Memory HTTP contract."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.alias_generators import to_camel


NonEmptyString = Annotated[str, Field(min_length=1)]
ContentHash = Annotated[str, Field(pattern=r"^sha256:[0-9a-f]{64}$")]
AuthorityRank = Annotated[int, Field(ge=0, le=100)]
NonNegativeScore = Annotated[float, Field(ge=0)]
MAX_SOURCE_CONTENT_BYTES = 1_048_576
MAX_TOTAL_SOURCE_CONTENT_BYTES = 10_485_760
MAX_REVIEW_REASON_BYTES = 4_096
MAX_REVIEW_CORRECTION_BYTES = 12_288
ContentSizeBytes = Annotated[int, Field(ge=0, le=MAX_SOURCE_CONTENT_BYTES)]
TotalContentSizeBytes = Annotated[int, Field(ge=0, le=MAX_TOTAL_SOURCE_CONTENT_BYTES)]

MemoryType = Literal["user", "project", "reference", "feedback"]
ExecutionStatus = Literal["succeeded", "failed"]
SourceType = Literal[
    "user_confirmation",
    "platform_execution",
    "automated_test",
    "build_result",
    "project_document",
    "artifact",
    "handoff",
    "agent_output",
]
JobStatus = Literal[
    "pending",
    "processing",
    "retry_scheduled",
    "completed",
    "dead_letter",
]
ReviewResolution = Literal["approve", "reject", "correct"]


class ContractModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class SourceManifestItem(ContractModel):
    source_id: NonEmptyString
    source_type: SourceType
    logical_path: str | None = None
    content_hash: ContentHash
    content_size_bytes: ContentSizeBytes
    authority_rank: AuthorityRank
    observed_at: datetime


class CurationJobRequest(ContractModel):
    schema_version: Literal["1.0"]
    user_id: NonEmptyString
    project_id: NonEmptyString
    execution_id: NonEmptyString
    execution_status: ExecutionStatus
    workflow_completed_at: datetime
    curator_version: NonEmptyString
    total_content_size_bytes: TotalContentSizeBytes
    sources: Annotated[list[SourceManifestItem], Field(min_length=1, max_length=200)]

    @model_validator(mode="after")
    def total_source_content_stays_within_limit(self) -> "CurationJobRequest":
        item_total = sum(source.content_size_bytes for source in self.sources)
        if self.total_content_size_bytes != item_total:
            raise ValueError("total content size must equal the sum of source content sizes")
        return self


class CurationJobResponse(ContractModel):
    job_id: NonEmptyString
    status: JobStatus
    user_id: NonEmptyString
    project_id: NonEmptyString
    execution_id: NonEmptyString
    curator_version: NonEmptyString


class CurationJobInspectionRequest(ContractModel):
    user_id: NonEmptyString
    project_id: NonEmptyString


def curation_job_idempotency_key(request: CurationJobRequest) -> str:
    return f"{request.project_id}:{request.execution_id}:{request.curator_version}"


class WorkflowNodeContext(ContractModel):
    id: NonEmptyString
    role: NonEmptyString
    task: NonEmptyString


class MemorySearchRequest(ContractModel):
    user_id: NonEmptyString
    project_id: NonEmptyString
    workflow_task: NonEmptyString
    node: WorkflowNodeContext
    upstream_summary: str | None = None
    types: Annotated[list[MemoryType], Field(min_length=1)]
    max_tokens: Annotated[int, Field(ge=1)]
    available_input_tokens: Annotated[int, Field(ge=1)]
    target_model: NonEmptyString
    include_disputed: bool = False

    @field_validator("types")
    @classmethod
    def types_are_unique(cls, types: list[MemoryType]) -> list[MemoryType]:
        if len(types) != len(set(types)):
            raise ValueError("types must not contain duplicates")
        return types


class ScoreBreakdown(ContractModel):
    fused_relevance: NonNegativeScore
    authority: NonNegativeScore
    importance: NonNegativeScore
    confidence: NonNegativeScore
    type_aware_recency: NonNegativeScore


class SourceReference(ContractModel):
    source_id: NonEmptyString
    source_type: SourceType
    logical_path: str | None = None
    content_hash: ContentHash
    evidence_excerpt: str | None = None


class MemorySearchResult(ContractModel):
    memory_id: NonEmptyString
    version_id: NonEmptyString
    type: MemoryType
    description: str | None = None
    valid_from: datetime | None = None
    content: NonEmptyString
    score: NonNegativeScore
    score_breakdown: ScoreBreakdown
    sources: Annotated[list[SourceReference], Field(min_length=1)]
    token_count: Annotated[int, Field(ge=1)]


class MemorySearchMetadata(ContractModel):
    retrieval_latency_ms: NonNegativeScore
    packed_token_count: Annotated[int, Field(ge=0)]
    memory_budget_tokens: Annotated[int, Field(ge=0, le=4_000)]
    embedding_generation: Annotated[int, Field(ge=1)] | None = None
    embedding_model: NonEmptyString | None = None
    target_model: NonEmptyString
    tokenizer_encoding: NonEmptyString
    lexical_candidate_count: Annotated[int, Field(ge=0)]
    vector_candidate_count: Annotated[int, Field(ge=0)]
    selected_version_ids: list[NonEmptyString]


class MemorySearchResponse(ContractModel):
    project_revision: Annotated[int, Field(ge=0)]
    results: list[MemorySearchResult]
    metadata: MemorySearchMetadata


class ReviewResolutionRequest(ContractModel):
    user_id: NonEmptyString
    project_id: NonEmptyString
    resolution: ReviewResolution
    correction: str | None = None
    expected_revision: Annotated[int, Field(ge=0)]
    reason: NonEmptyString

    @model_validator(mode="after")
    def correction_is_present_for_correction_resolution(self) -> "ReviewResolutionRequest":
        if self.resolution == "correct" and not (self.correction and self.correction.strip()):
            raise ValueError("correction is required when resolution is correct")
        if self.resolution != "correct" and self.correction is not None:
            raise ValueError("correction is only allowed for correct resolution")
        return self

    @field_validator("correction")
    @classmethod
    def correction_fits_byte_limit(
        cls, correction: str | None
    ) -> str | None:
        if (
            correction is not None
            and len(correction.encode("utf-8")) > MAX_REVIEW_CORRECTION_BYTES
        ):
            raise ValueError("correction exceeds UTF-8 byte limit")
        return correction

    @field_validator("reason")
    @classmethod
    def reason_is_not_blank(cls, reason: str) -> str:
        if not reason.strip():
            raise ValueError("resolution reason must not be blank")
        if len(reason.encode("utf-8")) > MAX_REVIEW_REASON_BYTES:
            raise ValueError("resolution reason exceeds UTF-8 byte limit")
        return reason


class ProjectMemoryDeletionRequest(ContractModel):
    user_id: NonEmptyString
    project_id: NonEmptyString


class ReviewCandidate(ContractModel):
    candidate_id: NonEmptyString
    type: MemoryType
    description: str | None = None
    topic_key: NonEmptyString
    content: NonEmptyString
    confidence: Annotated[float, Field(ge=0, le=1)]
    sources: Annotated[list[SourceReference], Field(min_length=1)]


class ReviewCurrentVersion(ContractModel):
    version_id: NonEmptyString
    content: NonEmptyString
    authority_rank: AuthorityRank


class ReviewItemResponse(ContractModel):
    review_id: NonEmptyString
    user_id: NonEmptyString
    project_id: NonEmptyString
    memory_id: str | None
    reason: NonEmptyString
    status: Literal["pending", "approved", "rejected", "corrected"]
    candidate: ReviewCandidate
    current_version: ReviewCurrentVersion | None
    created_at: datetime
    resolved_at: datetime | None = None
    resolved_by_user_id: str | None = None
    resolution: ReviewResolution | None = None
    resolution_reason: str | None = None


class ReviewListResponse(ContractModel):
    project_revision: Annotated[int, Field(ge=0)]
    items: Annotated[list[ReviewItemResponse], Field(max_length=100)]
    next_offset: Annotated[int, Field(ge=0)] | None = None


class ReviewResolutionResponse(ContractModel):
    review: ReviewItemResponse
    project_revision: Annotated[int, Field(ge=0)]
    memory_id: str | None
    version_id: str | None
