"""Structured values exchanged across compiled workflow nodes."""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from shrimpcrab.api.models import ApiModel


class ArtifactReference(ApiModel):
    object_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    media_type: str | None = None
    sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class NodeMetrics(ApiModel):
    duration_ms: int | None = Field(default=None, ge=0)
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    retries: int = Field(default=0, ge=0)


class NodeResultEnvelope(ApiModel):
    text: str = ""
    route: Literal["yes", "no"] | None = None
    artifact_references: list[ArtifactReference] = Field(default_factory=list)
    metrics: NodeMetrics = Field(default_factory=NodeMetrics)
    diagnostics: dict[str, str | int | float | bool | None] = Field(default_factory=dict)
