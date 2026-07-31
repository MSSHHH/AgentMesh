"""Deterministic source hashing and evidence-span validation."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from typing import Protocol
import unicodedata


class EvidenceSource(Protocol):
    content: str


@dataclass(frozen=True, slots=True)
class EvidenceValidation:
    valid: bool
    start: int | None = None
    end: int | None = None
    excerpt: str | None = None


def sha256_text(content: str) -> str:
    """Return the manifest hash of the exact UTF-8 source bytes."""

    return f"sha256:{sha256(content.encode('utf-8')).hexdigest()}"


def validate_evidence(
    source: EvidenceSource,
    evidence_quote: str,
) -> EvidenceValidation:
    """Locate a normalized quote and return offsets into the original source."""

    normalized_quote, _, _ = _normalized_with_offsets(evidence_quote)
    if not normalized_quote.strip():
        return EvidenceValidation(valid=False)

    normalized_source, starts, ends = _normalized_with_offsets(source.content)
    normalized_start = normalized_source.find(normalized_quote)
    if normalized_start < 0:
        return EvidenceValidation(valid=False)

    normalized_end = normalized_start + len(normalized_quote)
    original_start = starts[normalized_start]
    original_end = ends[normalized_end - 1]
    return EvidenceValidation(
        valid=True,
        start=original_start,
        end=original_end,
        excerpt=source.content[original_start:original_end],
    )


def _normalized_with_offsets(
    value: str,
) -> tuple[str, list[int], list[int]]:
    normalized: list[str] = []
    starts: list[int] = []
    ends: list[int] = []

    index = 0
    while index < len(value):
        cluster_start = index
        index += 1
        while index < len(value) and unicodedata.combining(value[index]):
            index += 1
        cluster = unicodedata.normalize("NFKC", value[cluster_start:index])

        for character in cluster:
            if character.isspace():
                if normalized and normalized[-1] == " ":
                    ends[-1] = index
                    continue
                character = " "
            normalized.append(character)
            starts.append(cluster_start)
            ends.append(index)

    return "".join(normalized), starts, ends
