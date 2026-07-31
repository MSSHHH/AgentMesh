from datetime import UTC, datetime

from shrimpcrab.memory.curation.evidence import sha256_text, validate_evidence
from shrimpcrab.memory.curation.source_client import SourceContent


def source(content: str) -> SourceContent:
    return SourceContent(
        source_id="source_doc_1",
        content=content,
        content_hash=sha256_text(content),
        source_type="project_document",
        logical_path="docs/architecture.md",
        authority_rank=80,
        observed_at=datetime(2026, 7, 26, tzinfo=UTC),
    )


def test_evidence_must_be_exact_source_span() -> None:
    content = "The selected database is PostgreSQL with pgvector."
    result = validate_evidence(source(content), "database is PostgreSQL")

    assert result.valid is True
    assert result.start == 13
    assert result.end == 35
    assert result.excerpt == "database is PostgreSQL"
    assert validate_evidence(source(content), "database is MySQL").valid is False


def test_evidence_normalizes_unicode_and_whitespace_but_retains_offsets() -> None:
    content = "Choice:\tPostgreSQL\u00a0 with  pgvector"
    result = validate_evidence(
        source(content),
        "PostgreSQL with pgvector",
    )

    assert result.valid is True
    assert result.excerpt == "PostgreSQL\u00a0 with  pgvector"
    assert content[result.start : result.end] == result.excerpt


def test_evidence_rejects_blank_quote() -> None:
    assert validate_evidence(source("PostgreSQL"), " \n\t ").valid is False
