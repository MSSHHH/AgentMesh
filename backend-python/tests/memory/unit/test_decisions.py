from shrimpcrab.memory.domain.decisions import decide_candidate
from shrimpcrab.memory.domain.models import MemoryCandidate, MemoryVersion


def candidate_of(
    *,
    memory_type: str = "project",
    content: str = "Database is PostgreSQL",
    authority_rank: int = 80,
    confidence: float = 0.9,
    execution_id: str | None = None,
) -> MemoryCandidate:
    return MemoryCandidate(
        type=memory_type,
        topic_key="architecture.database.engine",
        content=content,
        structured_value={},
        confidence=confidence,
        authority_rank=authority_rank,
        source_ids=(),
        execution_id=execution_id,
    )


def version_of(
    *,
    content: str = "Database is SQLite",
    authority_rank: int = 60,
    execution_id: str | None = None,
) -> MemoryVersion:
    return MemoryVersion(
        content=content,
        authority_rank=authority_rank,
        execution_id=execution_id,
    )


def test_low_authority_source_is_ignored() -> None:
    candidate = candidate_of(authority_rank=40, confidence=0.99)

    decision = decide_candidate(candidate, current=None)

    assert decision.operation == "IGNORE"
    assert decision.reason == "source_authority_below_activation_threshold"


def test_authoritative_new_topic_is_inserted() -> None:
    candidate = candidate_of(authority_rank=60)

    decision = decide_candidate(candidate, current=None)

    assert decision.operation == "INSERT"
    assert decision.reason == "new_grounded_topic"


def test_reference_below_verified_authority_is_ignored() -> None:
    candidate = candidate_of(memory_type="reference", authority_rank=69)

    decision = decide_candidate(candidate, current=None)

    assert decision.operation == "IGNORE"


def test_higher_authority_conflict_supersedes() -> None:
    current = version_of(content="Database is SQLite", authority_rank=60)
    candidate = candidate_of(
        content="Database is PostgreSQL", authority_rank=80
    )

    decision = decide_candidate(
        candidate, current=current, relation="contradicts"
    )

    assert decision.operation == "SUPERSEDE"
    assert decision.reason == "claude_code_style_overwrite"


def test_equal_authority_conflict_is_overwritten() -> None:
    current = version_of(authority_rank=80)
    candidate = candidate_of(authority_rank=80)

    decision = decide_candidate(
        candidate, current=current, relation="contradicts"
    )

    assert decision.operation == "SUPERSEDE"


def test_lower_authority_conflict_is_ignored() -> None:
    current = version_of(authority_rank=90)
    candidate = candidate_of(authority_rank=80)

    decision = decide_candidate(
        candidate, current=current, relation="contradicts"
    )

    assert decision.operation == "IGNORE"
    assert decision.reason == "lower_authority_does_not_overwrite"


def test_lower_authority_consistent_evidence_is_ignored() -> None:
    decision = decide_candidate(
        candidate_of(),
        current=version_of(authority_rank=90),
        relation="supports",
    )

    assert decision.operation == "IGNORE"
    assert decision.reason == "lower_authority_does_not_overwrite"


def test_lower_authority_equivalent_evidence_is_ignored() -> None:
    decision = decide_candidate(
        candidate_of(),
        current=version_of(authority_rank=90),
        relation="equivalent",
    )

    assert decision.operation == "IGNORE"
    assert decision.reason == "lower_authority_does_not_overwrite"


def test_duplicate_execution_feedback_is_ignored() -> None:
    execution_id = "wf-123"
    candidate = candidate_of(
        memory_type="feedback",
        authority_rank=90,
        execution_id=execution_id,
    )
    current = version_of(
        authority_rank=90,
        execution_id=execution_id,
    )

    decision = decide_candidate(
        candidate, current=current, relation="none"
    )

    assert decision.operation == "IGNORE"
    assert decision.reason == "duplicate_execution_feedback"


def test_duplicate_feedback_is_ignored_before_authority_review() -> None:
    execution_id = "wf-low-authority-duplicate"
    candidate = candidate_of(
        memory_type="feedback",
        authority_rank=40,
        execution_id=execution_id,
    )
    current = version_of(
        authority_rank=90,
        execution_id=execution_id,
    )

    decision = decide_candidate(
        candidate, current=current, relation="none"
    )

    assert decision.operation == "IGNORE"
