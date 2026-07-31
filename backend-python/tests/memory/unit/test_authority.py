from shrimpcrab.memory.domain.authority import activation_threshold


def test_semantic_memory_requires_artifact_level_authority() -> None:
    assert activation_threshold("semantic") == 60


def test_verified_execution_is_required_for_episodic_memory() -> None:
    assert activation_threshold("episodic") == 90


def test_procedural_memory_requires_formal_document_authority() -> None:
    assert activation_threshold("procedural") == 80
