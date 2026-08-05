from shrimpcrab.memory.domain.authority import activation_threshold


def test_project_memory_requires_artifact_level_authority() -> None:
    assert activation_threshold("project") == 60


def test_user_memory_requires_confirmed_authority() -> None:
    assert activation_threshold("user") == 80


def test_reference_memory_requires_verified_authority() -> None:
    assert activation_threshold("reference") == 70


def test_feedback_memory_requires_correction_level_authority() -> None:
    assert activation_threshold("feedback") == 85
