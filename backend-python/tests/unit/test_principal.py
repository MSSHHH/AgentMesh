"""Principal validation tests."""

import pytest

from shrimpcrab.principal import Principal, PrincipalRequiredError


@pytest.mark.unit
def test_principal_requires_non_empty_user_id() -> None:
    with pytest.raises(PrincipalRequiredError):
        Principal(user_id=" ")


@pytest.mark.unit
def test_principal_is_immutable() -> None:
    principal = Principal(user_id="user-one")

    with pytest.raises(AttributeError):
        principal.user_id = "user-two"  # type: ignore[misc]
