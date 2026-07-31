"""Authenticated principal required by private repository operations."""

from dataclasses import dataclass


class PrincipalRequiredError(ValueError):
    """Raised when code attempts a private operation without an identity."""


@dataclass(frozen=True, slots=True)
class Principal:
    """Minimal authenticated identity propagated below the API layer."""

    user_id: str
    correlation_id: str | None = None

    def __post_init__(self) -> None:
        if not self.user_id.strip():
            raise PrincipalRequiredError("principal user_id is required")
