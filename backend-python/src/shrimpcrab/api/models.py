"""Canonical HTTP, authentication, pagination, and object-transfer models."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
)

Identifier = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)
]
LegacyEmail = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=3,
        max_length=320,
        pattern=r"^[^@\s]+@[^@\s]+$",
    ),
]


def _camel(value: str) -> str:
    head, *tail = value.split("_")
    return head + "".join(part.capitalize() for part in tail)


class ApiModel(BaseModel):
    model_config = ConfigDict(
        alias_generator=_camel,
        populate_by_name=True,
        extra="forbid",
    )


class ApiError(ApiModel):
    message: str
    code: str | None = None
    correlation_id: str | None = None
    details: dict[str, object] | None = None


class Page[T](ApiModel):
    items: list[T]
    page: int = Field(ge=1)
    page_size: int = Field(ge=1, le=200)
    total: int = Field(ge=0)
    next_cursor: str | None = None


class UserView(ApiModel):
    id: Identifier
    email: LegacyEmail
    username: str


class RegisterRequest(ApiModel):
    email: LegacyEmail
    username: str = Field(min_length=3, max_length=200)
    password: str = Field(min_length=6, max_length=72)


class LoginRequest(ApiModel):
    email: LegacyEmail
    password: str = Field(min_length=1, max_length=72)


class AuthResponse(ApiModel):
    user: UserView
    access_token: str


class JwtClaims(ApiModel):
    user_id: Identifier
    email: LegacyEmail
    exp: int
    iat: int | None = None
    issuer: str | None = Field(default=None, alias="iss")
    audience: str | None = Field(default=None, alias="aud")


class UploadRequest(ApiModel):
    namespace: str = Field(pattern=r"^[a-z][a-z0-9-]{0,63}$")
    filename: str = Field(min_length=1, max_length=255)
    content_type: str = Field(min_length=1, max_length=255)


class ObjectView(ApiModel):
    object_key: str
    size: int = Field(ge=0)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    content_type: str
    created_at: datetime
    version: int = Field(ge=1)


class DownloadResponse(ApiModel):
    object: ObjectView
    url: str | None = None
    filename: str | None = None


class RangeRequest(ApiModel):
    start: int = Field(ge=0)
    end: int | None = Field(default=None, ge=0)
