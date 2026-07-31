"""Reusable authenticated API dependencies."""

from __future__ import annotations

from typing import Annotated

from fastapi import Header, HTTPException, status

from shrimpcrab.auth import AuthenticationError, JwtCodec
from shrimpcrab.config import JwtSettings
from shrimpcrab.principal import Principal


class BearerPrincipal:
    def __init__(self, settings: JwtSettings) -> None:
        self._codec = JwtCodec(settings)

    def __call__(
        self,
        authorization: Annotated[str | None, Header()] = None,
    ) -> Principal:
        if not authorization:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "未提供认证令牌")
        scheme, separator, token = authorization.partition(" ")
        if not separator or scheme.lower() != "bearer" or not token:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "认证令牌格式错误")
        try:
            return self._codec.principal(token)
        except AuthenticationError as exc:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "无效或过期的令牌") from exc
