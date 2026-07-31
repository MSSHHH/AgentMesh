"""Legacy-compatible `/auth` HTTP routes."""

from collections.abc import AsyncIterator, Callable
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.models import (
    ApiError,
    AuthResponse,
    LoginRequest,
    RegisterRequest,
    UserView,
)
from shrimpcrab.auth import (
    AuthenticationError,
    AuthService,
    JwtCodec,
    RegistrationError,
)
from shrimpcrab.config import JwtSettings
from shrimpcrab.principal import Principal

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]


def create_auth_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
) -> APIRouter:
    router = APIRouter(prefix="/auth", tags=["auth"])
    codec = JwtCodec(jwt_settings)

    def principal_from_header(
        authorization: Annotated[str | None, Header()] = None,
    ) -> Principal:
        if not authorization:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "未提供认证令牌")
        scheme, separator, token = authorization.partition(" ")
        if not separator or scheme.lower() != "bearer" or not token:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "认证令牌格式错误")
        try:
            return codec.principal(token)
        except AuthenticationError as error:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "无效或过期的令牌") from error

    @router.post(
        "/register",
        response_model=AuthResponse,
        status_code=status.HTTP_201_CREATED,
        responses={400: {"model": ApiError}},
    )
    async def register(
        request: RegisterRequest,
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> AuthResponse:
        try:
            return await AuthService(session, jwt_settings=jwt_settings).register(request)
        except RegistrationError as error:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, str(error)) from error

    @router.post(
        "/login",
        response_model=AuthResponse,
        responses={401: {"model": ApiError}},
    )
    async def login(
        request: LoginRequest,
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> AuthResponse:
        try:
            return await AuthService(session, jwt_settings=jwt_settings).login(request)
        except AuthenticationError as error:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "邮箱或密码错误") from error

    @router.get(
        "/me",
        response_model=UserView,
        responses={401: {"model": ApiError}, 404: {"model": ApiError}},
    )
    async def current_user(
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> UserView:
        try:
            return await AuthService(
                session, jwt_settings=jwt_settings
            ).current_user(principal)
        except AuthenticationError as error:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "用户不存在") from error

    return router
