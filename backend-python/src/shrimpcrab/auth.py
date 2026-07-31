"""Legacy-compatible JWT, bcrypt, and authentication service."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import bcrypt
import jwt
from pydantic import SecretStr, ValidationError
from sqlalchemy import or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.models import AuthResponse, JwtClaims, LoginRequest, RegisterRequest, UserView
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import User
from shrimpcrab.principal import Principal


class AuthenticationError(PermissionError):
    """Credentials or token could not be authenticated."""


class RegistrationError(ValueError):
    """Registration input conflicts with an existing account."""


class JwtCodec:
    def __init__(self, settings: JwtSettings) -> None:
        self.settings = settings

    def issue(self, user: User) -> str:
        now = datetime.now(UTC)
        payload = {
            "userId": user.id,
            "email": user.email,
            "iat": int(now.timestamp()),
            "exp": int(
                (now + timedelta(minutes=self.settings.access_token_minutes)).timestamp()
            ),
        }
        return str(
            jwt.encode(
                payload,
                self.settings.secret.get_secret_value(),
                algorithm=self.settings.algorithm,
            )
        )

    def verify(self, token: str) -> JwtClaims:
        try:
            payload = jwt.decode(
                token,
                self.settings.secret.get_secret_value(),
                algorithms=[self.settings.algorithm],
                leeway=self.settings.clock_skew_seconds,
                options={"require": ["exp"], "verify_aud": False, "verify_iss": False},
            )
            claims = JwtClaims.model_validate(payload)
        except (jwt.PyJWTError, ValidationError) as error:
            raise AuthenticationError("invalid or expired access token") from error
        if claims.issuer is not None and claims.issuer != self.settings.issuer:
            raise AuthenticationError("invalid token issuer")
        if claims.audience is not None and claims.audience != self.settings.audience:
            raise AuthenticationError("invalid token audience")
        return claims

    def principal(self, token: str) -> Principal:
        return Principal(self.verify(token).user_id)


def hash_password(password: SecretStr) -> str:
    raw = password.get_secret_value().encode()
    if len(raw) > 72:
        raise ValueError("password exceeds bcrypt's 72-byte limit")
    return bcrypt.hashpw(raw, bcrypt.gensalt(rounds=10)).decode()


def verify_password(password: SecretStr, password_hash: str) -> bool:
    raw = password.get_secret_value().encode()
    if len(raw) > 72:
        return False
    try:
        return bcrypt.checkpw(raw, password_hash.encode())
    except ValueError:
        return False


class AuthService:
    def __init__(
        self,
        session: AsyncSession,
        *,
        jwt_settings: JwtSettings,
    ) -> None:
        self.session = session
        self.codec = JwtCodec(jwt_settings)

    async def register(self, request: RegisterRequest) -> AuthResponse:
        existing = await self.session.scalar(
            select(User.id).where(
                or_(User.email == str(request.email), User.username == request.username)
            )
        )
        if existing is not None:
            raise RegistrationError("该邮箱或用户名已被使用")
        now = datetime.now(UTC)
        user = User(
            id=uuid.uuid4().hex,
            email=str(request.email),
            username=request.username,
            password_hash=hash_password(SecretStr(request.password)),
            created_at=now,
            updated_at=now,
        )
        self.session.add(user)
        try:
            await self.session.flush()
        except IntegrityError as error:
            raise RegistrationError("该邮箱或用户名已被使用") from error
        return _auth_response(user, self.codec.issue(user))

    async def login(self, request: LoginRequest) -> AuthResponse:
        user = await self.session.scalar(select(User).where(User.email == str(request.email)))
        if user is None or not verify_password(
            SecretStr(request.password), user.password_hash
        ):
            raise AuthenticationError("邮箱或密码错误")
        return _auth_response(user, self.codec.issue(user))

    async def current_user(self, principal: Principal) -> UserView:
        user = await self.session.get(User, principal.user_id)
        if user is None:
            raise AuthenticationError("用户不存在")
        return UserView(id=user.id, email=user.email, username=user.username)


def _auth_response(user: User, token: str) -> AuthResponse:
    return AuthResponse(
        user=UserView(id=user.id, email=user.email, username=user.username),
        access_token=token,
    )
