"""Provider CRUD with encrypted credentials and ownership-safe views."""

import hashlib
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.config import EncryptionSettings, JwtSettings
from shrimpcrab.persistence.control_plane import Provider
from shrimpcrab.persistence.crypto import EnvelopeCipher
from shrimpcrab.principal import Principal

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]
ProviderType = Literal[
    "claude",
    "codex",
    "opencode",
    "openclaw",
    "gemini",
    "hermes",
]


class CreateProviderRequest(ApiModel):
    name: str = Field(min_length=1, max_length=200)
    type: ProviderType
    api_key: str = Field(min_length=1)
    base_url: str | None = None
    models: list[str] = Field(default_factory=list)


class UpdateProviderRequest(ApiModel):
    name: str | None = Field(default=None, min_length=1, max_length=200)
    type: ProviderType | None = None
    api_key: str | None = Field(default=None, min_length=1)
    base_url: str | None = None
    models: list[str] | None = None
    is_default: bool | None = None


def create_provider_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
    encryption_settings: EncryptionSettings,
) -> APIRouter:
    router = APIRouter(prefix="/api/providers", tags=["providers"])
    authenticate = BearerPrincipal(jwt_settings)
    cipher = _cipher(encryption_settings)

    @router.get("")
    async def list_providers(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        provider_type: Annotated[str | None, Query(alias="type")] = None,
    ) -> dict[str, Any]:
        statement = select(Provider).where(
            Provider.user_id == principal.user_id,
            Provider.is_archived.is_(False),
        )
        if provider_type is not None:
            statement = statement.where(Provider.type == provider_type)
        rows = list(
            (
                await session.scalars(
                    statement.order_by(Provider.is_default.desc(), Provider.created_at)
                )
            ).all()
        )
        return {"providers": [_provider_view(row) for row in rows]}

    @router.get("/runtime-health")
    async def runtime_health(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        rows = list(
            (
                await session.scalars(
                    select(Provider).where(
                        Provider.user_id == principal.user_id,
                        Provider.is_archived.is_(False),
                    )
                )
            ).all()
        )
        return {
            "health": {
                row.type: {
                    "configured": bool(row.encrypted_api_key),
                    "providerId": row.id,
                    "models": row.models,
                }
                for row in rows
            }
        }

    @router.get("/{provider_id}")
    async def get_provider(
        provider_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return {
            "provider": _provider_view(
                await _owned_provider(session, principal, provider_id)
            )
        }

    @router.post("")
    async def create_provider(
        request: CreateProviderRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        provider_id = uuid.uuid4().hex
        envelope = cipher.encrypt(
            request.api_key.encode(),
            context=f"provider:{principal.user_id}:{provider_id}",
        )
        now = datetime.now(UTC)
        row = Provider(
            id=provider_id,
            user_id=principal.user_id,
            name=request.name.strip(),
            type=request.type,
            encrypted_api_key=envelope.to_bytes(),
            credential_key_id=envelope.key_id,
            base_url=request.base_url,
            models=request.models,
            is_default=False,
            is_archived=False,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        await session.flush()
        return {"provider": _provider_view(row)}

    @router.patch("/{provider_id}")
    async def update_provider(
        provider_id: str,
        request: UpdateProviderRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_provider(session, principal, provider_id)
        if request.name is not None:
            row.name = request.name.strip()
        if request.type is not None:
            row.type = request.type
        if request.api_key is not None:
            envelope = cipher.encrypt(
                request.api_key.encode(),
                context=f"provider:{principal.user_id}:{row.id}",
            )
            row.encrypted_api_key = envelope.to_bytes()
            row.credential_key_id = envelope.key_id
        if "base_url" in request.model_fields_set:
            row.base_url = request.base_url
        if request.models is not None:
            row.models = request.models
        if request.is_default is not None:
            if request.is_default:
                others = list(
                    (
                        await session.scalars(
                            select(Provider).where(
                                Provider.user_id == principal.user_id,
                                Provider.id != row.id,
                            )
                        )
                    ).all()
                )
                for other in others:
                    other.is_default = False
            row.is_default = request.is_default
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"provider": _provider_view(row)}

    @router.delete("/{provider_id}")
    async def archive_provider(
        provider_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await _owned_provider(session, principal, provider_id)
        # Recoverable retirement: remove usability without removing the row.
        row.name = f"[archived] {row.name}"[:200]
        row.is_default = False
        row.is_archived = True
        row.models = []
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True}

    return router


async def _owned_provider(
    session: AsyncSession,
    principal: Principal,
    provider_id: str,
) -> Provider:
    row = await session.scalar(
        select(Provider).where(
            Provider.id == provider_id,
            Provider.user_id == principal.user_id,
            Provider.is_archived.is_(False),
        )
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "供应商不存在")
    return row


def _provider_view(row: Provider) -> dict[str, Any]:
    return {
        "id": row.id,
        "userId": row.user_id,
        "name": row.name,
        "type": row.type,
        "apiKey": "••••••••",
        "baseUrl": row.base_url,
        "models": row.models,
        "isDefault": row.is_default,
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


def _cipher(settings: EncryptionSettings) -> EnvelopeCipher:
    key = hashlib.sha256(settings.master_key.get_secret_value().encode()).digest()
    return EnvelopeCipher({settings.active_key_id: key}, active_key_id=settings.active_key_id)
