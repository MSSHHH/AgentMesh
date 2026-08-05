"""Encrypted integration configuration and authenticated Feishu callbacks."""

import hashlib
import hmac
import os
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, cast

from fastapi import APIRouter, Depends, HTTPException, Request, status
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.config import EncryptionSettings, JwtSettings
from shrimpcrab.integrations.feishu import FeishuWorkflowBridge
from shrimpcrab.persistence.control_plane import Agent, Integration, Team
from shrimpcrab.persistence.crypto import EncryptedEnvelope, EnvelopeCipher
from shrimpcrab.principal import Principal

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]
Scope = Literal["agent", "team"]


class FeishuConfigRequest(ApiModel):
    app_id: str = Field(min_length=1)
    app_secret: str = Field(min_length=1)
    chat_id: str | None = None
    verification_token: str | None = None
    encrypt_key: str | None = None
    # Kept for compatibility with the existing UI and legacy webhook setup.
    webhook_secret: str | None = None


def create_integration_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
    encryption_settings: EncryptionSettings,
    database: Any | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/api/integrations", tags=["integrations"])
    authenticate = BearerPrincipal(jwt_settings)
    cipher = _cipher(encryption_settings)
    feishu_bridge = FeishuWorkflowBridge(database, encryption_settings)

    @router.get("/feishu/webhook/{scope}/{subject_id}")
    async def webhook_info(
        scope: str,
        subject_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        request: Request,
    ) -> dict[str, Any]:
        scope = _scope(scope)
        await _owned_subject(session, principal, scope, subject_id)
        row = await _integration(session, principal.user_id, scope, subject_id)
        if row is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "未找到飞书配置")
        token = _decrypt_optional(
            cipher,
            row.encrypted_verification_token,
            context=_context(row, "verification-token"),
        )
        callback_token = token or row.id
        base = (
            os.getenv("FEISHU_PUBLIC_BASE_URL", "").strip() or str(request.base_url).rstrip("/")
        ).rstrip("/")
        return {
            "integration": {
                **_view(row),
                "webhookUrl": (
                    f"{base}/api/integrations/feishu/{scope}/{subject_id}/{callback_token}"
                ),
                "envStatus": {
                    "publicBackendConfigured": bool(
                        os.getenv("FEISHU_PUBLIC_BASE_URL", "").strip()
                    ),
                    "websocketDefault": True,
                },
                "connectionMode": "websocket",
            }
        }

    @router.get("/feishu/config/{scope}/{subject_id}")
    async def get_config(
        scope: str,
        subject_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        scope = _scope(scope)
        await _owned_subject(session, principal, scope, subject_id)
        row = await _integration(session, principal.user_id, scope, subject_id)
        if row is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "未找到飞书配置")
        return {"config": _view(row)}

    @router.post("/feishu/config/{scope}/{subject_id}")
    async def save_config(
        scope: str,
        subject_id: str,
        body: FeishuConfigRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        scope = _scope(scope)
        await _owned_subject(session, principal, scope, subject_id)
        row = await _integration(session, principal.user_id, scope, subject_id, lock=True)
        now = datetime.now(UTC)
        if row is None:
            row = Integration(
                id=uuid.uuid4().hex,
                user_id=principal.user_id,
                provider="feishu",
                scope=scope,
                subject_id=subject_id,
                app_id=body.app_id.strip(),
                encrypted_app_secret=b"",
                credential_key_id=encryption_settings.active_key_id,
                chat_id=body.chat_id,
                enabled=True,
                created_at=now,
                updated_at=now,
            )
            session.add(row)
        row.app_id = body.app_id.strip()
        row.chat_id = body.chat_id
        row.encrypted_app_secret = cipher.encrypt(
            body.app_secret.encode(), context=_context(row, "app-secret")
        ).to_bytes()
        row.encrypted_verification_token = _encrypt_optional(
            cipher,
            body.verification_token,
            context=_context(row, "verification-token"),
        )
        row.encrypted_webhook_secret = _encrypt_optional(
            cipher,
            body.encrypt_key or body.webhook_secret,
            context=_context(row, "webhook-secret"),
        )
        row.credential_key_id = encryption_settings.active_key_id
        row.enabled = True
        row.updated_at = now
        await session.flush()
        return {"ok": True, "id": row.id}

    @router.delete("/feishu/config/{scope}/{subject_id}")
    async def disable_config(
        scope: str,
        subject_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        scope = _scope(scope)
        await _owned_subject(session, principal, scope, subject_id)
        row = await _integration(session, principal.user_id, scope, subject_id)
        if row is not None:
            # Recoverable disable: retain encrypted configuration for audit/restore.
            row.enabled = False
            row.updated_at = datetime.now(UTC)
            await session.flush()
        return {"ok": True}

    @router.get("/feishu/{scope}/{subject_id}/{token}")
    async def callback_health(
        scope: str,
        subject_id: str,
        token: str,
    ) -> dict[str, Any]:
        del token
        scope = _scope(scope)
        return {
            "ok": True,
            "message": (
                "Feishu event callback endpoint is reachable. "
                "Configure this URL in Feishu event subscriptions."
            ),
            "scope": scope,
            "subjectId": subject_id,
        }

    @router.post("/feishu/{scope}/{subject_id}/{token}")
    async def callback(
        scope: str,
        subject_id: str,
        token: str,
        payload: dict[str, Any],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        try:
            return await feishu_bridge.accept_callback(
                session,
                scope=scope,
                subject_id=subject_id,
                token=token,
                payload=payload,
            )
        except PermissionError as exc:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, str(exc)) from exc

    return router


def _scope(value: str) -> Scope:
    if value not in {"agent", "team"}:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "scope 必须是 agent 或 team",
        )
    return cast("Scope", value)


async def _owned_subject(
    session: AsyncSession, principal: Principal, scope: Scope, subject_id: str
) -> None:
    if scope == "agent":
        found = await session.scalar(
            select(Agent.id).where(
                Agent.id == subject_id,
                Agent.user_id == principal.user_id,
                Agent.status != "archived",
            )
        )
    else:
        found = await session.scalar(
            select(Team.id).where(
                Team.id == subject_id,
                Team.user_id == principal.user_id,
                Team.status != "archived",
            )
        )
    if found is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "未找到可接入的 Agent 或团队")


async def _integration(
    session: AsyncSession,
    user_id: str,
    scope: Scope,
    subject_id: str,
    *,
    lock: bool = False,
) -> Integration | None:
    statement = select(Integration).where(
        Integration.user_id == user_id,
        Integration.provider == "feishu",
        Integration.scope == scope,
        Integration.subject_id == subject_id,
    )
    if lock:
        statement = statement.with_for_update()
    return cast("Integration | None", await session.scalar(statement))


async def _callback_integration(
    session: AsyncSession,
    cipher: EnvelopeCipher,
    scope: Scope,
    subject_id: str,
    token: str,
) -> Integration:
    row = await session.scalar(
        select(Integration).where(
            Integration.provider == "feishu",
            Integration.scope == scope,
            Integration.subject_id == subject_id,
            Integration.enabled.is_(True),
        )
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "飞书接入不存在")
    expected = (
        _decrypt_optional(
            cipher,
            row.encrypted_verification_token,
            context=_context(row, "verification-token"),
        )
        or row.id
    )
    if not hmac.compare_digest(expected, token):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "无效的回调令牌")
    return row


def _context(row: Integration, field: str) -> str:
    return f"integration:{row.user_id}:{row.id}:{field}"


def _encrypt_optional(cipher: EnvelopeCipher, value: str | None, *, context: str) -> bytes | None:
    if not value:
        return None
    return cipher.encrypt(value.encode(), context=context).to_bytes()


def _decrypt_optional(cipher: EnvelopeCipher, value: bytes | None, *, context: str) -> str | None:
    if value is None:
        return None
    with cipher.decrypt(EncryptedEnvelope.from_bytes(value), context=context) as secret:
        return bytes(secret.buffer).decode()


def _view(row: Integration) -> dict[str, Any]:
    return {
        "id": row.id,
        "scope": row.scope,
        "subjectId": row.subject_id,
        "appId": row.app_id,
        "appSecretMasked": "••••••••",
        "chatId": row.chat_id,
        "enabled": row.enabled,
        "connectionMode": "websocket",
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


def _cipher(settings: EncryptionSettings) -> EnvelopeCipher:
    key = hashlib.sha256(settings.master_key.get_secret_value().encode()).digest()
    return EnvelopeCipher({settings.active_key_id: key}, active_key_id=settings.active_key_id)
