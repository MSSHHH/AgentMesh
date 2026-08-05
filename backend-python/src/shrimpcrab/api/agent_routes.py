"""Ownership-scoped Agent, cave, configuration, and adoption routes."""

import asyncio
import hashlib
import hmac
import json
import re
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile, status
from fastapi.responses import Response
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.api.transfers import TransferService
from shrimpcrab.agents.a2a_client import (
    A2AError,
    fetch_agent_card,
    validate_endpoint,
)
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import (
    Agent,
    Cave,
    MarketAgent,
    MarketAgentVersion,
    Provider,
    Skill,
)
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore, ObjectIdentity
from shrimpcrab.storage.paths import UnsafePathError

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]


class CreateAgentRequest(ApiModel):
    name: str = Field(min_length=1, max_length=200)
    description: str = ""
    avatar: str | None = None
    tags: list[str] = Field(default_factory=list)
    manifest: dict[str, Any] = Field(default_factory=dict)
    source_market_agent_id: str | None = None
    source_version: str = "1.0.0"


class UpdateAgentRequest(ApiModel):
    name: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = None
    avatar: str | None = None
    tags: list[str] | None = None
    status: str | None = None
    cave_id: str | None = None


class AgentConfigRequest(ApiModel):
    provider_id: str | None = None
    model: str | None = None
    platform: str | None = None
    settings: dict[str, Any] = Field(default_factory=dict)


class MoveAgentRequest(ApiModel):
    cave_id: str | None = None


class AdoptAgentRequest(ApiModel):
    name: str | None = None
    platform: Literal[
        "openclaw",
        "codex",
        "claude-code",
        "opencode",
        "hermes",
    ] = "openclaw"


class RegisterA2AAgentRequest(ApiModel):
    endpoint: str = Field(min_length=1)
    api_key: str | None = Field(default=None, max_length=2000)
    name: str | None = Field(default=None, max_length=200)
    description: str | None = Field(default=None, max_length=2000)


class AddSkillReferenceRequest(ApiModel):
    skill_id: str = Field(min_length=1, max_length=64)


class CaveRequest(ApiModel):
    name: str = Field(min_length=1, max_length=200)
    color: str = Field(default="#3b82f6", pattern=r"^#[0-9a-fA-F]{6}$")


def create_agent_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
    artifacts: ArtifactStore | None = None,
    max_upload_bytes: int = 20 * 1024 * 1024,
) -> APIRouter:
    router = APIRouter(prefix="/api/agents", tags=["agents"])
    authenticate = BearerPrincipal(jwt_settings)

    @router.get("/caves")
    async def caves(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        rows = list(
            (
                await session.scalars(
                    select(Cave)
                    .where(Cave.user_id == principal.user_id)
                    .order_by(Cave.sort_order, Cave.created_at, Cave.id)
                )
            ).all()
        )
        return {"caves": [_cave_view(row) for row in rows]}

    @router.post("/caves", status_code=status.HTTP_201_CREATED)
    async def create_cave(
        request: CaveRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        now = datetime.now(UTC)
        row = Cave(
            id=uuid.uuid4().hex,
            user_id=principal.user_id,
            name=request.name.strip(),
            color=request.color,
            description="",
            sort_order=0,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        await session.flush()
        return {"cave": _cave_view(row)}

    @router.patch("/caves/{cave_id}")
    async def update_cave(
        cave_id: str,
        request: CaveRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_cave(session, principal, cave_id)
        row.name = request.name.strip()
        row.color = request.color
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"cave": _cave_view(row)}

    @router.delete("/caves/{cave_id}")
    async def archive_cave(
        cave_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await _owned_cave(session, principal, cave_id)
        agents = list(
            (
                await session.scalars(
                    select(Agent).where(
                        Agent.user_id == principal.user_id,
                        Agent.cave_id == row.id,
                    )
                )
            ).all()
        )
        for agent in agents:
            agent.cave_id = None
        row.name = f"[archived] {row.name}"[:200]
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True}

    @router.post("/official-lobster/adopt", status_code=status.HTTP_201_CREATED)
    async def adopt(
        request: AdoptAgentRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return {
            "agent": _agent_view(
                await _create_agent(
                    session,
                    principal,
                    CreateAgentRequest(
                        name=request.name or "Official Lobster",
                        description="Official ShrimpCrab Agent",
                        tags=["official"],
                        manifest={
                            "platform": request.platform,
                            "official": True,
                            "config": {},
                        },
                    ),
                )
            )
        }

    @router.post("/register-a2a", status_code=status.HTTP_201_CREATED)
    async def register_a2a_agent(
        request: RegisterA2AAgentRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        """Register a user-owned remote A2A agent (BYO via ADK 2.0)."""

        try:
            endpoint = validate_endpoint(request.endpoint)
            card = await asyncio.to_thread(
                fetch_agent_card,
                endpoint,
                api_key=request.api_key,
            )
        except A2AError as error:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                f"A2A AgentCard 校验失败：{error}",
            ) from error
        name = (request.name or card.name).strip()[:200]
        description = (request.description or card.description).strip()[:2000]
        config: dict[str, Any] = {"endpoint": endpoint}
        if request.api_key:
            config["apiKey"] = request.api_key
        agent = await _create_agent(
            session,
            principal,
            CreateAgentRequest(
                name=name or "A2A Agent",
                description=description,
                tags=["a2a"],
                manifest={
                    "platform": "a2a",
                    "config": config,
                    "agentCard": {
                        "name": card.name,
                        "description": card.description,
                        "capabilities": card.capabilities,
                    },
                },
            ),
        )
        return {"agent": _agent_view(agent)}

    @router.get("")
    async def list_agents(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        cave_id: Annotated[str | None, Query(alias="caveId")] = None,
    ) -> dict[str, Any]:
        statement = select(Agent).where(
            Agent.user_id == principal.user_id,
            Agent.status != "archived",
        )
        if cave_id == "unassigned":
            statement = statement.where(Agent.cave_id.is_(None))
        elif cave_id:
            statement = statement.where(Agent.cave_id == cave_id)
        rows = list(
            (
                await session.scalars(
                    statement.order_by(Agent.last_active_at.desc().nullslast(), Agent.id)
                )
            ).all()
        )
        return {"agents": [_agent_view(row) for row in rows]}

    @router.post("", status_code=status.HTTP_201_CREATED)
    async def create_agent(
        request: CreateAgentRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return {
            "agent": _agent_view(
                await _create_agent(session, principal, request)
            )
        }

    @router.get("/{agent_id}")
    async def get_agent(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return {"agent": _agent_view(await _owned_agent(session, principal, agent_id))}

    @router.patch("/{agent_id}")
    async def update_agent(
        agent_id: str,
        request: UpdateAgentRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        if request.name is not None:
            row.name = request.name.strip()
        if request.description is not None:
            row.description = request.description
        if "avatar" in request.model_fields_set:
            row.avatar_object_key = request.avatar
        if request.tags is not None:
            row.tags = request.tags
        if request.status is not None:
            row.status = request.status
        if "cave_id" in request.model_fields_set:
            if request.cave_id is not None:
                await _owned_cave(session, principal, request.cave_id)
            row.cave_id = request.cave_id
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"agent": _agent_view(row)}

    @router.post("/{agent_id}/move")
    async def move_agent(
        agent_id: str,
        request: MoveAgentRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await _owned_agent(session, principal, agent_id)
        if request.cave_id is not None:
            await _owned_cave(session, principal, request.cave_id)
        row.cave_id = request.cave_id
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True}

    @router.patch("/{agent_id}/config")
    async def configure_agent(
        agent_id: str,
        request: AgentConfigRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        if request.provider_id is not None:
            provider = await session.scalar(
                select(Provider).where(
                    Provider.id == request.provider_id,
                    Provider.user_id == principal.user_id,
                    Provider.is_archived.is_(False),
                )
            )
            if provider is None:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "供应商不存在")
        manifest = dict(row.manifest)
        config = dict(manifest.get("config", {}))
        config.update(request.settings)
        if request.model is not None:
            config["model"] = request.model
        if request.platform is not None:
            manifest["platform"] = request.platform
        manifest["config"] = config
        row.manifest = manifest
        if "provider_id" in request.model_fields_set:
            row.provider_id = request.provider_id
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True, "agent": _agent_view(row)}

    @router.get("/{agent_id}/skills")
    async def skills(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        skills_value = row.manifest.get("skills", [])
        return {"skills": skills_value if isinstance(skills_value, list) else []}

    @router.post("/{agent_id}/avatar")
    async def upload_avatar(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        avatar: Annotated[UploadFile, File()],
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        content = await _bounded_upload(avatar, max_upload_bytes)
        if not avatar.content_type or not avatar.content_type.startswith("image/"):
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "头像必须是图片")
        if artifacts is None:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "对象存储不可用")
        metadata = await artifacts.put(
            principal,
            namespace="agent-avatar",
            content=content,
            content_type=avatar.content_type,
        )
        row.avatar_object_key = metadata.identity.object_key
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {
            "success": True,
            "avatarUrl": f"/api/agents/{agent_id}/avatar/content",
        }

    @router.get("/{agent_id}/avatar/content")
    async def avatar_content(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> Response:
        row = await _owned_agent(session, principal, agent_id)
        if artifacts is None or not row.avatar_object_key:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "头像不存在")
        stored = await artifacts.get(
            principal, _identity_from_key(row.avatar_object_key)
        )
        return Response(stored.content, media_type=stored.metadata.content_type)

    @router.get("/{agent_id}/avatar/{filename}")
    async def legacy_avatar_content(
        agent_id: str,
        _filename: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> Response:
        """Preserve the authenticated legacy avatar URL shape."""

        row = await _owned_agent(session, principal, agent_id)
        if artifacts is None or not row.avatar_object_key:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "头像不存在")
        stored = await artifacts.get(
            principal, _identity_from_key(row.avatar_object_key)
        )
        return Response(stored.content, media_type=stored.metadata.content_type)

    @router.post("/{agent_id}/chat-assets", status_code=status.HTTP_201_CREATED)
    async def upload_chat_asset(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        image: Annotated[UploadFile, File()],
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        content = await _bounded_upload(image, max_upload_bytes)
        if not image.content_type or not image.content_type.startswith("image/"):
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "Only image uploads are supported")
        if artifacts is None:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "对象存储不可用")
        metadata = await artifacts.put(
            principal,
            namespace="chat-asset",
            content=content,
            content_type=image.content_type,
        )
        filename = f"{uuid.uuid4().hex}-{_safe_name(image.filename or 'image')}"
        token = uuid.uuid4().hex
        manifest = dict(row.manifest)
        assets = dict(manifest.get("chatAssets", {}))
        assets[filename] = {
            "objectKey": metadata.identity.object_key,
            "mimeType": image.content_type,
            "size": len(content),
            "originalName": image.filename or "image",
            "previewToken": token,
        }
        manifest["chatAssets"] = assets
        row.manifest = manifest
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {
            "success": True,
            "asset": {
                "filename": filename,
                "originalName": image.filename,
                "mimeType": image.content_type,
                "size": len(content),
                "relativePath": f".chat-assets/{filename}",
                "previewUrl": (
                    f"/api/agents/{agent_id}/chat-assets/{filename}?token={token}"
                ),
            },
        }

    @router.get("/{agent_id}/chat-assets/{filename}")
    async def chat_asset(
        agent_id: str,
        filename: str,
        token: str,
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> Response:
        row = await session.scalar(
            select(Agent).where(Agent.id == agent_id, Agent.status != "archived")
        )
        if row is None or artifacts is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "Chat asset not found")
        assets = row.manifest.get("chatAssets", {})
        item = assets.get(filename) if isinstance(assets, dict) else None
        if not isinstance(item, dict) or not hmac.compare_digest(
            str(item.get("previewToken", "")), token
        ):
            raise HTTPException(status.HTTP_404_NOT_FOUND, "Chat asset not found")
        stored = await artifacts.get(
            Principal(row.user_id), _identity_from_key(str(item["objectKey"]))
        )
        return Response(stored.content, media_type=stored.metadata.content_type)

    @router.post("/{agent_id}/skills", status_code=status.HTTP_201_CREATED)
    async def upload_skill(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        skill: Annotated[UploadFile, File()],
        name: Annotated[str | None, Form()] = None,
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        filename = _safe_name(skill.filename or "SKILL.md")
        extension = filename.rsplit(".", 1)[-1].lower()
        if extension not in {"md", "zip"}:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "Please upload a SKILL.md, .md, or .zip file",
            )
        content = await _bounded_upload(skill, max_upload_bytes)
        if artifacts is None:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "对象存储不可用")
        if extension == "zip":
            try:
                TransferService(
                    artifacts,
                    max_upload_bytes=max_upload_bytes,
                    max_archive_entries=1_000,
                    max_archive_uncompressed_bytes=max_upload_bytes,
                ).inspect_zip(content)
            except (ValueError, UnsafePathError) as error:
                raise HTTPException(
                    status.HTTP_400_BAD_REQUEST,
                    f"不安全或无效的技能压缩包: {error}",
                ) from error
        metadata = await artifacts.put(
            principal,
            namespace="agent-skill",
            content=content,
            content_type=skill.content_type or "application/octet-stream",
        )
        manifest = dict(row.manifest)
        skills_value = manifest.get("skills", [])
        skills = list(skills_value) if isinstance(skills_value, list) else []
        item = {
            "id": uuid.uuid4().hex,
            "name": (name or filename.rsplit(".", 1)[0]).strip(),
            "filename": filename,
            "objectKey": metadata.identity.object_key,
            "size": len(content),
            "archive": extension == "zip",
        }
        skills.append(item)
        manifest["skills"] = skills
        row.manifest = manifest
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True, "skill": item, "skills": skills}

    @router.post("/{agent_id}/skills/reference", status_code=status.HTTP_201_CREATED)
    async def add_skill_reference(
        agent_id: str,
        request: AddSkillReferenceRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        library_skill = await session.scalar(
            select(Skill).where(
                Skill.id == request.skill_id,
                Skill.user_id == principal.user_id,
            )
        )
        if library_skill is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "技能库中没有该技能")
        manifest = dict(row.manifest)
        skills_value = manifest.get("skills", [])
        skills = list(skills_value) if isinstance(skills_value, list) else []
        for entry in skills:
            if (
                isinstance(entry, dict)
                and str(entry.get("skillId", "")) == request.skill_id
            ):
                raise HTTPException(status.HTTP_409_CONFLICT, "该技能已挂载")
        skills.append(
            {
                "skillId": library_skill.id,
                "name": library_skill.name,
                "description": library_skill.description,
            }
        )
        manifest["skills"] = skills
        row.manifest = manifest
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True, "skills": skills}

    @router.delete("/{agent_id}/skills/reference/{skill_id}")
    async def remove_skill_reference(
        agent_id: str,
        skill_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        manifest = dict(row.manifest)
        skills_value = manifest.get("skills", [])
        skills = list(skills_value) if isinstance(skills_value, list) else []
        remaining = [
            entry
            for entry in skills
            if not (
                isinstance(entry, dict)
                and str(entry.get("skillId", "")) == skill_id
            )
        ]
        manifest["skills"] = remaining
        row.manifest = manifest
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True, "skills": remaining}

    @router.post("/{agent_id}/test")
    async def test_agent(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_agent(session, principal, agent_id)
        return {
            "success": True,
            "agentId": row.id,
            "platform": row.manifest.get("platform", "openclaw"),
            "providerConfigured": row.provider_id is not None,
        }

    @router.post("/{agent_id}/market")
    async def legacy_publish_market(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        source = await _owned_agent(session, principal, agent_id)
        market = (
            await session.scalar(
                select(MarketAgent).where(
                    MarketAgent.id == source.source_market_agent_id,
                    MarketAgent.owner_user_id == principal.user_id,
                )
            )
            if source.source_market_agent_id
            else None
        )
        now = datetime.now(UTC)
        if market is None:
            market = MarketAgent(
                id=uuid.uuid4().hex,
                name=source.name,
                description=source.description,
                owner_user_id=principal.user_id,
                latest_version=source.source_version,
                visibility="public",
                status="active",
                tags=list(source.tags),
                icon=source.avatar_object_key or "",
                cover_image="",
                download_count=0,
                rating=0,
                created_at=now,
                updated_at=now,
            )
            session.add(market)
            await session.flush()
            source.source_market_agent_id = market.id
            canonical = json.dumps(
                {
                    "name": source.name,
                    "description": source.description,
                    "manifest": source.manifest,
                    "tags": source.tags,
                    "workspaceSnapshotId": source.workspace_snapshot_id,
                },
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
            session.add(
                MarketAgentVersion(
                    id=uuid.uuid4().hex,
                    market_agent_id=market.id,
                    version=source.source_version,
                    manifest_object_key=(
                        f"market/{market.id}/{source.source_version}/manifest.json"
                    ),
                    source_snapshot_id=source.workspace_snapshot_id,
                    checksum=hashlib.sha256(canonical).hexdigest(),
                    changelog="Published through legacy Agent endpoint",
                    file_size=len(canonical),
                    created_at=now,
                )
            )
        else:
            market.status = "active"
            market.visibility = "public"
            market.updated_at = now
        source.updated_at = now
        await session.flush()
        return {"success": True, "marketAgentId": market.id}

    @router.delete("/{agent_id}/market")
    async def legacy_unpublish_market(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        source = await _owned_agent(session, principal, agent_id)
        market = (
            await session.scalar(
                select(MarketAgent).where(
                    MarketAgent.id == source.source_market_agent_id,
                    MarketAgent.owner_user_id == principal.user_id,
                )
            )
            if source.source_market_agent_id
            else None
        )
        if market is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "此 Agent 尚未上架到市场")
        market.status = "archived"
        market.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True}

    @router.post("/{agent_id}/avatar/generate", status_code=501)
    async def reserved_avatar(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        await _owned_agent(session, principal, agent_id)
        return {
            "message": "AI 头像生成功能即将接入固定 Agent 服务, 当前为预留接口",
            "reserved": True,
        }

    @router.delete("/{agent_id}")
    async def archive_agent(
        agent_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await _owned_agent(session, principal, agent_id)
        row.status = "archived"
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True}

    return router


async def _create_agent(
    session: AsyncSession,
    principal: Principal,
    request: CreateAgentRequest,
) -> Agent:
    now = datetime.now(UTC)
    row = Agent(
        id=uuid.uuid4().hex,
        user_id=principal.user_id,
        source_market_agent_id=request.source_market_agent_id,
        source_version=request.source_version,
        name=request.name.strip(),
        description=request.description,
        avatar_object_key=request.avatar,
        agent_key=_agent_key(request.name, uuid.uuid4().hex[:8]),
        status="idle",
        manifest=request.manifest,
        tags=request.tags,
        conversation_count=0,
        total_messages=0,
        created_at=now,
        updated_at=now,
    )
    session.add(row)
    await session.flush()
    return row


async def _owned_agent(
    session: AsyncSession,
    principal: Principal,
    agent_id: str,
) -> Agent:
    row = await session.scalar(
        select(Agent).where(
            Agent.id == agent_id,
            Agent.user_id == principal.user_id,
            Agent.status != "archived",
        )
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Agent不存在")
    return row


async def _owned_cave(
    session: AsyncSession,
    principal: Principal,
    cave_id: str,
) -> Cave:
    row = await session.scalar(
        select(Cave).where(
            Cave.id == cave_id,
            Cave.user_id == principal.user_id,
        )
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Agent窝不存在")
    return row


def _agent_key(name: str, suffix: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") or "agent"
    return f"{base[:180]}-{suffix}"


def _agent_view(row: Agent) -> dict[str, Any]:
    return {
        "id": row.id,
        "userId": row.user_id,
        "name": row.name,
        "description": row.description,
        "avatar": row.avatar_object_key,
        "tags": row.tags,
        "manifest": row.manifest,
        "sourceMarketAgentId": row.source_market_agent_id,
        "sourceVersion": row.source_version,
        "agentKey": row.agent_key,
        "status": row.status,
        "caveId": row.cave_id,
        "providerId": row.provider_id,
        "conversationCount": row.conversation_count,
        "totalMessages": row.total_messages,
        "lastActiveAt": row.last_active_at.isoformat() if row.last_active_at else None,
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


def _cave_view(row: Cave) -> dict[str, Any]:
    return {
        "id": row.id,
        "userId": row.user_id,
        "name": row.name,
        "color": row.color,
        "description": row.description,
        "sortOrder": row.sort_order,
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


async def _bounded_upload(upload: UploadFile, limit: int) -> bytes:
    content = await upload.read(limit + 1)
    if len(content) > limit:
        raise HTTPException(status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, "上传文件过大")
    if not content:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "上传文件为空")
    return content


def _safe_name(value: str) -> str:
    name = value.replace("\\", "/").rsplit("/", 1)[-1]
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name).strip("._")
    return cleaned[:200] or "file"


def _identity_from_key(value: str) -> ObjectIdentity:
    parts = value.split("/")
    if len(parts) != 4 or not parts[3].startswith("v"):
        raise HTTPException(status.HTTP_404_NOT_FOUND, "对象不存在")
    try:
        version = int(parts[3][1:])
    except ValueError as error:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "对象不存在") from error
    return ObjectIdentity(
        tenant_id=parts[0],
        namespace=parts[1],
        object_id=parts[2],
        version=version,
    )


def create_skills_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
    artifacts: ArtifactStore | None,
    max_upload_bytes: int,
) -> APIRouter:
    """User-scoped skill library: reusable SKILL.md / zip assets that agents
    reference by id."""

    authenticate = BearerPrincipal(jwt_settings)
    router = APIRouter(prefix="/api/skills", tags=["skills"])

    @router.get("")
    async def list_skills(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        rows = list(
            (
                await session.scalars(
                    select(Skill)
                    .where(Skill.user_id == principal.user_id)
                    .order_by(Skill.updated_at.desc(), Skill.id)
                )
            ).all()
        )
        return {
            "skills": [
                {
                    "id": row.id,
                    "name": row.name,
                    "description": row.description,
                    "filename": row.filename,
                    "size": row.size,
                    "archive": row.archive,
                    "version": row.version,
                    "createdAt": row.created_at.isoformat(),
                    "updatedAt": row.updated_at.isoformat(),
                }
                for row in rows
            ]
        }

    @router.post("", status_code=status.HTTP_201_CREATED)
    async def upload_skill(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        skill: Annotated[UploadFile, File()],
        name: Annotated[str | None, Form()] = None,
        description: Annotated[str | None, Form()] = None,
    ) -> dict[str, Any]:
        if artifacts is None:
            raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "对象存储不可用")
        filename = _safe_name(skill.filename or "SKILL.md")
        extension = filename.rsplit(".", 1)[-1].lower()
        if extension not in {"md", "zip"}:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "Please upload a SKILL.md, .md, or .zip file",
            )
        content = await _bounded_upload(skill, max_upload_bytes)
        if extension == "zip":
            try:
                TransferService(
                    artifacts,
                    max_upload_bytes=max_upload_bytes,
                    max_archive_entries=1_000,
                    max_archive_uncompressed_bytes=max_upload_bytes,
                ).inspect_zip(content)
            except (ValueError, UnsafePathError) as error:
                raise HTTPException(
                    status.HTTP_400_BAD_REQUEST,
                    f"不安全或无效的技能压缩包: {error}",
                ) from error
        metadata = await artifacts.put(
            principal,
            namespace="skill-library",
            content=content,
            content_type=skill.content_type or "application/octet-stream",
        )
        record = Skill(
            id=uuid.uuid4().hex,
            user_id=principal.user_id,
            name=(name or filename.rsplit(".", 1)[0]).strip()[:200],
            description=(description or "").strip(),
            filename=filename,
            object_key=metadata.identity.object_key,
            size=len(content),
            archive=extension == "zip",
            version=1,
            created_at=datetime.now(UTC),
            updated_at=datetime.now(UTC),
        )
        session.add(record)
        await session.flush()
        return {
            "success": True,
            "skill": {
                "id": record.id,
                "name": record.name,
                "description": record.description,
                "filename": record.filename,
                "size": record.size,
                "archive": record.archive,
                "version": record.version,
            },
        }

    @router.delete("/{skill_id}")
    async def delete_skill(
        skill_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await session.scalar(
            select(Skill).where(
                Skill.id == skill_id,
                Skill.user_id == principal.user_id,
            )
        )
        if row is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "技能不存在")
        if artifacts is not None:
            try:
                await artifacts.tombstone(
                    principal, _identity_from_key(row.object_key)
                )
            except Exception:  # noqa: BLE001 - 对象清理失败不阻塞删除记录
                pass
        await session.delete(row)
        await session.flush()
        return {"success": True}

    return router
