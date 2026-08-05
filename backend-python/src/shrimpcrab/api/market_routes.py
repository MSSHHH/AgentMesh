"""Marketplace routes backed by immutable published versions."""

import hashlib
import json
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import Field
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import (
    Agent,
    Cave,
    MarketAgent,
    MarketAgentVersion,
    Team,
    TeamMember,
)
from shrimpcrab.principal import Principal

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]


class PublishRequest(ApiModel):
    agent_instance_id: str
    name: str = Field(min_length=1, max_length=200)
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    visibility: Literal["public", "private"] = "public"
    version: str = "1.0.0"
    changelog: str = ""


class DuplicateChoice(ApiModel):
    role_code: str
    existing_agent_id: str
    mode: Literal["clone", "share-config"] = "share-config"


class AdoptTemplateRequest(ApiModel):
    team_name: str | None = None
    duplicate_choices: list[DuplicateChoice] = Field(default_factory=list)


_TEAM_TEMPLATES: tuple[dict[str, Any], ...] = (
    {
        "id": "tpl-ai-med-research-4oc",
        "name": "AI-Med 科研团队",
        "description": "四个 Agent 组成的医学科研流水线",
        "category": "科研",
        "platform": "openclaw",
        "color": "#10B981",
        "avatar": "/claw_profile/03.png",
        "tags": ["科研", "医学AI", "多Agent协作"],
        "members": [
            {
                "roleCode": "OC-PI",
                "name": "首席研究员 (PI)",
                "color": "#EF4444",
                "description": "统筹科研项目，制定研究方案与分工",
                "skills": ["科研统筹", "方案设计", "数据解读"],
            },
            {
                "roleCode": "OC-LIT",
                "name": "文献研究员 (LIT)",
                "color": "#3B82F6",
                "description": "检索与综述相关文献，提炼研究背景",
                "skills": ["文献检索", "综述撰写", "医学知识"],
            },
            {
                "roleCode": "OC-EXP",
                "name": "实验执行员 (EXP)",
                "color": "#F59E0B",
                "description": "设计与执行实验，收集并整理数据",
                "skills": ["实验设计", "数据采集", "结果分析"],
            },
            {
                "roleCode": "OC-WRT",
                "name": "论文写作员 (WRT)",
                "color": "#8B5CF6",
                "description": "撰写与润色论文，产出正式稿件",
                "skills": ["论文写作", "语言润色", "学术规范"],
            },
        ],
    },
    {
        "id": "tpl-superpowers-dev-3mix",
        "name": "Superpowers 软件开发团队",
        "description": "产品、开发和测试组成的软件交付团队",
        "category": "软件开发",
        "platform": "openclaw",
        "color": "#6366F1",
        "avatar": "/claw_profile/01.png",
        "tags": ["软件开发", "TDD", "多平台协作"],
        "members": [
            {
                "roleCode": "OC-CEO",
                "name": "CEO 产品经理",
                "color": "#EF4444",
                "description": "拆解需求，定义产品方案与验收标准",
                "skills": ["需求分析", "产品设计", "任务拆解"],
            },
            {
                "roleCode": "OCODE-DEV",
                "name": "全栈工程师",
                "color": "#3B82F6",
                "platform": "opencode",
                "description": "负责前后端开发与实现",
                "skills": ["全栈开发", "代码实现", "调试修复"],
            },
            {
                "roleCode": "HRM-QA",
                "name": "测试工程师",
                "color": "#10B981",
                "platform": "hermes",
                "description": "编写测试并验证交付质量",
                "skills": ["测试设计", "质量保障", "回归验证"],
            },
        ],
    },
)


def create_market_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
) -> APIRouter:
    router = APIRouter(prefix="/api/market", tags=["market"])
    authenticate = BearerPrincipal(jwt_settings)

    @router.get("")
    async def list_market(
        session: Annotated[AsyncSession, Depends(session_dependency)],
        market_status: Annotated[str, Query(alias="status")] = "active",
        visibility: str = "public",
        search: str = "",
        tags: str = "",
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> dict[str, Any]:
        statement = select(MarketAgent).where(
            MarketAgent.status == market_status,
            MarketAgent.visibility == visibility,
        )
        if search:
            pattern = f"%{search}%"
            statement = statement.where(
                or_(
                    MarketAgent.name.ilike(pattern),
                    MarketAgent.description.ilike(pattern),
                )
            )
        requested_tags = {item for item in tags.split(",") if item}
        rows = list(
            (
                await session.scalars(
                    statement.order_by(
                        MarketAgent.download_count.desc(), MarketAgent.created_at.desc()
                    )
                    .offset(offset)
                    .limit(limit)
                )
            ).all()
        )
        if requested_tags:
            rows = [row for row in rows if requested_tags.intersection(row.tags)]
        versions = {
            row.market_agent_id: row
            for row in (
                await session.scalars(
                    select(MarketAgentVersion).where(
                        MarketAgentVersion.market_agent_id.in_(
                            [row.id for row in rows]
                        ),
                        MarketAgentVersion.version.in_(
                            [row.latest_version for row in rows]
                        ),
                    )
                )
            ).all()
        }
        return {
            "agents": [
                _market_view(
                    row,
                    version_manifest=(
                        dict(versions[row.id].manifest or {})
                        if row.id in versions
                        else None
                    ),
                )
                for row in rows
            ]
        }

    @router.get("/coze")
    async def coze_market() -> dict[str, Any]:
        return {
            "agents": [],
            "runtime": {
                "available": False,
                "reason": "Coze catalog requires an explicitly configured adapter",
            },
        }

    @router.get("/team-templates")
    async def team_templates() -> dict[str, list[Any]]:
        return {"templates": [_template_view(item) for item in _TEAM_TEMPLATES]}

    @router.get("/team-templates/{template_id}")
    async def team_template(template_id: str) -> dict[str, Any]:
        return {"template": _template_view(_template(template_id))}

    @router.post("/clean")
    async def clean_market(
        _principal: Annotated[Principal, Depends(authenticate)],
    ) -> dict[str, Any]:
        # PostgreSQL foreign keys prevent the invalid orphan rows this legacy
        # maintenance endpoint used to remove. Keep the command as a safe no-op.
        return {"success": True, "deleted": 0, "errors": []}

    @router.post("/cache-icons")
    async def cache_icons(
        _principal: Annotated[Principal, Depends(authenticate)],
    ) -> dict[str, Any]:
        # Icons are immutable frontend assets or durable object references;
        # there is no process-local avatar cache in the Python backend.
        return {"success": True, "cached": 0, "failed": 0, "errors": []}

    @router.delete("/cache/{market_id}")
    async def clear_icon_cache(
        market_id: str,
        _principal: Annotated[Principal, Depends(authenticate)],
    ) -> dict[str, bool]:
        del market_id
        return {"success": True}

    @router.delete("/cache")
    async def clear_all_icon_cache(
        _principal: Annotated[Principal, Depends(authenticate)],
    ) -> dict[str, bool]:
        return {"success": True}

    @router.get("/{market_id}")
    async def get_market_agent(
        market_id: str,
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return {"agent": _market_view(await _public_market(session, market_id))}

    @router.get("/{market_id}/versions")
    async def versions(
        market_id: str,
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        await _public_market(session, market_id)
        rows = list(
            (
                await session.scalars(
                    select(MarketAgentVersion)
                    .where(MarketAgentVersion.market_agent_id == market_id)
                    .order_by(MarketAgentVersion.created_at.desc())
                )
            ).all()
        )
        return {"versions": [_version_view(row) for row in rows]}

    @router.post("/publish")
    async def publish(
        request: PublishRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        source = await _owned_agent(
            session, principal, request.agent_instance_id, lock=True
        )
        existing = await session.scalar(
            select(MarketAgent).where(
                MarketAgent.owner_user_id == principal.user_id,
                MarketAgent.id == source.source_market_agent_id,
            )
        )
        now = datetime.now(UTC)
        if existing is None:
            existing = MarketAgent(
                id=uuid.uuid4().hex,
                name=request.name.strip(),
                description=request.description,
                owner_user_id=principal.user_id,
                latest_version=request.version,
                visibility=request.visibility,
                status="active",
                tags=request.tags,
                icon=source.avatar_object_key or "",
                cover_image="",
                download_count=0,
                rating=0,
                created_at=now,
                updated_at=now,
            )
            session.add(existing)
            await session.flush()
            source.source_market_agent_id = existing.id
        else:
            existing.name = request.name.strip()
            existing.description = request.description
            existing.latest_version = request.version
            existing.visibility = request.visibility
            existing.status = "active"
            existing.tags = request.tags
            existing.updated_at = now
        duplicate = await session.scalar(
            select(MarketAgentVersion.id).where(
                MarketAgentVersion.market_agent_id == existing.id,
                MarketAgentVersion.version == request.version,
            )
        )
        if duplicate is not None:
            raise HTTPException(status.HTTP_409_CONFLICT, "该版本已经发布")
        canonical = json.dumps(
            {
                "agentId": source.id,
                "agentKey": source.agent_key,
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
        version = MarketAgentVersion(
            id=uuid.uuid4().hex,
            market_agent_id=existing.id,
            version=request.version,
            manifest_object_key=f"market/{existing.id}/{request.version}/manifest.json",
            source_snapshot_id=source.workspace_snapshot_id,
            checksum=hashlib.sha256(canonical).hexdigest(),
            changelog=request.changelog,
            file_size=len(canonical),
            manifest=json.loads(canonical),
            created_at=now,
        )
        session.add(version)
        source.source_version = request.version
        source.updated_at = now
        await session.flush()
        return {
            "success": True,
            "marketAgentId": existing.id,
            "version": _version_view(version),
        }

    @router.post("/{market_id}/download")
    async def download(
        market_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        market = await _public_market(session, market_id, lock=True)
        duplicate = await session.scalar(
            select(Agent).where(
                Agent.user_id == principal.user_id,
                Agent.source_market_agent_id == market.id,
                Agent.status != "archived",
            )
        )
        if duplicate is not None:
            return {"success": True, "agentId": duplicate.id, "duplicate": True}
        now = datetime.now(UTC)
        latest_version = await session.scalar(
            select(MarketAgentVersion).where(
                MarketAgentVersion.market_agent_id == market.id,
                MarketAgentVersion.version == market.latest_version,
            )
        )
        version_manifest = dict(latest_version.manifest or {}) if latest_version else {}
        agent_manifest = dict(version_manifest.get("manifest") or {})
        if agent_manifest.get("platform") == "a2a":
            # Remote A2A agents have no workspace; adopt the endpoint manifest
            # so the workflow engine can invoke them directly. Never publish
            # the owner's private API key to adopters.
            agent_manifest.pop("apiKey", None)
            agent_manifest.update(
                {
                    "marketAgentId": market.id,
                    "marketVersion": market.latest_version,
                }
            )
        else:
            agent_manifest = {
                "marketAgentId": market.id,
                "marketVersion": market.latest_version,
                "immutableSource": True,
            }
        agent = Agent(
            id=uuid.uuid4().hex,
            user_id=principal.user_id,
            source_market_agent_id=market.id,
            source_version=market.latest_version,
            name=market.name,
            description=market.description,
            avatar_object_key=market.icon or None,
            agent_key=f"market-{market.id[:12]}-{uuid.uuid4().hex[:8]}",
            status="idle",
            manifest=agent_manifest,
            tags=list(market.tags),
            conversation_count=0,
            total_messages=0,
            created_at=now,
            updated_at=now,
        )
        session.add(agent)
        market.download_count += 1
        market.updated_at = now
        await session.flush()
        return {"success": True, "agentId": agent.id, "duplicate": False}

    @router.post("/coze/{bot_id}/deploy")
    async def deploy_coze(
        bot_id: str,
        _principal: Annotated[Principal, Depends(authenticate)],
    ) -> dict[str, Any]:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            f"Coze adapter is not configured for bot {bot_id}",
        )

    @router.get("/team-templates/{template_id}/duplicates")
    async def template_duplicates(
        template_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        template = _template(template_id)
        role_codes = {str(item["roleCode"]) for item in template["members"]}
        rows = list(
            (
                await session.scalars(
                    select(Agent).where(
                        Agent.user_id == principal.user_id,
                        Agent.status != "archived",
                    )
                )
            ).all()
        )
        duplicates = [
            {
                "roleCode": row.manifest.get("templateRoleCode"),
                "templateName": template["name"],
                "existingAgentId": row.id,
                "existingAgentName": row.name,
            }
            for row in rows
            if row.manifest.get("templateId") == template_id
            and row.manifest.get("templateRoleCode") in role_codes
        ]
        return {"duplicates": duplicates}

    @router.post("/team-templates/{template_id}/adopt")
    async def adopt_template(
        template_id: str,
        body: AdoptTemplateRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        template = _template(template_id)
        choices = {item.role_code: item for item in body.duplicate_choices}
        now = datetime.now(UTC)
        cave = Cave(
            id=uuid.uuid4().hex,
            user_id=principal.user_id,
            name=(body.team_name or str(template["name"]))[:200],
            color=str(template["color"]),
            description=f"Adopted from {template_id}",
            sort_order=0,
            created_at=now,
            updated_at=now,
        )
        session.add(cave)
        await session.flush()
        agent_ids: list[str] = []
        for member in template["members"]:
            role_code = str(member["roleCode"])
            choice = choices.get(role_code)
            if choice is not None:
                existing = await _owned_agent(
                    session, principal, choice.existing_agent_id
                )
                if choice.mode == "share-config":
                    agent_ids.append(existing.id)
                    continue
            agent = Agent(
                id=uuid.uuid4().hex,
                user_id=principal.user_id,
                source_version="1.0.0",
                name=str(member["name"]),
                description=f"{template['name']} / {role_code}",
                avatar_object_key=str(template["avatar"]),
                agent_key=f"template-{template_id[-8:]}-{role_code.lower()}-{uuid.uuid4().hex[:6]}",
                status="idle",
                manifest={
                    "templateId": template_id,
                    "templateRoleCode": role_code,
                    "platform": member.get("platform", template["platform"]),
                    "color": member["color"],
                },
                tags=list(template["tags"]),
                cave_id=cave.id,
                conversation_count=0,
                total_messages=0,
                created_at=now,
                updated_at=now,
            )
            session.add(agent)
            await session.flush()
            agent_ids.append(agent.id)
        team = Team(
            id=uuid.uuid4().hex,
            user_id=principal.user_id,
            name=(body.team_name or str(template["name"]))[:200],
            description=str(template["description"]),
            orchestrator_agent_id=agent_ids[0] if agent_ids else None,
            manifest={"templateId": template_id, "immutableTemplate": True},
            status="idle",
            run_count=0,
            created_at=now,
            updated_at=now,
        )
        session.add(team)
        await session.flush()
        for index, agent_id in enumerate(agent_ids):
            session.add(
                TeamMember(
                    id=uuid.uuid4().hex,
                    team_id=team.id,
                    agent_id=agent_id,
                    role="orchestrator" if index == 0 else "member",
                    sort_order=index,
                    created_at=now,
                )
            )
        await session.flush()
        return {
            "success": True,
            "caveId": cave.id,
            "caveName": cave.name,
            "teamId": team.id,
            "agentIds": agent_ids,
            "message": "团队领养成功",
        }

    return router


async def _public_market(
    session: AsyncSession, market_id: str, *, lock: bool = False
) -> MarketAgent:
    statement = select(MarketAgent).where(
        MarketAgent.id == market_id,
        MarketAgent.status == "active",
        MarketAgent.visibility == "public",
    )
    if lock:
        statement = statement.with_for_update()
    row = await session.scalar(statement)
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "市场Agent不存在")
    return row


async def _owned_agent(
    session: AsyncSession,
    principal: Principal,
    agent_id: str,
    *,
    lock: bool = False,
) -> Agent:
    statement = select(Agent).where(
        Agent.id == agent_id,
        Agent.user_id == principal.user_id,
        Agent.status != "archived",
    )
    if lock:
        statement = statement.with_for_update()
    row = await session.scalar(statement)
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Agent不存在")
    return row


def _market_view(
    row: MarketAgent,
    *,
    version_manifest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    official = row.owner_user_id == "openclaw-official"
    published = version_manifest.get("manifest") if version_manifest else None
    agent_type = (
        "a2a"
        if isinstance(published, dict) and published.get("platform") == "a2a"
        else "workspace"
    )
    return {
        "id": row.id,
        "name": row.name,
        "description": row.description,
        "ownerUserId": row.owner_user_id,
        "latestVersion": row.latest_version,
        "visibility": row.visibility,
        "status": row.status,
        "tags": row.tags,
        "icon": row.icon,
        "coverImage": row.cover_image,
        "downloadCount": row.download_count,
        "rating": float(row.rating),
        "ownerUsername": "OpenClaw Official" if official else "",
        "hasWorkspace": official,
        "agentType": agent_type,
        "workspaceSize": 997 if official else 0,
        "cachedAvatarUrl": row.icon,
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


def _version_view(row: MarketAgentVersion) -> dict[str, Any]:
    return {
        "id": row.id,
        "marketAgentId": row.market_agent_id,
        "version": row.version,
        "checksum": row.checksum,
        "changelog": row.changelog,
        "fileSize": row.file_size,
        "sourceSnapshotId": row.source_snapshot_id,
        "createdAt": row.created_at.isoformat(),
    }


def _template(template_id: str) -> dict[str, Any]:
    for item in _TEAM_TEMPLATES:
        if item["id"] == template_id:
            return item
    raise HTTPException(status.HTTP_404_NOT_FOUND, f"团队模板不存在: {template_id}")


def _template_view(template: dict[str, Any]) -> dict[str, Any]:
    members = [dict(item) for item in template["members"]]
    return {
        **template,
        "members": members,
        "memberCount": len(members),
        "workflow": {
            "description": "模板成员按顺序协作",
            "stages": [str(item["name"]) for item in members],
        },
        "communication": {"mode": "durable workflow and artifacts"},
        "isolation": {"description": "每个 Agent 使用独立状态与快照"},
    }
