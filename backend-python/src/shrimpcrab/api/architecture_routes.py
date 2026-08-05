"""Tenant-scoped team architecture compatibility routes."""

import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import Agent, Team, TeamMember
from shrimpcrab.principal import Principal

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]


class TeamMemberInput(ApiModel):
    # Client-side member row id tolerated for API compatibility with the
    # legacy TypeScript backend (the Next.js client sends the full object).
    id: str | None = None
    agent_id: str
    role: str = "member"
    sort_order: int = 0


class TeamRequest(ApiModel):
    # Client-side identity/timestamps tolerated for API compatibility with the
    # legacy TypeScript backend (the Next.js client sends the full object).
    id: str | None = None
    user_id: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    status: str | None = None
    run_count: int | None = None
    name: str = Field(min_length=1, max_length=200)
    description: str = ""
    orchestrator_agent_id: str | None = None
    manifest: dict[str, Any] = Field(default_factory=dict)
    members: list[TeamMemberInput] = Field(default_factory=list)
    agents: list[dict[str, Any]] = Field(default_factory=list)
    nodes: list[dict[str, Any]] = Field(default_factory=list)
    edges: list[dict[str, Any]] = Field(default_factory=list)
    workflow_dsl: dict[str, Any] | None = None
    # 技能绑定：{skillId, nodes: ["all"] | [nodeId...]}
    skills: list[dict[str, Any]] | None = None


class TeamUpdateRequest(ApiModel):
    id: str | None = None
    user_id: str | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    status: str | None = None
    run_count: int | None = None
    name: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = None
    orchestrator_agent_id: str | None = None
    manifest: dict[str, Any] | None = None
    members: list[TeamMemberInput] | None = None
    agents: list[dict[str, Any]] | None = None
    nodes: list[dict[str, Any]] | None = None
    edges: list[dict[str, Any]] | None = None
    workflow_dsl: dict[str, Any] | None = None
    skills: list[dict[str, Any]] | None = None


def create_architecture_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
) -> APIRouter:
    router = APIRouter(tags=["architectures"])
    api = APIRouter(prefix="/api/architectures")
    authenticate = BearerPrincipal(jwt_settings)

    @api.get("")
    async def list_teams(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        rows = list(
            (
                await session.scalars(
                    select(Team)
                    .where(Team.user_id == principal.user_id, Team.status != "archived")
                    .order_by(Team.updated_at.desc(), Team.id)
                )
            ).all()
        )
        return {"architectures": await _team_views(session, rows)}

    @api.post("", status_code=status.HTTP_201_CREATED)
    async def create_team(
        request: TeamRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        await _validate_agents(
            session,
            principal,
            request.members,
            request.orchestrator_agent_id,
        )
        now = datetime.now(UTC)
        manifest = _legacy_manifest(
            request.manifest,
            agents=request.agents or None,
            nodes=request.nodes or None,
            edges=request.edges or None,
            workflow_dsl=request.workflow_dsl,
        )
        if request.skills is not None:
            manifest["skills"] = await _validate_team_skills(
                session, principal, request.skills
            )
        row = Team(
            id=uuid.uuid4().hex,
            user_id=principal.user_id,
            name=request.name.strip(),
            description=request.description,
            orchestrator_agent_id=request.orchestrator_agent_id,
            manifest=manifest,
            status="idle",
            run_count=0,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        await session.flush()
        await _replace_members(session, row.id, request.members)
        return {"architecture": await _team_view(session, row)}

    @api.get("/{team_id}")
    async def get_team(
        team_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return {
            "architecture": await _team_view(
                session, await _owned_team(session, principal, team_id)
            )
        }

    @api.patch("/{team_id}")
    async def update_team(
        team_id: str,
        request: TeamUpdateRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_team(session, principal, team_id)
        await _validate_agents(
            session,
            principal,
            request.members or [],
            request.orchestrator_agent_id
            if "orchestrator_agent_id" in request.model_fields_set
            else row.orchestrator_agent_id,
        )
        if request.name is not None:
            row.name = request.name.strip()
        if request.description is not None:
            row.description = request.description
        if "orchestrator_agent_id" in request.model_fields_set:
            row.orchestrator_agent_id = request.orchestrator_agent_id
        if request.manifest is not None or any(
            field in request.model_fields_set
            for field in ("agents", "nodes", "edges", "workflow_dsl")
        ):
            row.manifest = _legacy_manifest(
                request.manifest or dict(row.manifest),
                agents=request.agents,
                nodes=request.nodes,
                edges=request.edges,
                workflow_dsl=request.workflow_dsl,
            )
        if request.skills is not None:
            manifest = dict(row.manifest)
            manifest["skills"] = await _validate_team_skills(
                session, principal, request.skills
            )
            row.manifest = manifest
        if request.members is not None:
            await _replace_members(session, row.id, request.members)
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"architecture": await _team_view(session, row)}

    @api.delete("/{team_id}")
    async def archive_team(
        team_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await _owned_team(session, principal, team_id)
        row.status = "archived"
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True}

    @router.get("/architectures/{team_id}")
    async def legacy_get_team(
        team_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return {
            "architecture": await _team_view(
                session, await _owned_team(session, principal, team_id)
            )
        }

    @router.get("/architectures")
    async def legacy_list_teams(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return await list_teams(principal, session)

    @router.post("/architectures", status_code=status.HTTP_201_CREATED)
    async def legacy_create_team(
        request: TeamRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return await create_team(request, principal, session)

    @router.patch("/architectures/{team_id}")
    async def legacy_update_team(
        team_id: str,
        request: TeamUpdateRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return await update_team(team_id, request, principal, session)

    @router.delete("/architectures/{team_id}")
    async def legacy_archive_team(
        team_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        return await archive_team(team_id, principal, session)

    router.include_router(api)
    return router


async def _owned_team(
    session: AsyncSession, principal: Principal, team_id: str
) -> Team:
    row = await session.scalar(
        select(Team).where(
            Team.id == team_id,
            Team.user_id == principal.user_id,
            Team.status != "archived",
        )
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "团队不存在")
    return row


async def _validate_agents(
    session: AsyncSession,
    principal: Principal,
    members: list[TeamMemberInput],
    orchestrator_id: str | None,
) -> None:
    ids = {item.agent_id for item in members}
    if orchestrator_id:
        ids.add(orchestrator_id)
    if not ids:
        return
    owned = set(
        (
            await session.scalars(
                select(Agent.id).where(
                    Agent.id.in_(ids),
                    Agent.user_id == principal.user_id,
                    Agent.status != "archived",
                )
            )
        ).all()
    )
    if owned != ids:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "团队包含无权访问的 Agent")


async def _replace_members(
    session: AsyncSession, team_id: str, members: list[TeamMemberInput]
) -> None:
    existing = list(
        (await session.scalars(select(TeamMember).where(TeamMember.team_id == team_id))).all()
    )
    for row in existing:
        await session.delete(row)
    # Apply deletes before inserting replacements: team_members has a
    # UNIQUE(team_id, agent_id) constraint, so same-flush insert-then-delete
    # order would raise a UniqueViolation when members are unchanged.
    await session.flush()
    now = datetime.now(UTC)
    for member in members:
        session.add(
            TeamMember(
                id=uuid.uuid4().hex,
                team_id=team_id,
                agent_id=member.agent_id,
                role=member.role,
                sort_order=member.sort_order,
                created_at=now,
            )
        )
    await session.flush()


async def _team_view(session: AsyncSession, row: Team) -> dict[str, Any]:
    return (await _team_views(session, [row]))[0]


async def _team_views(session: AsyncSession, rows: list[Team]) -> list[dict[str, Any]]:
    if not rows:
        return []
    team_ids = [row.id for row in rows]
    all_members = list(
        (
            await session.scalars(
                select(TeamMember)
                .where(TeamMember.team_id.in_(team_ids))
                .order_by(TeamMember.team_id, TeamMember.sort_order, TeamMember.created_at)
            )
        ).all()
    )
    members_by_team: dict[str, list[TeamMember]] = {team_id: [] for team_id in team_ids}
    for member in all_members:
        members_by_team[member.team_id].append(member)
    agent_ids = {member.agent_id for member in all_members}
    agent_rows = {
        agent.id: agent
        for agent in (
            await session.scalars(select(Agent).where(Agent.id.in_(agent_ids)))
        ).all()
    }
    return [
        _render_team(row, members_by_team[row.id], agent_rows)
        for row in rows
    ]


def _render_team(
    row: Team,
    members: list[TeamMember],
    agent_rows: dict[str, Agent],
) -> dict[str, Any]:
    manifest = dict(row.manifest)
    legacy_agents = manifest.get("agents")
    if not isinstance(legacy_agents, list):
        legacy_agents = [
            {
                "id": item.agent_id,
                "name": agent_rows[item.agent_id].name,
                "role": item.role,
                "status": "standby",
                "isManager": item.role in {"manager", "orchestrator"},
                "linkedLobsterId": item.agent_id,
            }
            for item in members
            if item.agent_id in agent_rows
        ]
    result = {
        "id": row.id,
        "userId": row.user_id,
        "name": row.name,
        "description": row.description,
        "orchestratorAgentId": row.orchestrator_agent_id,
        "manifest": row.manifest,
        "status": row.status,
        "runCount": row.run_count,
        "members": [
            {
                "id": item.id,
                "agentId": item.agent_id,
                "role": item.role,
                "sortOrder": item.sort_order,
            }
            for item in members
        ],
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
        "agents": legacy_agents,
    }
    for key in ("nodes", "edges", "workflowDsl"):
        if key in manifest:
            result[key] = manifest[key]
    return result


def _legacy_manifest(
    manifest: dict[str, Any],
    *,
    agents: list[dict[str, Any]] | None,
    nodes: list[dict[str, Any]] | None,
    edges: list[dict[str, Any]] | None,
    workflow_dsl: dict[str, Any] | None,
) -> dict[str, Any]:
    result = dict(manifest)
    result.update(
        {
            key: value
            for key, value in (
                ("agents", agents),
                ("nodes", nodes),
                ("edges", edges),
                ("workflowDsl", workflow_dsl),
            )
            if value is not None
        }
    )
    return result


async def _validate_team_skills(
    session: AsyncSession,
    principal: Principal,
    skills: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Validate skill-library references and normalize the node scoping:
    ``nodes: []`` means all nodes, otherwise a list of node ids."""

    from shrimpcrab.persistence.control_plane import Skill

    validated: list[dict[str, Any]] = []
    for entry in skills:
        if not isinstance(entry, dict):
            continue
        skill_id = str(entry.get("skillId") or "")
        if not skill_id:
            continue
        library_skill = await session.scalar(
            select(Skill).where(
                Skill.id == skill_id,
                Skill.user_id == principal.user_id,
            )
        )
        if library_skill is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "技能库中没有该技能")
        nodes = entry.get("nodes")
        normalized_nodes: list[str] = []
        if nodes == "all" or not nodes:
            normalized_nodes = []
        elif isinstance(nodes, list):
            normalized_nodes = [str(node) for node in nodes]
        validated.append(
            {
                "skillId": library_skill.id,
                "name": library_skill.name,
                "description": library_skill.description,
                "nodes": normalized_nodes,
            }
        )
    return validated
