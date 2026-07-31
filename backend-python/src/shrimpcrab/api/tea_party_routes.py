"""Durable tea-party compatibility routes with deterministic fallback behavior."""

import re
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any, Protocol

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import Agent
from shrimpcrab.persistence.workflow_models import TeaPartySession
from shrimpcrab.principal import Principal

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]
_STOP = re.compile(r"(停止|结束|stop|end\s+topic)", re.IGNORECASE)


class TeaPartyBackend(Protocol):
    async def turn(
        self,
        principal: Principal,
        agent: Agent,
        *,
        prompt: str,
        context: dict[str, Any],
    ) -> str: ...


class TeaPartyMember(ApiModel):
    id: str
    name: str
    role: str = ""
    description: str = ""


class TeaPartyTurnRequest(ApiModel):
    agent_id: str
    prompt: str = Field(min_length=1)
    session_name: str | None = None
    topic: str | None = None
    members: list[TeaPartyMember] = Field(default_factory=list)
    messages: list[dict[str, Any]] = Field(default_factory=list)
    whiteboard_notes: list[dict[str, Any]] = Field(default_factory=list)


class TeaPartyMessageRequest(ApiModel):
    session_name: str = ""
    user_message: dict[str, Any]
    members: list[TeaPartyMember] = Field(default_factory=list)
    messages: list[dict[str, Any]] = Field(default_factory=list)
    whiteboard_notes: list[dict[str, Any]] = Field(default_factory=list)


def create_tea_party_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
    backend: TeaPartyBackend | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/api/agents/tea-party", tags=["tea-party"])
    authenticate = BearerPrincipal(jwt_settings)

    @router.post("/turn")
    async def turn(
        body: TeaPartyTurnRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        agent = await _owned_agent(session, principal, body.agent_id)
        if backend is None:
            content = (
                f"{agent.name}: 已收到“{body.prompt.strip()}”。"
                "当前运行适配器不可用, 本轮已进入安全降级模式。"
            )
        else:
            content = await backend.turn(
                principal,
                agent,
                prompt=body.prompt.strip(),
                context={
                    "sessionName": body.session_name,
                    "topic": body.topic,
                    "members": [item.model_dump(by_alias=True) for item in body.members],
                    "messages": body.messages[-8:],
                    "whiteboardNotes": body.whiteboard_notes[-10:],
                },
            )
        return {
            "agent": {
                "id": agent.id,
                "name": agent.name,
                "platform": agent.manifest.get("platform", "openclaw"),
            },
            "content": content or f"{agent.name} 没有返回内容。",
        }

    @router.post("/sessions/{external_session_id}/messages")
    async def send_message(
        external_session_id: str,
        body: TeaPartyMessageRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _session(
            session, principal, external_session_id, create=True, lock=True
        )
        assert row is not None
        member_ids = {item.id for item in body.members}
        await _owned_agents(session, principal, member_ids)
        content = str(body.user_message.get("content", "")).strip()
        if not content:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST, "userMessage.content is required"
            )
        now = datetime.now(UTC)
        row.name = body.session_name or row.name
        row.members = [item.model_dump(by_alias=True) for item in body.members]
        row.messages = _merge_records(
            list(row.messages),
            body.messages,
            [dict(body.user_message)],
            limit=160,
        )
        row.whiteboard_notes = _merge_records(
            list(row.whiteboard_notes), body.whiteboard_notes, limit=80
        )
        if _STOP.search(content):
            row.active = False
            row.stop_requested = True
            row.running_agents = []
            row.run_logs = _append_log(
                row, external_session_id, "茶话会", "success", "话题已停止"
            )
        elif not body.members:
            row.active = False
            row.run_logs = _append_log(
                row,
                external_session_id,
                "茶话会",
                "error",
                "当前没有参会 Agent, 已等待邀请成员",
            )
        else:
            speaker = body.members[0]
            row.active = True
            row.stop_requested = False
            row.running_agents = [speaker.name]
            row.run_logs = _append_log(
                row,
                external_session_id,
                speaker.name,
                "running",
                f"{speaker.name}正在输入",
            )
            agent = await _owned_agent(session, principal, speaker.id)
            reply = (
                await backend.turn(
                    principal,
                    agent,
                    prompt=content,
                    context={
                        "sessionName": row.name,
                        "members": row.members,
                        "messages": row.messages[-8:],
                        "whiteboardNotes": row.whiteboard_notes[-10:],
                    },
                )
                if backend is not None
                else f"{speaker.name}: 已收到。当前为安全降级回复, 稍后可继续这个话题。"
            )
            row.messages = _merge_records(
                list(row.messages),
                [
                    {
                        "id": f"msg-{uuid.uuid4().hex}",
                        "sessionId": external_session_id,
                        "senderId": speaker.id,
                        "senderName": speaker.name,
                        "content": reply,
                        "timestamp": now.isoformat(),
                    }
                ],
                limit=160,
            )
            row.round += 1
            row.active = False
            row.running_agents = []
            row.run_logs = _append_log(
                row,
                external_session_id,
                speaker.name,
                "success",
                f"{speaker.name} 已回复",
            )
        row.updated_at = now
        await session.flush()
        return _view(row)

    @router.get("/sessions/{external_session_id}")
    async def get_session(
        external_session_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _session(session, principal, external_session_id)
        return _view(row) if row is not None else _empty(external_session_id)

    @router.post("/sessions/{external_session_id}/stop")
    async def stop_session(
        external_session_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _session(session, principal, external_session_id, lock=True)
        if row is None:
            return _empty(external_session_id)
        row.active = False
        row.stop_requested = True
        row.running_agents = []
        row.run_logs = _append_log(
            row, external_session_id, "茶话会", "success", "话题已停止"
        )
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return _view(row)

    return router


async def _session(
    session: AsyncSession,
    principal: Principal,
    external_id: str,
    *,
    create: bool = False,
    lock: bool = False,
) -> TeaPartySession | None:
    statement = select(TeaPartySession).where(
        TeaPartySession.tenant_id == principal.user_id,
        TeaPartySession.external_session_id == external_id,
    )
    if lock:
        statement = statement.with_for_update()
    row = await session.scalar(statement)
    if row is None and create:
        now = datetime.now(UTC)
        row = TeaPartySession(
            id=uuid.uuid4().hex,
            tenant_id=principal.user_id,
            external_session_id=external_id,
            name="",
            topic="",
            active=False,
            stop_requested=False,
            round=0,
            members=[],
            messages=[],
            whiteboard_notes=[],
            running_agents=[],
            run_logs=[],
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        await session.flush()
    return row


async def _owned_agent(
    session: AsyncSession, principal: Principal, agent_id: str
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


async def _owned_agents(
    session: AsyncSession, principal: Principal, agent_ids: set[str]
) -> None:
    if not agent_ids:
        return
    found = set(
        (
            await session.scalars(
                select(Agent.id).where(
                    Agent.id.in_(agent_ids),
                    Agent.user_id == principal.user_id,
                    Agent.status != "archived",
                )
            )
        ).all()
    )
    if found != agent_ids:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "参会 Agent 不存在")


def _merge_records(
    current: list[dict[str, Any]],
    *groups: list[dict[str, Any]],
    limit: int,
) -> list[dict[str, Any]]:
    by_id: dict[str, dict[str, Any]] = {}
    anonymous: list[dict[str, Any]] = []
    for item in [*current, *(value for group in groups for value in group)]:
        key = str(item.get("id", ""))
        if key:
            by_id[key] = item
        else:
            anonymous.append(item)
    return [*by_id.values(), *anonymous][-limit:]


def _append_log(
    row: TeaPartySession,
    session_id: str,
    agent_name: str,
    log_status: str,
    message: str,
) -> list[dict[str, Any]]:
    return [
        *row.run_logs,
        {
            "id": f"log-{uuid.uuid4().hex}",
            "sessionId": session_id,
            "agentName": agent_name,
            "status": log_status,
            "message": message,
            "timestamp": datetime.now(UTC).isoformat(),
        },
    ][-100:]


def _view(row: TeaPartySession) -> dict[str, Any]:
    return {
        "sessionId": row.external_session_id,
        "sessionName": row.name,
        "active": row.active,
        "stopRequested": row.stop_requested,
        "round": row.round,
        "members": row.members,
        "messages": row.messages,
        "whiteboardNotes": row.whiteboard_notes,
        "runLogs": row.run_logs,
        "runningAgents": row.running_agents,
        "updatedAt": row.updated_at.isoformat(),
    }


def _empty(session_id: str) -> dict[str, Any]:
    return {
        "sessionId": session_id,
        "sessionName": "",
        "active": False,
        "stopRequested": False,
        "round": 0,
        "members": [],
        "messages": [],
        "whiteboardNotes": [],
        "runLogs": [],
        "runningAgents": [],
        "updatedAt": datetime.now(UTC).isoformat(),
    }
