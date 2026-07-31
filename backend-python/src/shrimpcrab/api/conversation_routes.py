"""Durable legacy-compatible conversation and message routes."""

import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.models import ApiModel
from shrimpcrab.auth import AuthenticationError, JwtCodec
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import Agent, Conversation, Message
from shrimpcrab.principal import Principal

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]


class CreateConversationRequest(ApiModel):
    agent_instance_id: str = Field(min_length=1)
    title: str = Field(default="新对话", min_length=1, max_length=80)
    project_id: str | None = None


class RenameConversationRequest(ApiModel):
    title: str = Field(min_length=1, max_length=80)


class ConversationStateRequest(ApiModel):
    pinned: bool | None = None
    archived: bool | None = None


class CreateMessageRequest(ApiModel):
    role: Literal["user", "assistant", "system"]
    content: str = Field(min_length=1)
    metadata: dict[str, Any] = Field(default_factory=dict)


def create_conversation_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
) -> APIRouter:
    router = APIRouter(prefix="/api/conversations", tags=["conversations"])
    codec = JwtCodec(jwt_settings)

    def principal_from_header(
        authorization: Annotated[str | None, Header()] = None,
    ) -> Principal:
        if not authorization:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "未提供认证令牌")
        scheme, separator, token = authorization.partition(" ")
        if not separator or scheme.lower() != "bearer":
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "认证令牌格式错误")
        try:
            return codec.principal(token)
        except AuthenticationError as exc:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "无效或过期的令牌") from exc

    @router.get("")
    async def list_all(
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        rows = list(
            (
                await session.scalars(
                    select(Conversation)
                    .where(Conversation.user_id == principal.user_id)
                    .order_by(
                        Conversation.is_pinned.desc(),
                        Conversation.updated_at.desc(),
                        Conversation.id,
                    )
                    .limit(500)
                )
            ).all()
        )
        return {"conversations": [_conversation_view(row) for row in rows]}

    @router.post("", status_code=status.HTTP_201_CREATED)
    async def create(
        request: CreateConversationRequest,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        agent = await _owned_agent(session, principal, request.agent_instance_id)
        now = datetime.now(UTC)
        row = Conversation(
            id=uuid.uuid4().hex,
            user_id=principal.user_id,
            agent_id=agent.id,
            project_id=request.project_id,
            title=request.title.strip(),
            last_message="",
            message_count=0,
            is_pinned=False,
            is_archived=False,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        agent.conversation_count += 1
        await session.flush()
        return {"conversation": _conversation_view(row)}

    @router.get("/{conversation_id}/messages")
    async def messages(
        conversation_id: str,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        limit: Annotated[int, Query(ge=1, le=1000)] = 500,
        before: Annotated[str | None, Query()] = None,
    ) -> dict[str, Any]:
        await _owned_conversation(session, principal, conversation_id)
        statement = select(Message).where(Message.conversation_id == conversation_id)
        if before is not None:
            cursor = await session.scalar(
                select(Message).where(
                    Message.id == before,
                    Message.conversation_id == conversation_id,
                )
            )
            if cursor is None:
                raise HTTPException(status.HTTP_400_BAD_REQUEST, "无效的消息游标")
            statement = statement.where(
                (Message.created_at < cursor.created_at)
                | (
                    (Message.created_at == cursor.created_at)
                    & (Message.id < cursor.id)
                )
            )
        rows = list(
            (
                await session.scalars(
                    statement.order_by(Message.created_at.desc(), Message.id.desc())
                    .limit(limit)
                )
            ).all()
        )
        rows.reverse()
        return {"messages": [_message_view(row) for row in rows]}

    @router.post("/{conversation_id}/messages", status_code=status.HTTP_201_CREATED)
    async def add_message(
        conversation_id: str,
        request: CreateMessageRequest,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        conversation = await _owned_conversation(session, principal, conversation_id)
        now = datetime.now(UTC)
        row = Message(
            id=uuid.uuid4().hex,
            conversation_id=conversation.id,
            role=request.role,
            content=request.content,
            message_metadata=request.metadata,
            created_at=now,
        )
        session.add(row)
        conversation.last_message = request.content[:2_000]
        conversation.message_count += 1
        conversation.updated_at = now
        agent = await _owned_agent(session, principal, conversation.agent_id)
        agent.total_messages += 1
        agent.last_active_at = now
        await session.flush()
        return {"message": _message_view(row)}

    @router.get("/{conversation_id}/export")
    async def export(
        conversation_id: str,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        conversation = await _owned_conversation(session, principal, conversation_id)
        rows = list(
            (
                await session.scalars(
                    select(Message)
                    .where(Message.conversation_id == conversation.id)
                    .order_by(Message.created_at, Message.id)
                )
            ).all()
        )
        return {
            "sessionId": conversation.session_id,
            "conversation": _conversation_view(conversation),
            "messages": [_message_view(row) for row in rows],
            "exportedAt": datetime.now(UTC).isoformat(),
        }

    @router.patch("/{conversation_id}")
    async def rename(
        conversation_id: str,
        request: RenameConversationRequest,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        conversation = await _owned_conversation(session, principal, conversation_id)
        conversation.title = request.title.strip()
        conversation.updated_at = datetime.now(UTC)
        await session.flush()
        return {"conversation": _conversation_view(conversation)}

    @router.patch("/{conversation_id}/state")
    async def update_state(
        conversation_id: str,
        request: ConversationStateRequest,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        conversation = await _owned_conversation(session, principal, conversation_id)
        if request.pinned is not None:
            conversation.is_pinned = request.pinned
        if request.archived is not None:
            conversation.is_archived = request.archived
        conversation.updated_at = datetime.now(UTC)
        await session.flush()
        return {"conversation": _conversation_view(conversation)}

    @router.delete("/{conversation_id}")
    async def archive(
        conversation_id: str,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        conversation = await _owned_conversation(session, principal, conversation_id)
        # Preserve recoverability: the legacy DELETE contract maps to archival.
        conversation.is_archived = True
        conversation.updated_at = datetime.now(UTC)
        await session.flush()
        return {"success": True}

    @router.get("/{agent_id}")
    async def list_for_agent(
        agent_id: str,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        await _owned_agent(session, principal, agent_id)
        rows = list(
            (
                await session.scalars(
                    select(Conversation)
                    .where(
                        Conversation.user_id == principal.user_id,
                        Conversation.agent_id == agent_id,
                    )
                    .order_by(
                        Conversation.is_pinned.desc(),
                        Conversation.updated_at.desc(),
                        Conversation.id,
                    )
                )
            ).all()
        )
        return {"conversations": [_conversation_view(row) for row in rows]}

    return router


async def _owned_agent(
    session: AsyncSession,
    principal: Principal,
    agent_id: str,
) -> Agent:
    row = await session.scalar(
        select(Agent).where(
            Agent.id == agent_id,
            Agent.user_id == principal.user_id,
        )
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Agent不存在")
    return row


async def _owned_conversation(
    session: AsyncSession,
    principal: Principal,
    conversation_id: str,
) -> Conversation:
    row = await session.scalar(
        select(Conversation).where(
            Conversation.id == conversation_id,
            Conversation.user_id == principal.user_id,
        )
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "对话不存在")
    return row


def _conversation_view(row: Conversation) -> dict[str, Any]:
    return {
        "id": row.id,
        "userId": row.user_id,
        "agentInstanceId": row.agent_id,
        "projectId": row.project_id,
        "sessionId": row.session_id,
        "title": row.title,
        "lastMessage": row.last_message,
        "messageCount": row.message_count,
        "isPinned": row.is_pinned,
        "isArchived": row.is_archived,
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


def _message_view(row: Message) -> dict[str, Any]:
    return {
        "id": row.id,
        "conversationId": row.conversation_id,
        "role": row.role,
        "content": row.content,
        "metadata": row.message_metadata,
        "createdAt": row.created_at.isoformat(),
    }
