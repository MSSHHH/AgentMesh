"""Durable chat session state, events, and Agent invocation jobs."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.control_plane import Conversation, Message
from shrimpcrab.persistence.jobs import JobRepository
from shrimpcrab.persistence.workflow_models import ChatEvent, ChatSession
from shrimpcrab.principal import Principal


class ChatAccessError(LookupError):
    pass


class ChatRuntimeRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def start(
        self,
        principal: Principal,
        conversation: Conversation,
    ) -> ChatSession:
        self._require_conversation(principal, conversation)
        row = await self.session.scalar(
            select(ChatSession)
            .where(
                ChatSession.tenant_id == principal.user_id,
                ChatSession.conversation_id == conversation.id,
            )
            .with_for_update()
        )
        now = datetime.now(UTC)
        if row is None:
            row = ChatSession(
                id=uuid.uuid4().hex,
                tenant_id=principal.user_id,
                project_id=conversation.project_id,
                conversation_id=conversation.id,
                agent_id=conversation.agent_id,
                status="ready",
                next_event_sequence=1,
                created_at=now,
                updated_at=now,
            )
            self.session.add(row)
            await self.session.flush()
        elif row.status == "stopped":
            row.status = "ready"
            row.stopped_at = None
        conversation.session_id = row.id
        await self._append(row, "session.started", {"sessionId": row.id})
        return row

    async def submit_message(
        self,
        principal: Principal,
        session_id: str,
        *,
        content: str,
        metadata: dict[str, Any] | None = None,
    ) -> tuple[Message, str]:
        row = await self._owned_session(principal, session_id, lock=True)
        if row.status == "stopped":
            raise ValueError("chat session is stopped")
        conversation = await self.session.get(Conversation, row.conversation_id)
        if conversation is None:
            raise ChatAccessError("conversation is unavailable")
        now = datetime.now(UTC)
        message = Message(
            id=uuid.uuid4().hex,
            conversation_id=conversation.id,
            role="user",
            content=content,
            message_metadata=metadata or {},
            created_at=now,
        )
        self.session.add(message)
        conversation.last_message = content[:2_000]
        conversation.message_count += 1
        conversation.updated_at = now
        row.status = "queued"
        row.updated_at = now
        await self._append(
            row,
            "message.saved",
            {"messageId": message.id, "content": content},
        )
        job = await JobRepository(self.session).enqueue(
            principal,
            queue="workflow",
            kind="chat-agent-invocation",
            payload={
                "chatSessionId": row.id,
                "conversationId": row.conversation_id,
                "agentId": row.agent_id,
                "projectId": row.project_id,
                "messageId": message.id,
                "content": content,
            },
            max_attempts=3,
        )
        await self.session.flush()
        return message, job.id

    async def stop(self, principal: Principal, session_id: str) -> ChatSession:
        row = await self._owned_session(principal, session_id, lock=True)
        row.status = "stopped"
        row.stopped_at = datetime.now(UTC)
        row.updated_at = row.stopped_at
        await self._append(row, "session.stopped", {"sessionId": row.id})
        return row

    async def complete_invocation(
        self,
        principal: Principal,
        session_id: str,
        *,
        content: str,
        metadata: dict[str, Any] | None = None,
    ) -> Message:
        row = await self._owned_session(principal, session_id, lock=True)
        if row.status == "stopped":
            raise ValueError("chat session is stopped")
        conversation = await self.session.get(Conversation, row.conversation_id)
        if conversation is None:
            raise ChatAccessError("conversation is unavailable")
        now = datetime.now(UTC)
        message = Message(
            id=uuid.uuid4().hex,
            conversation_id=conversation.id,
            role="assistant",
            content=content,
            message_metadata=metadata or {},
            created_at=now,
        )
        self.session.add(message)
        conversation.last_message = content[:2_000]
        conversation.message_count += 1
        conversation.updated_at = now
        row.status = "ready"
        row.updated_at = now
        await self._append(
            row,
            "agent.output",
            {
                "messageId": message.id,
                "content": content,
                "metadata": metadata or {},
            },
        )
        await self._append(
            row,
            "invocation.completed",
            {"messageId": message.id},
        )
        return message

    async def fail_invocation(
        self,
        principal: Principal,
        session_id: str,
        *,
        error_code: str,
        message: str,
    ) -> ChatSession:
        row = await self._owned_session(principal, session_id, lock=True)
        if row.status != "stopped":
            row.status = "ready"
        row.updated_at = datetime.now(UTC)
        await self._append(
            row,
            "invocation.error",
            {
                "errorCode": error_code,
                "message": message[:2_000],
            },
        )
        return row

    async def replay(
        self,
        principal: Principal,
        session_id: str,
        *,
        after_sequence: int = 0,
        limit: int = 200,
    ) -> list[ChatEvent]:
        row = await self._owned_session(principal, session_id)
        return list(
            (
                await self.session.scalars(
                    select(ChatEvent)
                    .where(
                        ChatEvent.conversation_id == row.conversation_id,
                        ChatEvent.sequence > after_sequence,
                    )
                    .order_by(ChatEvent.sequence)
                    .limit(limit)
                )
            ).all()
        )

    async def _owned_session(
        self,
        principal: Principal,
        session_id: str,
        *,
        lock: bool = False,
    ) -> ChatSession:
        statement = select(ChatSession).where(
            ChatSession.id == session_id,
            ChatSession.tenant_id == principal.user_id,
        )
        if lock:
            statement = statement.with_for_update()
        row = await self.session.scalar(statement)
        if row is None:
            raise ChatAccessError("chat session is unavailable")
        return row

    async def _append(
        self,
        row: ChatSession,
        event_type: str,
        payload: dict[str, Any],
    ) -> ChatEvent:
        sequence = row.next_event_sequence
        event = ChatEvent(
            id=uuid.uuid4().hex,
            tenant_id=row.tenant_id,
            project_id=row.project_id,
            conversation_id=row.conversation_id,
            sequence=sequence,
            event_key=f"{event_type}:{sequence}",
            type=event_type,
            payload=payload,
        )
        row.next_event_sequence += 1
        self.session.add(event)
        await self.session.flush()
        return event

    @staticmethod
    def _require_conversation(
        principal: Principal,
        conversation: Conversation,
    ) -> None:
        if conversation.user_id != principal.user_id:
            raise ChatAccessError("conversation is unavailable")
