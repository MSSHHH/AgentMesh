"""Bounded event cleanup that honors every active replay lease."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.workflow_models import (
    ChatEvent,
    EventReplayCursor,
    WorkflowEvent,
)
from shrimpcrab.principal import Principal


@dataclass(frozen=True, slots=True)
class RetentionResult:
    workflow_events: int
    chat_events: int
    expired_cursors: int


class EventRetentionRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def register(
        self,
        principal: Principal,
        *,
        channel: str,
        stream_id: str,
        subscriber_id: str,
        after_sequence: int,
        lease_seconds: int = 120,
        project_id: str | None = None,
        conversation_id: str | None = None,
    ) -> EventReplayCursor:
        if channel not in {"workflow", "chat"}:
            raise ValueError("unsupported replay channel")
        if after_sequence < 0 or lease_seconds < 1:
            raise ValueError("invalid replay cursor")
        cursor = await self.session.scalar(
            select(EventReplayCursor)
            .where(
                EventReplayCursor.tenant_id == principal.user_id,
                EventReplayCursor.channel == channel,
                EventReplayCursor.stream_id == stream_id,
                EventReplayCursor.subscriber_id == subscriber_id,
            )
            .with_for_update()
        )
        now = datetime.now(UTC)
        if cursor is None:
            cursor = EventReplayCursor(
                id=uuid.uuid4().hex,
                tenant_id=principal.user_id,
                channel=channel,
                stream_id=stream_id,
                subscriber_id=subscriber_id,
                project_id=project_id,
                conversation_id=conversation_id,
                after_sequence=after_sequence,
                expires_at=now + timedelta(seconds=lease_seconds),
            )
            self.session.add(cursor)
        else:
            cursor.after_sequence = max(cursor.after_sequence, after_sequence)
            cursor.expires_at = now + timedelta(seconds=lease_seconds)
            cursor.updated_at = now
        await self.session.flush()
        return cursor

    async def cleanup(
        self,
        *,
        older_than: datetime,
        batch_size: int = 1_000,
        now: datetime | None = None,
    ) -> RetentionResult:
        if batch_size < 1:
            raise ValueError("retention batch size must be positive")
        current = now or datetime.now(UTC)
        expired_ids = list(
            (
                await self.session.scalars(
                    select(EventReplayCursor.id)
                    .where(EventReplayCursor.expires_at <= current)
                    .limit(batch_size)
                )
            ).all()
        )
        if expired_ids:
            await self.session.execute(
                delete(EventReplayCursor).where(EventReplayCursor.id.in_(expired_ids))
            )
        workflow_ids = await self._eligible_workflow_ids(
            older_than=older_than,
            now=current,
            limit=batch_size,
        )
        if workflow_ids:
            await self.session.execute(
                delete(WorkflowEvent).where(WorkflowEvent.id.in_(workflow_ids))
            )
        remaining = max(0, batch_size - len(workflow_ids))
        chat_ids = await self._eligible_chat_ids(
            older_than=older_than,
            now=current,
            limit=remaining,
        )
        if chat_ids:
            await self.session.execute(delete(ChatEvent).where(ChatEvent.id.in_(chat_ids)))
        await self.session.flush()
        return RetentionResult(len(workflow_ids), len(chat_ids), len(expired_ids))

    async def _eligible_workflow_ids(
        self,
        *,
        older_than: datetime,
        now: datetime,
        limit: int,
    ) -> list[str]:
        active_floor = (
            select(func.min(EventReplayCursor.after_sequence))
            .where(
                EventReplayCursor.channel == "workflow",
                EventReplayCursor.stream_id == WorkflowEvent.execution_id,
                EventReplayCursor.expires_at > now,
            )
            .correlate(WorkflowEvent)
            .scalar_subquery()
        )
        return list(
            (
                await self.session.scalars(
                    select(WorkflowEvent.id)
                    .where(
                        WorkflowEvent.created_at < older_than,
                        WorkflowEvent.sequence <= func.coalesce(
                            active_floor,
                            WorkflowEvent.sequence,
                        ),
                    )
                    .order_by(WorkflowEvent.created_at, WorkflowEvent.id)
                    .limit(limit)
                )
            ).all()
        )

    async def _eligible_chat_ids(
        self,
        *,
        older_than: datetime,
        now: datetime,
        limit: int,
    ) -> list[str]:
        if limit < 1:
            return []
        active_floor = (
            select(func.min(EventReplayCursor.after_sequence))
            .where(
                EventReplayCursor.channel == "chat",
                EventReplayCursor.stream_id == ChatEvent.conversation_id,
                EventReplayCursor.expires_at > now,
            )
            .correlate(ChatEvent)
            .scalar_subquery()
        )
        return list(
            (
                await self.session.scalars(
                    select(ChatEvent.id)
                    .where(
                        ChatEvent.created_at < older_than,
                        ChatEvent.sequence <= func.coalesce(
                            active_floor,
                            ChatEvent.sequence,
                        ),
                    )
                    .order_by(ChatEvent.created_at, ChatEvent.id)
                    .limit(limit)
                )
            ).all()
        )
