"""Transaction-scoped outbox writer."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.durability_models import OutboxEvent
from shrimpcrab.principal import Principal


class OutboxWriter:
    """Stage events in the caller's existing authoritative transaction."""

    async def enqueue(
        self,
        session: AsyncSession,
        principal: Principal,
        *,
        aggregate_type: str,
        aggregate_id: str,
        topic: str,
        payload: dict[str, Any],
        dedupe_key: str,
        headers: dict[str, Any] | None = None,
    ) -> OutboxEvent:
        if not aggregate_type or not aggregate_id or not topic or not dedupe_key:
            raise ValueError("aggregate, topic, and dedupe_key are required")
        event = OutboxEvent(
            id=uuid.uuid4().hex,
            tenant_id=principal.user_id,
            aggregate_type=aggregate_type,
            aggregate_id=aggregate_id,
            topic=topic,
            payload=payload,
            headers=headers or {},
            dedupe_key=dedupe_key,
        )
        # OutboxEvent deliberately has no commit method: the caller's session owns atomicity.
        session.add(event)
        await session.flush()
        return event
