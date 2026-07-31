"""Authenticated source serving for asynchronous Project Memory curation."""

import hashlib
import hmac
from collections.abc import AsyncIterator, Callable
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, HTTPException, status
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.memory.gateway import canonical_outcome_text
from shrimpcrab.persistence.control_plane import Deliverable, Message
from shrimpcrab.persistence.workflow_models import WorkflowExecution

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]


def create_internal_memory_router(
    session_dependency: SessionDependency,
    *,
    service_token: SecretStr,
) -> APIRouter:
    router = APIRouter(tags=["internal-memory"])
    expected = f"Bearer {service_token.get_secret_value()}"

    async def authorize(
        authorization: Annotated[str | None, Header()] = None,
    ) -> None:
        if authorization is None or not hmac.compare_digest(authorization, expected):
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Unauthorized")

    @router.get(
        "/internal/v1/workflow-executions/{execution_id}/memory-sources/{source_id}"
    )
    async def source(
        execution_id: str,
        source_id: str,
        _authorized: Annotated[None, Depends(authorize)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        content: str | None = None
        if execution_id.startswith("chat:"):
            message_id = execution_id.rsplit(":", 1)[-1]
            message = await session.get(Message, message_id)
            if message is not None and message.role == "assistant":
                content = message.content
        elif execution_id.startswith("review:"):
            _, deliverable_id, review_status = execution_id.split(":", 2)
            deliverable = await session.get(Deliverable, deliverable_id)
            if deliverable is not None and deliverable.status == review_status:
                content = (
                    f"Deliverable {deliverable.id} review status: {review_status}"
                )
        elif execution_id.startswith("artifact:"):
            parts = execution_id.split(":", 4)
            if len(parts) == 5:
                _, _project_id, snapshot_id, operation = parts
                content = (
                    f"Project workspace snapshot {snapshot_id}; operation={operation}"
                )
        else:
            execution = await session.get(WorkflowExecution, execution_id)
            if execution is not None and execution.final_result is not None:
                content = canonical_outcome_text(execution.final_result)
        if content is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "memory source not found")
        digest = hashlib.sha256(content.encode()).hexdigest()
        return {
            "sourceId": source_id,
            "content": content,
            "contentHash": f"sha256:{digest}",
        }

    return router
