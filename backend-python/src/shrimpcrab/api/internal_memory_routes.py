"""Authenticated source serving for asynchronous Project Memory curation."""

import hashlib
import hmac
from collections.abc import AsyncIterator, Callable
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, HTTPException, status
from pydantic import SecretStr
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.memory.gateway import canonical_outcome_text
from shrimpcrab.persistence.control_plane import Deliverable, Message
from shrimpcrab.persistence.workflow_models import (
    WorkflowActivation,
    WorkflowExecution,
)
from shrimpcrab.workflow.knowledge import (
    WorkflowKnowledgeEvidence,
    render_workflow_knowledge_source,
)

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

    @router.get("/internal/v1/workflow-executions/{execution_id}/memory-sources/{source_id}")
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
                content = f"Deliverable {deliverable.id} review status: {review_status}"
        elif execution_id.startswith("artifact:"):
            parts = execution_id.split(":", 4)
            if len(parts) == 5:
                _, _project_id, snapshot_id, operation = parts
                content = f"Project workspace snapshot {snapshot_id}; operation={operation}"
        else:
            execution = await session.get(WorkflowExecution, execution_id)
            if execution is not None and execution.final_result is not None:
                memory_knowledge = execution.final_result.get("memoryKnowledge")
                expected_source_id = f"workflow:{execution_id}:knowledge"
                if source_id == expected_source_id and isinstance(memory_knowledge, dict):
                    activation_ids = memory_knowledge.get("activationIds")
                    if isinstance(activation_ids, list) and all(
                        isinstance(item, str) for item in activation_ids
                    ):
                        rows = list(
                            await session.scalars(
                                select(WorkflowActivation).where(
                                    WorkflowActivation.execution_id == execution_id,
                                    WorkflowActivation.id.in_(activation_ids),
                                    WorkflowActivation.status == "succeeded",
                                )
                            )
                        )
                        by_id = {row.id: row for row in rows}
                        evidence = [
                            WorkflowKnowledgeEvidence(
                                activation_id=row.id,
                                node_id=row.node_id,
                                ordinal=row.ordinal,
                                text=str((row.output or {}).get("text", "")),
                            )
                            for activation_id in activation_ids
                            if (row := by_id.get(activation_id)) is not None
                            and (row.output or {}).get("text")
                        ]
                        if evidence:
                            content = render_workflow_knowledge_source(
                                task=str((execution.input or {}).get("task", "")),
                                summary=(
                                    memory_knowledge.get("summary")
                                    if isinstance(memory_knowledge.get("summary"), str)
                                    else None
                                ),
                                evidence=evidence,
                            )
                elif source_id == f"workflow:{execution_id}:result":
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
