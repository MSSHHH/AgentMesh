"""Project durable internal workflow events into the legacy frontend contract."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.workflow_models import (
    WorkflowEventDelta,
    WorkflowExecutionEvent,
    WorkflowExecutionStatus,
    WorkflowNodeExecutionStatus,
    WorkflowNodeStateSummary,
)
from shrimpcrab.persistence.workflow_models import (
    WorkflowActivation,
    WorkflowDefinitionSnapshot,
    WorkflowEvent,
    WorkflowExecution,
)
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.runtime import WorkflowAccessError


class WorkflowEventProjector:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def project(
        self,
        principal: Principal,
        event: WorkflowEvent,
    ) -> WorkflowEventDelta:
        execution = await self.session.scalar(
            select(WorkflowExecution).where(
                WorkflowExecution.id == event.execution_id,
                WorkflowExecution.tenant_id == principal.user_id,
            )
        )
        if execution is None:
            raise WorkflowAccessError("workflow event not found")
        snapshot = await self.session.get(
            WorkflowDefinitionSnapshot,
            execution.definition_snapshot_id,
        )
        if snapshot is None:
            raise RuntimeError("workflow definition snapshot is missing")
        activations = list(
            (
                await self.session.scalars(
                    select(WorkflowActivation)
                    .where(WorkflowActivation.execution_id == execution.id)
                    .order_by(WorkflowActivation.node_id, WorkflowActivation.ordinal)
                )
            ).all()
        )
        node_states = _node_states(snapshot.dsl, activations)
        current = [state.node_id for state in node_states if state.status in {"ready", "running"}]
        return WorkflowEventDelta(
            execution_id=execution.id,
            user_id=execution.tenant_id,
            project_id=execution.project_id,
            workflow_name=snapshot.name,
            status=_legacy_execution_status(execution.status),
            current_node_ids=current,
            event=WorkflowExecutionEvent(
                id=event.id,
                timestamp=event.created_at,
                type=_legacy_event_type(event.type),
                node_id=event.node_id,
                message=_message(event),
                details=dict(event.payload),
                sequence=event.sequence,
            ),
            node_states=node_states,
            final_output=_final_output(execution.final_result),
            error=execution.error_detail,
        )


def _node_states(
    dsl: dict[str, Any],
    activations: list[WorkflowActivation],
) -> list[WorkflowNodeStateSummary]:
    by_node: dict[str, list[WorkflowActivation]] = defaultdict(list)
    for activation in activations:
        by_node[activation.node_id].append(activation)
    result: list[WorkflowNodeStateSummary] = []
    for raw in dsl.get("nodes", []):
        if not isinstance(raw, dict):
            continue
        node_id = str(raw.get("id", ""))
        visits = by_node[node_id]
        latest = visits[-1] if visits else None
        result.append(
            WorkflowNodeStateSummary(
                node_id=node_id,
                type=raw.get("type", "agent"),
                label=str(raw.get("label", node_id)),
                status=_legacy_node_status(latest.status if latest is not None else "pending"),
                agent_instance_id=raw.get("agentInstanceId"),
                agent_name=raw.get("agentName"),
                kind=raw.get("kind"),
                task=_activation_task(latest),
                started_at=latest.started_at if latest is not None else None,
                completed_at=latest.completed_at if latest is not None else None,
                run_count=len(visits),
                error=latest.error_code if latest is not None else None,
            )
        )
    return result


def _activation_task(activation: WorkflowActivation | None) -> str | None:
    if activation is None or not activation.input:
        return None
    task = activation.input.get("task")
    return str(task) if task is not None else None


def _legacy_execution_status(value: str) -> WorkflowExecutionStatus:
    if value == "interrupted":
        return "interrupted"
    if value == "paused":
        return "paused"
    if value == "queued":
        return "queued"
    if value in {"running", "cancelling"}:
        return "running"
    if value == "succeeded":
        return "succeeded"
    if value == "cancelled":
        return "cancelled"
    return "failed"


def _legacy_node_status(value: str) -> WorkflowNodeExecutionStatus:
    if value == "pending":
        return "pending"
    if value == "ready":
        return "ready"
    if value == "running":
        return "running"
    if value == "succeeded":
        return "succeeded"
    if value == "cancelled":
        return "skipped"
    return "failed"


def _legacy_event_type(value: str) -> str:
    return value.replace(".", "_").replace("-", "_")


def _message(event: WorkflowEvent) -> str:
    message = event.payload.get("message")
    if isinstance(message, str) and message:
        return message
    return event.type.replace(".", " ")


def _final_output(value: dict[str, Any] | None) -> str | None:
    if value is None:
        return None
    for key in ("text", "finalOutput", "output"):
        candidate = value.get(key)
        if isinstance(candidate, str):
            return candidate
    return None


def _event_timestamp(event: WorkflowEvent) -> datetime:
    """Typed seam retained for projectors that override timestamp sources."""
    return event.created_at
