"""Legacy-compatible workflow generation and execution HTTP routes."""

import hashlib
import json
import uuid
from collections.abc import AsyncIterator, Callable
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query, status
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.models import ApiModel
from shrimpcrab.api.workflow_models import WorkflowInterruptResponse
from shrimpcrab.auth import AuthenticationError, JwtCodec
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.workflow_models import (
    WorkflowDefinitionSnapshot,
    WorkflowEvent,
    WorkflowExecution,
    WorkflowInterrupt,
)
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.compiler import WorkflowCompiler
from shrimpcrab.workflow.dsl_validation import DslValidationError, validate_workflow_dsl
from shrimpcrab.workflow.results import NodeResultEnvelope
from shrimpcrab.workflow.runtime import (
    DuplicateInterruptResponseError,
    WorkflowAccessError,
    WorkflowRuntimeRepository,
)

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]


class AvailableAgent(ApiModel):
    id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    role: str | None = None
    description: str | None = None
    tags: list[str] | None = None


class GenerateDslRequest(ApiModel):
    prompt: str = Field(min_length=1)
    available_agents: list[AvailableAgent] = Field(default_factory=list)


class ExecuteWorkflowRequest(ApiModel):
    workflow_dsl: dict[str, Any]
    task: str = Field(min_length=1)
    architecture_id: str | None = None
    project_id: str | None = None
    conversation_id: str | None = None
    dry_run: bool = False


class _UnusedExecutor:
    async def execute(self, _invocation: Any) -> NodeResultEnvelope:
        raise RuntimeError("executor is not used while parsing DSL")


def create_workflow_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
) -> APIRouter:
    router = APIRouter(prefix="/api/workflows", tags=["workflows"])
    codec = JwtCodec(jwt_settings)

    def principal_from_header(
        authorization: Annotated[str | None, Header()] = None,
    ) -> Principal:
        if not authorization:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "未提供认证令牌")
        scheme, separator, token = authorization.partition(" ")
        if not separator or scheme.lower() != "bearer" or not token:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "认证令牌格式错误")
        try:
            return codec.principal(token)
        except AuthenticationError as exc:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "无效或过期的令牌") from exc

    @router.post("/generate-dsl")
    async def generate_dsl(
        request: GenerateDslRequest,
        _principal: Annotated[Principal, Depends(principal_from_header)],
    ) -> dict[str, Any]:
        prompt = request.prompt.strip()
        if not prompt:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "请提供自然语言工作流描述")
        document = _fallback_dsl(prompt, request.available_agents)
        model = validate_workflow_dsl(document)
        return {
            "workflowDsl": model.model_dump(by_alias=True, mode="json"),
            "source": "fallback",
            "warnings": [
                {
                    "code": "fallback_linear_only",
                    "message": "Fallback generation uses a stable linear graph.",
                }
            ],
        }

    @router.post("/execute", status_code=status.HTTP_202_ACCEPTED)
    async def execute(
        request: ExecuteWorkflowRequest,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ) -> dict[str, Any]:
        try:
            graph = WorkflowCompiler(_UnusedExecutor()).parse(request.workflow_dsl)
        except DslValidationError as exc:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                {
                    "message": "Please provide a valid Workflow DSL.",
                    "issues": [issue.code for issue in exc.issues],
                },
            ) from exc
        canonical_ir = json.loads(graph.canonical_json())
        resolved_key = idempotency_key or _request_key(
            principal.user_id,
            request,
        )
        creation = await WorkflowRuntimeRepository(session).create_execution(
            principal,
            dsl=request.workflow_dsl,
            normalized_ir=canonical_ir,
            input_value={
                "task": request.task.strip(),
                "architectureId": request.architecture_id,
                "conversationId": request.conversation_id,
                "dryRun": request.dry_run,
            },
            idempotency_key=resolved_key,
            timeout_seconds=graph.timeout_sec,
            project_id=request.project_id,
        )
        return {"execution": await _execution_view(session, creation.execution)}

    @router.get("/executions")
    async def list_executions(
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        project_id: Annotated[str | None, Query(alias="projectId")] = None,
        architecture_id: Annotated[str | None, Query(alias="architectureId")] = None,
    ) -> dict[str, Any]:
        statement = (
            select(WorkflowExecution)
            .where(WorkflowExecution.tenant_id == principal.user_id)
            .order_by(WorkflowExecution.created_at.desc(), WorkflowExecution.id)
        )
        if project_id is not None:
            statement = statement.where(WorkflowExecution.project_id == project_id)
        if architecture_id is not None:
            statement = statement.where(
                WorkflowExecution.input["architectureId"].astext == architecture_id
            )
        executions = list((await session.scalars(statement.limit(200))).all())
        return {
            "executions": [await _execution_view(session, execution) for execution in executions]
        }

    @router.get("/executions/{execution_id}")
    async def get_execution(
        execution_id: str,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        try:
            execution = await WorkflowRuntimeRepository(session).get_execution(
                principal,
                execution_id,
            )
        except WorkflowAccessError as exc:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                "Workflow execution not found.",
            ) from exc
        return {"execution": await _execution_view(session, execution)}

    @router.post("/executions/{execution_id}/cancel")
    async def cancel_execution(
        execution_id: str,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        try:
            execution = await WorkflowRuntimeRepository(session).request_cancel(
                principal,
                execution_id,
            )
        except WorkflowAccessError as exc:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                "Workflow execution not found.",
            ) from exc
        return {"execution": await _execution_view(session, execution)}

    @router.post("/executions/{execution_id}/pause")
    async def pause_execution(
        execution_id: str,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        try:
            execution = await WorkflowRuntimeRepository(session).request_pause(
                principal,
                execution_id,
            )
        except WorkflowAccessError as exc:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                "Workflow execution not found.",
            ) from exc
        return {"execution": await _execution_view(session, execution)}

    @router.post("/executions/{execution_id}/resume")
    async def resume_execution(
        execution_id: str,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        try:
            execution = await WorkflowRuntimeRepository(
                session
            ).request_resume(
                principal,
                execution_id,
            )
        except WorkflowAccessError as exc:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                "Workflow execution not found.",
            ) from exc
        return {"execution": await _execution_view(session, execution)}

    @router.post(
        "/executions/{execution_id}/interrupts/{interrupt_id}/respond",
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def respond_to_interrupt(
        execution_id: str,
        interrupt_id: str,
        body: WorkflowInterruptResponse,
        principal: Annotated[Principal, Depends(principal_from_header)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        interrupt = await session.scalar(
            select(WorkflowInterrupt).where(
                WorkflowInterrupt.id == interrupt_id
            )
        )
        if interrupt is None or interrupt.execution_id != execution_id:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                "Workflow interrupt not found.",
            )
        try:
            await WorkflowRuntimeRepository(session).respond_interrupt(
                principal,
                interrupt_id,
                response={
                    "approved": body.approved,
                    "comment": body.comment or "",
                },
            )
        except DuplicateInterruptResponseError:
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                "Workflow interrupt response was already accepted.",
            ) from None
        except ValueError as exc:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                str(exc),
            ) from exc
        try:
            execution = await WorkflowRuntimeRepository(
                session
            ).get_execution(principal, execution_id)
        except WorkflowAccessError as exc:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                "Workflow execution not found.",
            ) from exc
        return {"execution": await _execution_view(session, execution)}

    return router


async def _execution_view(
    session: AsyncSession,
    execution: WorkflowExecution,
) -> dict[str, Any]:
    # Runtime creation can update server-managed timestamps in the same
    # transaction. Refresh explicitly so serialization never triggers implicit
    # async IO through an expired ORM attribute.
    await session.refresh(execution)
    snapshot = await session.get(
        WorkflowDefinitionSnapshot,
        execution.definition_snapshot_id,
    )
    if snapshot is None:
        raise RuntimeError("workflow definition snapshot is missing")
    interrupts = (
        await session.scalars(
            select(WorkflowInterrupt)
            .where(WorkflowInterrupt.execution_id == execution.id)
            .order_by(WorkflowInterrupt.created_at)
        )
    ).all()
    events = (
        await session.scalars(
            select(WorkflowEvent)
            .where(WorkflowEvent.execution_id == execution.id)
            .order_by(WorkflowEvent.sequence)
            .limit(5_000)
        )
    ).all()
    return {
        "id": execution.id,
        "userId": execution.tenant_id,
        "projectId": execution.project_id,
        "architectureId": execution.input.get("architectureId"),
        "workflowName": snapshot.name,
        "task": execution.input.get("task", ""),
        "status": _legacy_status(execution.status),
        "dryRun": execution.input.get("dryRun", False),
        "createdAt": execution.created_at.isoformat(),
        "startedAt": execution.started_at.isoformat() if execution.started_at else None,
        "updatedAt": execution.updated_at.isoformat(),
        "completedAt": (execution.completed_at.isoformat() if execution.completed_at else None),
        "workflowDsl": snapshot.dsl,
        "nodeStates": {},
        "events": [
            {
                "id": event.id,
                "timestamp": event.created_at.isoformat(),
                "type": event.type,
                "nodeId": event.node_id,
                "message": str(event.payload.get("message") or event.type),
                "details": dict(event.payload),
                "sequence": event.sequence,
            }
            for event in events
        ],
        "artifacts": [],
        "currentNodeIds": [],
        "finalOutput": _final_output(execution.final_result),
        "error": execution.error_detail,
        "interrupts": [
            {
                "id": interrupt.id,
                "nodeId": interrupt.node_id,
                "prompt": interrupt.prompt,
                "status": interrupt.status,
                "response": interrupt.response,
                "createdAt": interrupt.created_at.isoformat(),
                "respondedAt": (
                    interrupt.responded_at.isoformat()
                    if interrupt.responded_at
                    else None
                ),
            }
            for interrupt in interrupts
        ],
    }


def _fallback_dsl(prompt: str, agents: list[AvailableAgent]) -> dict[str, Any]:
    selected = agents or [AvailableAgent(id="fallback-worker", name="fallback-worker")]
    nodes: list[dict[str, Any]] = [
        {"id": "start", "type": "start", "label": "Input", "outputKey": "user_task"}
    ]
    edges: list[dict[str, Any]] = []
    previous = "start"
    for index, agent in enumerate(selected[:20], start=1):
        node_id = f"agent-{index}"
        nodes.append(
            {
                "id": node_id,
                "type": "agent",
                "label": agent.name,
                "agentInstanceId": agent.id,
                "role": agent.role,
                "kind": "worker",
                "inputTemplate": "{{upstream_outputs}}",
                "outputKey": f"{node_id}-output",
            }
        )
        edges.append({"id": f"edge-{index}", "from": previous, "to": node_id})
        previous = node_id
    nodes.append({"id": "end", "type": "end", "label": "Output"})
    edges.append({"id": "edge-end", "from": previous, "to": "end"})
    return {
        "schemaVersion": "1.0",
        "name": prompt[:120],
        "description": prompt,
        "entryNodeId": "start",
        "nodes": nodes,
        "edges": edges,
        "execution": {
            "mode": "dag",
            "maxConcurrency": min(4, max(1, len(selected))),
            "timeoutSec": 1800,
        },
        "metadata": {"source": "fallback", "generatedBy": "python-fallback-parser"},
    }


def _request_key(user_id: str, request: ExecuteWorkflowRequest) -> str:
    payload = request.model_dump(mode="json", by_alias=True)
    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return f"implicit:{user_id}:{digest}:{uuid.uuid4().hex}"


def _legacy_status(status_value: str) -> str:
    if status_value in {"cancelling"}:
        return "running"
    if status_value == "timed-out":
        return "failed"
    return status_value


def _final_output(result: dict[str, Any] | None) -> str | None:
    if result is None:
        return None
    for key in ("text", "finalOutput", "output"):
        value = result.get(key)
        if isinstance(value, str):
            return value
    return None
