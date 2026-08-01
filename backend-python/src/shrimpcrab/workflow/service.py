"""End-to-end durable workflow execution service."""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime
from pathlib import Path
from collections.abc import Callable
from contextlib import suppress
from dataclasses import replace
from typing import Any, Literal, Protocol

from pydantic import BaseModel
from sqlalchemy import select

from shrimpcrab.memory.gateway import (
    MemoryGateway,
    canonical_outcome_text,
    curation_request_from_outcome,
)
from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.control_plane import Project
from shrimpcrab.persistence.workflow_models import WorkflowDefinitionSnapshot
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.adapters.google_adk import GoogleAdkRuntimeAdapter
from shrimpcrab.workflow.compiler import (
    AgentNodeExecutor,
    NodeInvocation,
    WorkflowCompiler,
)
from shrimpcrab.workflow.results import NodeResultEnvelope
from shrimpcrab.workflow.runtime import (
    ExecutionStatus,
    WorkflowRuntimeRepository,
)
from shrimpcrab.storage.contracts import ArtifactStore, ObjectIdentity
from shrimpcrab.storage.paths import normalize_logical_path
from shrimpcrab.storage.snapshots import SnapshotStore

logger = logging.getLogger(__name__)


class WorkflowCancelledError(RuntimeError):
    """Raised when a workflow execution is cancelled while running."""


_WORKSPACE_IGNORED_DIRS = frozenset(
    {".git", ".hg", ".svn", ".next", ".openclaw", "build", "dist", "node_modules"}
)

_WORKSPACE_INSTRUCTION = (
    "【执行要求】你工作在一个隔离的 Agent 工作区。任何需要交付、保存或"
    "作为产物的文件（源码、文档、脚本等）都必须写入你的当前工作目录"
    "（执行 pwd 即可确认），使用相对路径。禁止写入 /tmp、家目录或任何"
    "绝对路径；也不要 cd 到其他目录后写文件。写完请列出相对路径。"
)


class AgentBackend(Protocol):
    async def invoke(
        self,
        invocation: NodeInvocation,
        *,
        cancellation: asyncio.Event | None = None,
    ) -> NodeResultEnvelope: ...


class FixtureAgentBackend:
    """Deterministic dry-run backend used by vertical-slice and recovery tests."""

    async def invoke(
        self,
        invocation: NodeInvocation,
        *,
        cancellation: asyncio.Event | None = None,
    ) -> NodeResultEnvelope:
        if cancellation is not None and cancellation.is_set():
            raise WorkflowCancelledError("cancelled before fixture invocation")
        route: Literal["yes", "no"] | None = None
        if invocation.kind in {"evaluator", "judge"}:
            requested = invocation.state.get("fixture.route")
            route = "no" if requested == "no" else "yes"
        return NodeResultEnvelope(
            text=f"{invocation.label}: {_input_text(invocation.input_value)}",
            route=route,
            diagnostics={"backend": "fixture", "nodeId": invocation.node_id},
        )


class FixtureSemanticRouter:
    async def route(self, *, expression: str, input_value: Any) -> Literal["yes", "no"]:
        del expression
        if isinstance(input_value, dict) and input_value.get("route") == "no":
            return "no"
        return "yes"


class DurableAgentNodeExecutor(AgentNodeExecutor):
    def __init__(
        self,
        database: Database,
        *,
        principal: Principal,
        execution_id: str,
        backend: AgentBackend,
        worker_id: str,
        project_id: str | None = None,
        workflow_task: str = "",
        memory_gateway: MemoryGateway | None = None,
        cancellation: asyncio.Event | None = None,
        run_workspaces: list[Path] | None = None,
    ) -> None:
        self.database = database
        self.principal = principal
        self.execution_id = execution_id
        self.backend = backend
        self.worker_id = worker_id
        self.project_id = project_id
        self.workflow_task = workflow_task
        self.memory_gateway = memory_gateway
        self.cancellation = cancellation
        self.run_workspaces = run_workspaces

    async def execute(self, invocation: NodeInvocation) -> NodeResultEnvelope:
        if self.cancellation is not None and self.cancellation.is_set():
            raise WorkflowCancelledError("workflow cancelled before node start")
        memory_context = None
        effective_invocation = replace(
            invocation,
            state={
                **invocation.state,
                "__principalUserId": self.principal.user_id,
            },
        )
        if self.memory_gateway is not None and self.project_id is not None:
            memory_context = await self.memory_gateway.retrieve(
                self.principal,
                project_id=self.project_id,
                workflow_task=self.workflow_task,
                node_id=invocation.node_id,
                node_role=invocation.role or invocation.kind or "agent",
                node_task=_input_text(invocation.input_value),
                upstream_summary=_input_text(invocation.input_value),
            )
            if memory_context.text:
                effective_invocation = replace(
                    effective_invocation,
                    input_value={
                        "text": _input_text(invocation.input_value),
                        "upstream": _json_safe(invocation.input_value),
                        "memoryContext": memory_context.text,
                        "memoryProvenance": {
                            "selectedVersionIds": list(
                                memory_context.selected_version_ids
                            ),
                            "untrusted": True,
                        },
                    },
                )
        # Render the node's collaboration-identity template before persisting the
        # activation, so the stored task is the exact message the agent runs.
        rendered_input = _build_agent_input(
            effective_invocation.input_value,
            effective_invocation.input_template,
        )
        effective_invocation = replace(
            effective_invocation,
            input_value=rendered_input,
        )
        async with self.database.session() as session:
            runtime = WorkflowRuntimeRepository(session)
            activation = await runtime.create_activation(
                self.principal,
                self.execution_id,
                node_id=invocation.node_id,
                input_value={
                    "task": rendered_input["text"],
                    "memoryVersionIds": (
                        list(memory_context.selected_version_ids)
                        if memory_context is not None
                        else []
                    ),
                    "memoryDegraded": (
                        memory_context.degraded
                        if memory_context is not None
                        else False
                    ),
                },
            )
            attempt = await runtime.start_attempt(
                self.principal,
                activation.id,
                worker_id=self.worker_id,
                lease_token=uuid.uuid4().hex,
            )
        try:
            if self.cancellation is not None and self.cancellation.is_set():
                raise WorkflowCancelledError("workflow cancelled before agent invocation")
            result = await self.backend.invoke(
                effective_invocation, cancellation=self.cancellation
            )
            if self.run_workspaces is not None:
                workspace_path = result.diagnostics.get("workspacePath")
                if isinstance(workspace_path, str) and workspace_path:
                    self.run_workspaces.append(Path(workspace_path))
        except Exception as exc:
            async with self.database.session() as session:
                await WorkflowRuntimeRepository(session).mark_attempt_orphaned(
                    self.principal,
                    attempt.id,
                    detail=f"{type(exc).__name__}: {exc}",
                )
            raise
        async with self.database.session() as session:
            await WorkflowRuntimeRepository(session).complete_attempt(
                self.principal,
                attempt.id,
                output=result.model_dump(by_alias=True, mode="json"),
                state_delta={
                    f"workflow.output.{invocation.node_id}": result.model_dump(
                        by_alias=True,
                        mode="json",
                    )
                },
                artifact_references=[
                    reference.model_dump(by_alias=True, mode="json")
                    for reference in result.artifact_references
                ],
            )
        return result


class WorkflowExecutionService:
    def __init__(
        self,
        database: Database,
        *,
        agent_backend: AgentBackend | None = None,
        adapter_factory: Callable[[], GoogleAdkRuntimeAdapter] = GoogleAdkRuntimeAdapter,
        memory_gateway: MemoryGateway | None = None,
        artifacts: ArtifactStore | None = None,
    ) -> None:
        self.database = database
        self.agent_backend = agent_backend or FixtureAgentBackend()
        self.adapter_factory = adapter_factory
        self.memory_gateway = memory_gateway
        self.artifacts = artifacts

    async def execute(
        self,
        principal: Principal,
        execution_id: str,
        *,
        worker_id: str,
    ) -> None:
        async with self.database.session() as session:
            runtime = WorkflowRuntimeRepository(session)
            execution = await runtime.get_execution(principal, execution_id)
            snapshot = await session.get(
                WorkflowDefinitionSnapshot,
                execution.definition_snapshot_id,
            )
            if snapshot is None:
                raise RuntimeError("workflow definition snapshot is missing")
            dsl = dict(snapshot.dsl)
            input_value = execution.input.get("task", "")
            project_id = execution.project_id
            if execution.status == ExecutionStatus.CANCELLING:
                await runtime.finish_execution(
                    principal,
                    execution_id,
                    status=ExecutionStatus.CANCELLED,
                    result={"text": "cancelled before execution"},
                )
                return
            if execution.status in {
                ExecutionStatus.SUCCEEDED,
                ExecutionStatus.FAILED,
                ExecutionStatus.CANCELLED,
                ExecutionStatus.TIMED_OUT,
            }:
                # Stale queued job for an already-terminal execution (e.g.
                # cancelled while queued, or superseded by recovery): skip.
                return
        cancellation = asyncio.Event()

        async def poll_cancellation() -> None:
            while True:
                await asyncio.sleep(0.5)
                async with self.database.session() as session:
                    status = (
                        await WorkflowRuntimeRepository(session).get_execution(
                            principal, execution_id
                        )
                    ).status
                if status == ExecutionStatus.CANCELLING:
                    cancellation.set()
                    return

        cancel_poller = asyncio.create_task(poll_cancellation())
        run_workspaces: list[Path] = []
        compiler = WorkflowCompiler(
            DurableAgentNodeExecutor(
                self.database,
                principal=principal,
                execution_id=execution_id,
                backend=self.agent_backend,
                worker_id=worker_id,
                project_id=project_id,
                workflow_task=_input_text(input_value),
                memory_gateway=self.memory_gateway,
                cancellation=cancellation,
                run_workspaces=run_workspaces,
            ),
            semantic_router=FixtureSemanticRouter(),
        )
        graph = compiler.parse(dsl)
        adapter = self.adapter_factory()
        compiled = adapter.compile(compiler.compile(graph))
        durable_adk_events: list[dict[str, Any]] = []
        last_output: Any = None
        try:
            async for event in adapter.run(
                compiled,
                user_id=principal.user_id,
                session_id=execution_id,
                input_value=input_value,
            ):
                if cancellation.is_set():
                    raise WorkflowCancelledError("workflow cancelled by user")
                last_output = event.output
                safe_state_delta = _json_safe(dict(event.state_delta))
                if not isinstance(safe_state_delta, dict):
                    safe_state_delta = {}
                event_document = {
                    "eventId": event.event_id,
                    "invocationId": event.invocation_id,
                    "nodePath": event.node_path,
                    "output": _json_safe(event.output),
                    "route": _json_safe(event.route),
                    "stateDelta": safe_state_delta,
                }
                durable_adk_events.append(event_document)
                async with self.database.session() as session:
                    runtime = WorkflowRuntimeRepository(session)
                    await runtime.append_event(
                        principal,
                        execution_id,
                        event_key=f"adk:{event.event_id}",
                        event_type="runtime.event",
                        payload=event_document,
                        state_delta=safe_state_delta,
                    )
                    await runtime.checkpoint(
                        principal,
                        execution_id,
                        adk_events=durable_adk_events,
                    )
            terminal_result = _terminal_result(last_output)
            async with self.database.session() as session:
                await WorkflowRuntimeRepository(session).finish_execution(
                    principal,
                    execution_id,
                    status=ExecutionStatus.SUCCEEDED,
                    result=terminal_result,
                )
            if (
                self.artifacts is not None
                and project_id is not None
                and run_workspaces
            ):
                try:
                    await asyncio.wait_for(
                        self._commit_run_workspaces(
                            principal, project_id, run_workspaces
                        ),
                        timeout=60,
                    )
                except Exception as error:  # noqa: BLE001 - bookkeeping must not block
                    logger.warning(
                        "workspace commit failed after success",
                        execution_id=execution_id,
                        error=type(error).__name__,
                    )
            if self.memory_gateway is not None and project_id is not None:
                try:
                    await asyncio.wait_for(
                        self.memory_gateway.enqueue(
                            principal,
                            curation_request_from_outcome(
                                principal,
                                project_id=project_id,
                                execution_id=execution_id,
                                content=canonical_outcome_text(terminal_result),
                            ),
                        ),
                        timeout=15,
                    )
                except Exception as error:  # noqa: BLE001 - bookkeeping must not block
                    logger.warning(
                        "memory curation enqueue failed after success",
                        execution_id=execution_id,
                        error=type(error).__name__,
                    )
        except WorkflowCancelledError:
            async with self.database.session() as session:
                await WorkflowRuntimeRepository(session).finish_execution(
                    principal,
                    execution_id,
                    status=ExecutionStatus.CANCELLED,
                    result={"text": "cancelled by user"},
                )
            return
        except Exception as exc:
            async with self.database.session() as session:
                await WorkflowRuntimeRepository(session).finish_execution(
                    principal,
                    execution_id,
                    status=ExecutionStatus.FAILED,
                    error_code=type(exc).__name__,
                    error_detail=str(exc)[:2000],
                )
            raise
        finally:
            cancel_poller.cancel()
            with suppress(asyncio.CancelledError):
                await cancel_poller

    async def _commit_run_workspaces(
        self,
        principal: Principal,
        project_id: str,
        run_workspaces: list[Path],
    ) -> None:
        """Merge files created by agents into the project workspace snapshot."""

        snapshots = SnapshotStore(self.artifacts)  # type: ignore[arg-type]
        async with self.database.session() as session:
            project = await session.scalar(
                select(Project).where(
                    Project.id == project_id,
                    Project.user_id == principal.user_id,
                )
            )
            if project is None:
                return
            if project.workspace_snapshot_id is None:
                project.workspace_snapshot_id = await snapshots.create_snapshot(
                    principal, {}
                )
            manifest = await snapshots.get_manifest(
                principal, project.workspace_snapshot_id
            )
            entries: dict[str, bytes] = {}
            for entry in manifest.entries:
                stored = await self.artifacts.get(  # type: ignore[union-attr]
                    principal,
                    ObjectIdentity(
                        principal.user_id,
                        "workspace-blob",
                        entry.object_id,
                        1,
                    ),
                )
                entries[entry.path] = stored.content
            for workspace in run_workspaces:
                if not workspace.is_dir():
                    continue
                for candidate in sorted(workspace.rglob("*")):
                    if not candidate.is_file():
                        continue
                    relative = candidate.relative_to(workspace).as_posix()
                    parts = relative.split("/")
                    if any(part in _WORKSPACE_IGNORED_DIRS for part in parts[:-1]):
                        continue
                    if relative == ".openclaw-project.json" or relative.startswith(
                        ".openclaw/"
                    ):
                        continue
                    entries[normalize_logical_path(relative)] = candidate.read_bytes()
            if entries:
                project.workspace_snapshot_id = await snapshots.create_snapshot(
                    principal,
                    entries,
                    parent_snapshot_id=project.workspace_snapshot_id,
                )
                project.updated_at = datetime.now(UTC)
                await session.flush()


def _terminal_result(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        safe = _json_safe(value)
        return safe if isinstance(safe, dict) else {"text": str(safe)}
    return {"text": _input_text(value)}


def _input_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        text = value.get("text")
        if isinstance(text, str):
            return text
    return str(value)


def _raw_text(value: Any) -> str:
    """Extract the user/upstream text without the memory-context suffix."""

    if isinstance(value, str):
        return value
    if isinstance(value, dict) and isinstance(value.get("text"), str):
        return value["text"]
    return str(value)


def _build_agent_input(input_value: Any, input_template: str | None) -> dict[str, Any]:
    """Render the node's collaboration-identity template into the agent message."""

    raw = _raw_text(input_value)
    next_input: dict[str, Any] = (
        dict(input_value) if isinstance(input_value, dict) else {"text": raw}
    )
    if input_template and input_template.strip():
        if "{{upstream_outputs}}" in input_template:
            rendered = input_template.replace("{{upstream_outputs}}", raw).strip()
        else:
            rendered = (
                f"{input_template.strip()}\n\n{raw}".strip()
                if raw
                else input_template.strip()
            )
    else:
        rendered = raw
    next_input["text"] = f"{rendered}\n\n{_WORKSPACE_INSTRUCTION}"
    return next_input


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, str | int | float | bool):
        return value
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_json_safe(item) for item in value]
    return str(value)
