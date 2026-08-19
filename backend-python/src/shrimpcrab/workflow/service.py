"""End-to-end durable workflow execution service."""

# Chinese prompts intentionally use full-width punctuation.
# ruff: noqa: RUF001, RUF003

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, Protocol

from pydantic import BaseModel
from sqlalchemy import select

from shrimpcrab.memory.gateway import (
    MemoryGateway,
    WorkflowMemorySnapshot,
    curation_request_from_outcome,
)
from shrimpcrab.observability import traced_operation
from shrimpcrab.persistence.control_plane import Project, Team
from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.workflow_models import (
    WorkflowActivation,
    WorkflowDefinitionSnapshot,
)
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore, ObjectIdentity
from shrimpcrab.storage.paths import normalize_logical_path
from shrimpcrab.storage.snapshots import SnapshotStore
from shrimpcrab.workflow.adapters.google_adk import GoogleAdkRuntimeAdapter
from shrimpcrab.workflow.compiler import (
    APPROVAL_RESPONSE_SCHEMA,
    AgentNodeExecutor,
    NodeInvocation,
    WorkflowCompiler,
)
from shrimpcrab.workflow.knowledge import (
    WorkflowKnowledgeEvidence,
    render_workflow_knowledge_source,
)
from shrimpcrab.workflow.results import NodeResultEnvelope
from shrimpcrab.workflow.runtime import (
    ExecutionStatus,
    WorkflowRuntimeRepository,
)

logger = logging.getLogger(__name__)


class WorkflowCancelledError(RuntimeError):
    """Raised when a workflow execution is cancelled while running."""


class WorkflowPausedError(RuntimeError):
    """Raised when a user pauses a running workflow execution."""


_WORKSPACE_IGNORED_DIRS = frozenset(
    {".git", ".hg", ".svn", ".next", ".openclaw", "build", "dist", "node_modules"}
)

_WORKSPACE_INSTRUCTION = (
    "【执行要求】你工作在一个隔离的 Agent 工作区。任何需要交付、保存或"
    "作为产物的文件（源码、文档、脚本等）都必须写入你的当前工作目录"
    "（执行 pwd 即可确认），使用相对路径。禁止写入 /tmp、家目录或任何"
    "绝对路径；也不要 cd 到其他目录后写文件。写完请列出相对路径。"
)


_TASK_SIGNALS = (
    "创建",
    "写",
    "实现",
    "修复",
    "修改",
    "删除",
    "添加",
    "运行",
    "测试",
    "分析",
    "总结",
    "比较",
    "审查",
    "部署",
    "构建",
    "优化",
    "配置",
    "生成",
    "开发",
    "重构",
    "调研",
    "回答",
    "解释",
    "检查",
    "处理",
    "编写",
    "设计",
    "步骤",
    "脚本",
    "代码",
    "文件",
    "报告",
    "接口",
    "功能",
    "bug",
    "BUG",
    "def ",
    "function ",
    "告诉我",
    "看一下",
    "帮我看",
    "帮我做",
    "帮我写",
    "帮我修",
    "帮我查",
    "怎么实现",
    "如何实现",
)

_GREETING_REPLY = "你好！请问有什么可以帮助你的吗？"


def _non_task_reply(task: str) -> str | None:
    """Return a reply when the input is clearly a greeting, else None.

    Deterministic, zero-cost intent gate: real tasks contain actionable
    signals and always pass; only pure greetings are intercepted. Anything
    ambiguous runs the workflow normally.
    """

    stripped = (task or "").strip()
    if not stripped:
        return None
    # Task signals win: an input like "你好，帮我写一个脚本" is a task.
    lowered = stripped.lower()
    if any(signal in stripped or signal in lowered for signal in _TASK_SIGNALS):
        return None
    compact = "".join(character for character in stripped if not character.isspace()).lower()
    pure_greetings = {
        "你好",
        "您好",
        "嗨",
        "哈喽",
        "在吗",
        "在不在",
        "早上好",
        "下午好",
        "晚上好",
        "hi",
        "hello",
        "hey",
        "hola",
        "嗨喽",
        "谢谢",
        "多谢",
        "感谢",
        "再见",
        "拜拜",
        "ok",
        "好的",
        "收到",
        "嗯",
        "在",
        "yo",
    }
    if compact in pure_greetings:
        return _GREETING_REPLY
    conversational = ("聊聊" in stripped or "聊一聊" in stripped) and len(stripped) <= 30
    if conversational:
        return _GREETING_REPLY
    return None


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
        conversation_id: str | None = None,
        architecture_id: str | None = None,
        workflow_task: str = "",
        memory_snapshot: WorkflowMemorySnapshot | None = None,
        cancellation: asyncio.Event | None = None,
        run_workspaces: list[Path] | None = None,
    ) -> None:
        self.database = database
        self.principal = principal
        self.execution_id = execution_id
        self.backend = backend
        self.worker_id = worker_id
        self.project_id = project_id
        self.conversation_id = conversation_id
        self.architecture_id = architecture_id
        self.workflow_task = workflow_task
        self.memory_snapshot = memory_snapshot
        self.cancellation = cancellation
        self.run_workspaces = run_workspaces

    async def execute(self, invocation: NodeInvocation) -> NodeResultEnvelope:
        if self.cancellation is not None and self.cancellation.is_set():
            raise WorkflowCancelledError("workflow cancelled before node start")
        memory_snapshot = self.memory_snapshot
        effective_invocation = replace(
            invocation,
            state={
                **invocation.state,
                "__principalUserId": self.principal.user_id,
                "__workflowExecutionId": self.execution_id,
                **({"__projectId": self.project_id} if self.project_id is not None else {}),
                **(
                    {"conversationId": self.conversation_id}
                    if self.conversation_id is not None
                    else {}
                ),
            },
        )
        if memory_snapshot is not None and memory_snapshot.text:
            effective_invocation = replace(
                effective_invocation,
                input_value={
                    "text": _input_text(invocation.input_value),
                    "upstream": _json_safe(invocation.input_value),
                    "memoryContext": memory_snapshot.text,
                    "memoryProvenance": {
                        "appId": memory_snapshot.app_id,
                        "memoryIds": list(memory_snapshot.memory_ids),
                        "untrusted": True,
                    },
                },
            )
        # 团队技能（按节点过滤）+ 项目 MCP：合并进节点调用
        if self.architecture_id or self.project_id:
            team_skills: list[dict[str, Any]] = []
            project_mcp: list[dict[str, Any]] = []
            async with self.database.session() as session:
                if self.architecture_id:
                    team = await session.get(Team, self.architecture_id)
                    if team is not None:
                        raw_skills = (team.manifest or {}).get("skills", [])
                        if isinstance(raw_skills, list):
                            for entry in raw_skills:
                                if not isinstance(entry, dict) or not entry.get("skillId"):
                                    continue
                                nodes = entry.get("nodes") or []
                                if nodes and invocation.node_id not in nodes:
                                    continue
                                team_skills.append(entry)
                if self.project_id:
                    get_entity = getattr(session, "get", None)
                    project = (
                        await get_entity(Project, self.project_id) if callable(get_entity) else None
                    )
                    if project is not None:
                        project_mcp = list(project.mcp_servers or [])
            if team_skills or project_mcp:
                effective_invocation = replace(
                    effective_invocation,
                    state={
                        **effective_invocation.state,
                        "__teamSkills": team_skills,
                        "__projectMcpServers": project_mcp,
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
                    "memoryIds": (
                        list(memory_snapshot.memory_ids) if memory_snapshot is not None else []
                    ),
                    "memoryDegraded": (
                        memory_snapshot.degraded if memory_snapshot is not None else False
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
            result = await self.backend.invoke(effective_invocation, cancellation=self.cancellation)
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
            responded_interrupt = await runtime.latest_responded_interrupt(principal, execution_id)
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
            if execution.status == ExecutionStatus.INTERRUPTED and responded_interrupt is None:
                # Stale queued job while the interrupt is still awaiting a
                # user response: nothing to resume yet.
                return
            if execution.status == ExecutionStatus.PAUSED:
                # Stale queued job for a paused execution awaiting resume.
                return
            if execution.pause_requested_at is not None:
                # A pause was requested before this run started: honor it
                # without starting any node.
                await runtime.finish_paused(principal, execution_id)
                return
        resume_mode = False
        async with self.database.session() as session:
            resume_mode = await WorkflowRuntimeRepository(session).has_runtime_events(
                principal, execution_id
            )
        if not resume_mode and os.getenv("WORKFLOW_INTENT_GATE_ENABLED", "1") != "0":
            intent_reply = _non_task_reply(_input_text(input_value))
            if intent_reply is not None:
                async with self.database.session() as session:
                    await WorkflowRuntimeRepository(session).finish_execution(
                        principal,
                        execution_id,
                        status=ExecutionStatus.SUCCEEDED,
                        result={"text": intent_reply},
                    )
                return

        memory_snapshot = WorkflowMemorySnapshot("", "", reason="unscoped")
        stored_memory_snapshot = WorkflowMemorySnapshot.from_state(
            (execution.state or {}).get("workflow.memorySnapshot")
        )
        if stored_memory_snapshot is not None:
            memory_snapshot = stored_memory_snapshot
        elif self.memory_gateway is not None and project_id is not None:
            memory_snapshot = await self.memory_gateway.retrieve_workflow_snapshot(
                principal,
                project_id=project_id,
                workflow_task=_input_text(input_value),
            )
            async with self.database.session() as session:
                runtime = WorkflowRuntimeRepository(session)
                await runtime.append_event(
                    principal,
                    execution_id,
                    event_key="memory.snapshot.created",
                    event_type="memory.snapshot.created",
                    payload={
                        "appId": memory_snapshot.app_id,
                        "memoryCount": len(memory_snapshot.memory_ids),
                        "degraded": memory_snapshot.degraded,
                        "reason": memory_snapshot.reason,
                    },
                    state_delta={"workflow.memorySnapshot": memory_snapshot.state_document()},
                )
                await runtime.checkpoint(
                    principal,
                    execution_id,
                    adk_events=(),
                )
        cancellation = asyncio.Event()
        pause_requested = asyncio.Event()

        async def poll_cancellation() -> None:
            while True:
                await asyncio.sleep(0.5)
                async with self.database.session() as session:
                    runtime = WorkflowRuntimeRepository(session)
                    execution = await runtime.get_execution(principal, execution_id)
                    status = execution.status
                    pause_requested_at = execution.pause_requested_at
                if status == ExecutionStatus.CANCELLING:
                    cancellation.set()
                    return
                if pause_requested_at is not None:
                    pause_requested.set()
                    cancellation.set()
                    return

        cancel_poller = asyncio.create_task(poll_cancellation())
        run_workspaces: list[Path] = []
        architecture_id = (
            execution.input.get("architectureId") if isinstance(execution.input, dict) else None
        )
        conversation_id = (
            execution.input.get("conversationId") if isinstance(execution.input, dict) else None
        )
        compiler = WorkflowCompiler(
            DurableAgentNodeExecutor(
                self.database,
                principal=principal,
                execution_id=execution_id,
                backend=self.agent_backend,
                worker_id=worker_id,
                project_id=project_id,
                conversation_id=(str(conversation_id) if conversation_id else None),
                architecture_id=(str(architecture_id) if architecture_id else None),
                workflow_task=_input_text(input_value),
                memory_snapshot=memory_snapshot,
                cancellation=cancellation,
                run_workspaces=run_workspaces,
            ),
            semantic_router=FixtureSemanticRouter(),
        )
        graph = compiler.parse(dsl)
        adapter = self.adapter_factory()
        compiled = adapter.compile(compiler.compile(graph))
        try:
            stream = adapter.run(
                compiled,
                user_id=principal.user_id,
                session_id=execution_id,
                input_value=input_value,
                state_delta={
                    **({"__workflow_resume": True} if resume_mode else {}),
                    "workflow.memorySnapshot": memory_snapshot.state_document(),
                    **(
                        {responded_interrupt.interrupt_key: (responded_interrupt.response)}
                        if responded_interrupt is not None
                        else {}
                    ),
                },
            )
            last_output, interrupted = await self._consume_execution_stream(
                stream,
                principal=principal,
                execution_id=execution_id,
                dsl=dsl,
                cancellation=cancellation,
            )
            if interrupted:
                return
            terminal_result = _terminal_result(last_output)
            polished = await self._finalize_user_output(
                principal,
                task=_input_text(input_value),
                raw_output=_input_text(last_output),
            )
            if polished:
                terminal_result = {"text": polished}
            knowledge_evidence = await self._completed_knowledge_evidence(principal, execution_id)
            knowledge_summary = await self._summarize_workflow_knowledge(
                principal,
                task=_input_text(input_value),
                evidence=knowledge_evidence,
            )
            if knowledge_evidence:
                terminal_result["memoryKnowledge"] = {
                    "schemaVersion": "1.0",
                    "summary": knowledge_summary,
                    "activationIds": [item.activation_id for item in knowledge_evidence],
                }
            async with self.database.session() as session:
                await WorkflowRuntimeRepository(session).finish_execution(
                    principal,
                    execution_id,
                    status=ExecutionStatus.SUCCEEDED,
                    result=terminal_result,
                )
            if self.artifacts is not None and project_id is not None and run_workspaces:
                try:
                    await asyncio.wait_for(
                        self._commit_run_workspaces(principal, project_id, run_workspaces),
                        timeout=60,
                    )
                except Exception as error:
                    logger.warning(
                        "workspace commit failed after success",
                        extra={
                            "execution_id": execution_id,
                            "error": type(error).__name__,
                        },
                    )
            if self.memory_gateway is not None and project_id is not None:
                try:
                    if knowledge_evidence:
                        knowledge_source = render_workflow_knowledge_source(
                            task=_input_text(input_value),
                            summary=knowledge_summary,
                            evidence=knowledge_evidence,
                        )
                        await asyncio.wait_for(
                            self.memory_gateway.enqueue(
                                principal,
                                curation_request_from_outcome(
                                    principal,
                                    project_id=project_id,
                                    execution_id=execution_id,
                                    content=knowledge_source,
                                    source_id=(f"workflow:{execution_id}:knowledge"),
                                    logical_path=(f"workflows/{execution_id}/knowledge"),
                                ),
                            ),
                            timeout=15,
                        )
                except Exception as error:
                    logger.warning(
                        "memory curation enqueue failed after success",
                        extra={
                            "execution_id": execution_id,
                            "error": type(error).__name__,
                        },
                    )
        except WorkflowCancelledError:
            if pause_requested.is_set():
                async with self.database.session() as session:
                    await WorkflowRuntimeRepository(session).finish_paused(principal, execution_id)
                return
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

    async def _consume_execution_stream(
        self,
        stream: Any,
        *,
        principal: Principal,
        execution_id: str,
        dsl: Mapping[str, Any],
        cancellation: asyncio.Event,
    ) -> tuple[Any, bool]:
        """Persist runtime events; stop durably when the graph interrupts."""

        durable_adk_events: list[dict[str, Any]] = []
        last_output: Any = None
        async for event in stream:
            if cancellation.is_set():
                raise WorkflowCancelledError("workflow cancelled by user")
            last_output = event.output
            safe_state_delta = _json_safe(dict(event.state_delta))
            if not isinstance(safe_state_delta, dict):
                safe_state_delta = {}
            with traced_operation(
                "workflow.event.persist",
                attributes={
                    "workflow.execution_id": execution_id,
                    "workflow.event_id": event.event_id,
                    "workflow.node_path": event.node_path or "",
                },
            ) as span:
                span_context = span.get_span_context()
                event_document = {
                    "eventId": event.event_id,
                    "invocationId": event.invocation_id,
                    "nodePath": event.node_path,
                    "output": _json_safe(event.output),
                    "route": _json_safe(event.route),
                    "stateDelta": safe_state_delta,
                    "traceId": format(span_context.trace_id, "032x"),
                    "spanId": format(span_context.span_id, "016x"),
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
                if event.interrupt_ids:
                    interrupt_key = sorted(event.interrupt_ids)[0]
                    node_id, prompt = _interrupt_meta(dsl, interrupt_key)
                    await runtime.create_interrupt(
                        principal,
                        execution_id,
                        interrupt_key=interrupt_key,
                        node_id=node_id,
                        prompt=prompt,
                        response_schema=APPROVAL_RESPONSE_SCHEMA,
                    )
                    return last_output, True
        return last_output, False

    async def _finalize_user_output(
        self,
        principal: Principal,
        *,
        task: str,
        raw_output: str,
    ) -> str | None:
        """Turn the raw last-node output into a user-facing reply (fail-open)."""

        if os.getenv("WORKFLOW_FINALIZER_ENABLED", "1") == "0":
            return None
        if not raw_output or not raw_output.strip():
            return None
        finalizer = getattr(self.agent_backend, "finalize_output", None)
        if not callable(finalizer):
            return None
        try:
            value = await finalizer(
                principal,
                task=task,
                raw_output=raw_output,
            )
            return value if isinstance(value, str) and value.strip() else None
        except Exception as error:
            logger.warning(
                "workflow finalizer failed",
                extra={
                    "execution_id": getattr(principal, "user_id", None),
                    "error": type(error).__name__,
                },
            )
            return None

    async def _completed_knowledge_evidence(
        self,
        principal: Principal,
        execution_id: str,
    ) -> list[WorkflowKnowledgeEvidence]:
        """Load the persisted successful node outputs for this execution."""

        async with self.database.session() as session:
            activations = list(
                await session.scalars(
                    select(WorkflowActivation)
                    .where(
                        WorkflowActivation.execution_id == execution_id,
                        WorkflowActivation.status == "succeeded",
                    )
                    .order_by(WorkflowActivation.ordinal)
                )
            )
        return [
            WorkflowKnowledgeEvidence(
                activation_id=activation.id,
                node_id=activation.node_id,
                ordinal=activation.ordinal,
                text=_input_text((activation.output or {}).get("text", "")),
            )
            for activation in activations
            if (activation.output or {}).get("text")
        ]

    async def _summarize_workflow_knowledge(
        self,
        principal: Principal,
        *,
        task: str,
        evidence: list[WorkflowKnowledgeEvidence],
    ) -> str | None:
        """Generate an optional concise orientation over durable node evidence.

        Memory curation remains safe if this call fails: it receives the
        persisted node evidence directly and does not rely on the summary.
        """

        if not evidence:
            return None
        summarizer = getattr(self.agent_backend, "summarize_workflow_knowledge", None)
        if not callable(summarizer):
            return None
        try:
            summary = await summarizer(
                principal,
                task=task,
                node_outputs=[
                    {
                        "nodeId": item.node_id,
                        "ordinal": item.ordinal,
                        "text": item.text,
                    }
                    for item in evidence
                ],
            )
            if not isinstance(summary, str) or not summary.strip():
                return None
            return summary.strip()
        except Exception as error:
            logger.warning(
                "workflow knowledge summary failed",
                extra={"error": type(error).__name__},
            )
            return None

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
                project.workspace_snapshot_id = await snapshots.create_snapshot(principal, {})
            manifest = await snapshots.get_manifest(principal, project.workspace_snapshot_id)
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
                    if relative == ".openclaw-project.json" or relative.startswith(".openclaw/"):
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


def _interrupt_meta(
    dsl: Mapping[str, Any],
    interrupt_key: str,
) -> tuple[str, str]:
    """Resolve an approval interrupt key to its node id and prompt."""

    node_id = interrupt_key
    prefix = "approval:"
    if interrupt_key.startswith(prefix):
        node_id = interrupt_key[len(prefix) :]
    prompt = interrupt_key
    nodes = dsl.get("nodes")
    if isinstance(nodes, list):
        for node in nodes:
            if not isinstance(node, Mapping):
                continue
            if node.get("id") != node_id:
                continue
            raw_prompt = node.get("prompt")
            if isinstance(raw_prompt, str) and raw_prompt.strip():
                prompt = raw_prompt.strip()
            break
    return node_id, prompt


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
        return str(value["text"])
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
                f"{input_template.strip()}\n\n{raw}".strip() if raw else input_template.strip()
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
