"""Google ADK 2.x implementation hidden behind product-owned types."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, MutableMapping
from dataclasses import dataclass
from typing import Any, cast

import google.adk
from google.adk import Context, Runner, Workflow
from google.adk.events import RequestInput
from google.adk.events.event import Event
from google.adk.sessions import BaseSessionService, InMemorySessionService
from google.adk.workflow import START, Edge, FunctionNode, JoinNode
from google.genai import types

from shrimpcrab.observability import traced_operation
from shrimpcrab.workflow.adapters.base import (
    AdapterContext,
    CompiledWorkflow,
    GraphNode,
    GraphSpec,
    RuntimeEvent,
    RuntimeInterrupt,
)


def make_database_session_service(engine: Any) -> BaseSessionService:
    """Build ADK's Postgres-backed session store for durable resume state."""

    from google.adk.sessions import DatabaseSessionService  # noqa: PLC0415

    return DatabaseSessionService(db_engine=engine)

SUPPORTED_ADK_VERSION = "2.5.0"
START_NODE = "__START__"


class AdkCompatibilityError(RuntimeError):
    """Installed ADK does not satisfy the verified adapter contract."""


class AdkExecutionLimitError(RuntimeError):
    """ADK emitted more events than the product execution policy allows."""


@dataclass(frozen=True, slots=True)
class _CompiledAdkWorkflow:
    name: str
    node: Workflow


class _ContextBridge(AdapterContext):
    def __init__(self, context: Context) -> None:
        self.context = context

    @property
    def state(self) -> MutableMapping[str, Any]:
        return cast(MutableMapping[str, Any], self.context.state)

    def state_snapshot(self) -> dict[str, Any]:
        return dict(self.context.state.to_dict())


class GoogleAdkRuntimeAdapter:
    def __init__(
        self,
        *,
        session_service: BaseSessionService | None = None,
        enforce_version: bool = True,
    ) -> None:
        if enforce_version and google.adk.__version__ != SUPPORTED_ADK_VERSION:
            raise AdkCompatibilityError(
                f"verified ADK version is {SUPPORTED_ADK_VERSION}; "
                f"installed {google.adk.__version__}"
            )
        self.session_service = (
            session_service or InMemorySessionService()  # type: ignore[no-untyped-call]
        )

    def compile(self, spec: GraphSpec) -> CompiledWorkflow:
        if spec.max_concurrency < 1:
            raise ValueError("max_concurrency must be positive")
        if not spec.nodes:
            raise ValueError("workflow requires at least one node")
        nodes: dict[str, Any] = {}
        for node_definition in spec.nodes:
            if node_definition.name == START_NODE or node_definition.name in nodes:
                raise ValueError(
                    f"duplicate or reserved node name: {node_definition.name}"
                )
            nodes[node_definition.name] = self._build_node(node_definition)
        edges: list[Any] = []
        has_start = False
        for edge_definition in spec.edges:
            source = (
                START
                if edge_definition.source == START_NODE
                else nodes.get(edge_definition.source)
            )
            target = nodes.get(edge_definition.target)
            if source is None or target is None:
                raise ValueError(
                    "edge references unknown node: "
                    f"{edge_definition.source}->{edge_definition.target}"
                )
            has_start = has_start or edge_definition.source == START_NODE
            edges.append(
                Edge(
                    from_node=source,
                    to_node=target,
                    route=edge_definition.route,
                )
            )
        if not has_start:
            raise ValueError("workflow requires an edge from __START__")
        return _CompiledAdkWorkflow(
            name=spec.name,
            node=Workflow(
                name=spec.name,
                edges=edges,
                max_concurrency=spec.max_concurrency,
            ),
        )

    async def run(
        self,
        workflow: CompiledWorkflow,
        *,
        user_id: str,
        session_id: str,
        input_value: Any,
        invocation_id: str | None = None,
        max_events: int = 10_000,
        state_delta: MutableMapping[str, Any] | None = None,
    ) -> AsyncIterator[RuntimeEvent]:
        compiled = self._require_compiled(workflow)
        content = types.Content(
            role="user",
            parts=[types.Part(text=_input_text(input_value))],
        )
        async for event in self._run_events(
            compiled,
            user_id=user_id,
            session_id=session_id,
            content=content,
            invocation_id=invocation_id,
            max_events=max_events,
            state_delta=dict(state_delta) if state_delta else None,
        ):
            yield event

    async def resume(
        self,
        workflow: CompiledWorkflow,
        *,
        user_id: str,
        session_id: str,
        interrupt_id: str,
        response: Any,
        invocation_id: str | None = None,
        max_events: int = 10_000,
    ) -> AsyncIterator[RuntimeEvent]:
        compiled = self._require_compiled(workflow)
        content = types.Content(
            role="user",
            parts=[
                types.Part(
                    function_response=types.FunctionResponse(
                        id=interrupt_id,
                        name="adk_request_input",
                        response={"result": response},
                    )
                )
            ],
        )
        async for event in self._run_events(
            compiled,
            user_id=user_id,
            session_id=session_id,
            content=content,
            invocation_id=invocation_id,
            max_events=max_events,
        ):
            yield event

    async def _run_events(
        self,
        workflow: _CompiledAdkWorkflow,
        *,
        user_id: str,
        session_id: str,
        content: types.Content,
        invocation_id: str | None,
        max_events: int,
        state_delta: MutableMapping[str, Any] | None = None,
    ) -> AsyncIterator[RuntimeEvent]:
        if max_events < 1:
            raise ValueError("max_events must be positive")
        runner = Runner(
            node=workflow.node,
            session_service=self.session_service,
            auto_create_session=True,
        )
        count = 0
        async for event in runner.run_async(
            user_id=user_id,
            session_id=session_id,
            invocation_id=invocation_id,
            new_message=content,
            state_delta=state_delta,
        ):
            count += 1
            if count > max_events:
                raise AdkExecutionLimitError("ADK event limit exceeded")
            yield _runtime_event(event)

    @staticmethod
    def _build_node(definition: GraphNode) -> Any:
        if definition.kind == "join":
            if definition.handler is not None:
                raise ValueError("join nodes cannot define handlers")
            return JoinNode(name=definition.name)
        if definition.handler is None:
            raise ValueError(f"function node {definition.name} requires a handler")
        handler = definition.handler

        async def invoke(node_input: Any, ctx: Context) -> Any:
            with traced_operation(
                "workflow.node",
                attributes={
                    "workflow.node_id": definition.name,
                    "workflow.node_kind": definition.kind,
                },
            ) as span:
                result = await handler(node_input, _ContextBridge(ctx))
                if isinstance(result, RuntimeInterrupt):
                    span.set_attribute("workflow.interrupted", True)
                elif result.route is not None:
                    span.set_attribute("workflow.route", str(result.route))
            if isinstance(result, RuntimeInterrupt):
                return RequestInput(
                    interrupt_id=result.interrupt_id,
                    message=result.message,
                    payload=result.payload,
                    response_schema=result.response_schema,
                )
            for key, value in result.state_delta.items():
                ctx.state[key] = value
            if result.route is not None:
                ctx.route = result.route
            return result.output

        return FunctionNode(
            func=invoke,
            name=definition.name,
            rerun_on_resume=definition.rerun_on_resume,
            timeout=definition.timeout_seconds,
        )

    @staticmethod
    def _require_compiled(workflow: CompiledWorkflow) -> _CompiledAdkWorkflow:
        if not isinstance(workflow, _CompiledAdkWorkflow):
            raise TypeError("workflow was not compiled by GoogleAdkRuntimeAdapter")
        return workflow


def _input_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _runtime_event(event: Event) -> RuntimeEvent:
    actions = event.actions
    node_path = event.node_info.path if event.node_info else None
    first_part = event.content.parts[0] if event.content and event.content.parts else None
    raw_type = (
        first_part.function_call.name
        if first_part is not None and first_part.function_call
        else None
    )
    return RuntimeEvent(
        event_id=event.id,
        invocation_id=event.invocation_id,
        author=event.author,
        node_path=node_path,
        output=event.output,
        route=actions.route,
        state_delta=dict(actions.state_delta),
        interrupt_ids=tuple(sorted(event.long_running_tool_ids or ())),
        raw_type=raw_type,
    )
