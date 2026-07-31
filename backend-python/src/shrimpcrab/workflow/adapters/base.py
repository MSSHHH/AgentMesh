"""ADK-free workflow runtime interface used by product code."""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, MutableMapping
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

RouteValue = bool | int | str


class AdapterContext(Protocol):
    @property
    def state(self) -> MutableMapping[str, Any]: ...

    def state_snapshot(self) -> Mapping[str, Any]: ...


@dataclass(frozen=True, slots=True)
class NodeResult:
    output: Any = None
    route: RouteValue | list[RouteValue] | None = None
    state_delta: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RuntimeInterrupt:
    interrupt_id: str
    message: str
    payload: Any = None
    response_schema: Any = None


NodeHandler = Callable[
    [Any, AdapterContext], Awaitable[NodeResult | RuntimeInterrupt]
]


@dataclass(frozen=True, slots=True)
class GraphNode:
    name: str
    kind: Literal["function", "join"]
    handler: NodeHandler | None = None
    rerun_on_resume: bool = False
    timeout_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class GraphEdge:
    source: str
    target: str
    route: RouteValue | list[RouteValue] | None = None


@dataclass(frozen=True, slots=True)
class GraphSpec:
    name: str
    nodes: tuple[GraphNode, ...]
    edges: tuple[GraphEdge, ...]
    max_concurrency: int = 1


class CompiledWorkflow(Protocol):
    @property
    def name(self) -> str: ...


@dataclass(frozen=True, slots=True)
class RuntimeEvent:
    event_id: str
    invocation_id: str
    author: str
    node_path: str | None
    output: Any = None
    route: RouteValue | list[RouteValue] | None = None
    state_delta: Mapping[str, Any] = field(default_factory=dict)
    interrupt_ids: tuple[str, ...] = ()
    raw_type: str | None = None


class WorkflowRuntimeAdapter(Protocol):
    def compile(self, spec: GraphSpec) -> CompiledWorkflow: ...

    def run(
        self,
        workflow: CompiledWorkflow,
        *,
        user_id: str,
        session_id: str,
        input_value: Any,
        invocation_id: str | None = None,
        max_events: int = 10_000,
    ) -> AsyncIterator[RuntimeEvent]: ...

    def resume(
        self,
        workflow: CompiledWorkflow,
        *,
        user_id: str,
        session_id: str,
        interrupt_id: str,
        response: Any,
        invocation_id: str | None = None,
        max_events: int = 10_000,
    ) -> AsyncIterator[RuntimeEvent]: ...
