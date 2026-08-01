"""Compile validated Workflow DSL IR into the project-owned runtime adapter."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from shrimpcrab.workflow.adapters.base import (
    AdapterContext,
    GraphEdge,
    GraphNode,
    GraphSpec,
    NodeResult,
)
from shrimpcrab.workflow.adapters.google_adk import START_NODE
from shrimpcrab.workflow.dsl_validation import validate_workflow_dsl
from shrimpcrab.workflow.ir import IREdge, IRGraph, IRNode, normalize_workflow
from shrimpcrab.workflow.results import NodeResultEnvelope


class ConditionRoutingError(RuntimeError):
    """A condition did not produce an allowed structured route."""


class IterationLimitError(RuntimeError):
    """A bounded state-machine attempted to exceed its activation limit."""


@dataclass(frozen=True, slots=True)
class NodeInvocation:
    node_id: str
    label: str
    kind: str | None
    role: str | None
    input_template: str | None
    input_value: Any
    state: Mapping[str, Any]
    agent_instance_id: str | None = None


class AgentNodeExecutor(Protocol):
    async def execute(self, invocation: NodeInvocation) -> NodeResultEnvelope: ...


class SemanticConditionRouter(Protocol):
    async def route(
        self,
        *,
        expression: str,
        input_value: Any,
    ) -> str: ...


class WorkflowCompiler:
    def __init__(
        self,
        executor: AgentNodeExecutor,
        *,
        semantic_router: SemanticConditionRouter | None = None,
    ) -> None:
        self.executor = executor
        self.semantic_router = semantic_router

    def parse(self, document: Mapping[str, Any]) -> IRGraph:
        return normalize_workflow(validate_workflow_dsl(document))

    def compile(self, graph: IRGraph) -> GraphSpec:
        runtime_names = {node.id: _node_name(node.id) for node in graph.nodes}
        backedges = _backedges(graph)
        incoming: dict[str, list[IREdge]] = defaultdict(list)
        for edge in graph.edges:
            incoming[edge.target].append(edge)
        join_targets = {
            target
            for target, edges in incoming.items()
            if len(edges) > 1
            and all(edge.branch is None for edge in edges)
            and all(edge not in backedges for edge in edges)
        }
        runtime_nodes: list[GraphNode] = [
            GraphNode(
                runtime_names[node.id],
                "function",
                self._handler(node, graph),
                timeout_seconds=float(graph.timeout_sec),
            )
            for node in graph.nodes
        ]
        runtime_nodes.extend(
            GraphNode(_join_name(target), "join") for target in sorted(join_targets)
        )
        runtime_nodes.extend(
                GraphNode(_guard_name(edge), "function", self._loop_guard(edge, graph))
            for edge in sorted(backedges, key=lambda item: item.id)
        )
        runtime_edges: list[GraphEdge] = [
            GraphEdge(START_NODE, runtime_names[graph.entry_node_id])
        ]
        for edge in graph.edges:
            source = runtime_names[edge.source]
            target = runtime_names[edge.target]
            route = edge.branch
            if edge in backedges:
                guard = _guard_name(edge)
                runtime_edges.append(GraphEdge(source, guard, route))
                runtime_edges.append(GraphEdge(guard, target))
            elif target in join_targets:
                runtime_edges.append(GraphEdge(source, _join_name(target), route))
            else:
                runtime_edges.append(GraphEdge(source, target, route))
        runtime_edges.extend(
            GraphEdge(_join_name(target), runtime_names[target])
            for target in sorted(join_targets)
        )
        return GraphSpec(
            name=_runtime_name(graph.name),
            nodes=tuple(runtime_nodes),
            edges=tuple(runtime_edges),
            max_concurrency=graph.max_concurrency,
        )

    def _handler(self, node: IRNode, graph: IRGraph) -> Any:
        config = dict(node.config)

        async def handle(node_input: Any, ctx: AdapterContext) -> NodeResult:
            if node.type == "start":
                # The runtime passes the workflow's initial user message to the
                # entry node as a Content object. ADK 2.5 does not propagate a
                # Content object returned by a function node to downstream
                # nodes (they receive None), so normalize it to plain text.
                text = _message_text(node_input)
                return NodeResult(
                    output=text,
                    state_delta={"workflow.input": text},
                )
            if node.type == "end":
                return NodeResult(
                    output=node_input,
                    state_delta={"workflow.result": node_input},
                )
            if node.type == "condition":
                route = _structured_route(node_input)
                if route is None and self.semantic_router is not None:
                    route = await self.semantic_router.route(
                        expression=str(config["expression"]),
                        input_value=node_input,
                    )
                if route not in {"yes", "no"}:
                    raise ConditionRoutingError(
                        f"condition {node.id} must produce structured route yes or no"
                    )
                return NodeResult(output=node_input, route=route)
            envelope = await self.executor.execute(
                NodeInvocation(
                    node_id=node.id,
                    label=node.label,
                    kind=_optional_string(config.get("kind")),
                    role=_optional_string(config.get("role")),
                    input_template=_optional_string(config.get("input_template")),
                    input_value=node_input,
                    state=ctx.state_snapshot(),
                    agent_instance_id=_optional_string(
                        config.get("agent_instance_id")
                    ),
                )
            )
            return NodeResult(
                output=envelope.model_dump(by_alias=True, mode="json"),
                state_delta={
                    f"workflow.node.{node.id}": envelope.model_dump(
                        by_alias=True,
                        mode="json",
                    )
                },
            )

        return handle


    @staticmethod
    def _loop_guard(edge: IREdge, graph: IRGraph) -> Any:
        maximum = graph.max_iterations
        if maximum is None:
            raise ValueError("cyclic graph is missing max_iterations")
        state_key = f"workflow.loop.{edge.id}.count"

        async def guard(node_input: Any, ctx: AdapterContext) -> NodeResult:
            count = int(ctx.state.get(state_key, 0)) + 1
            if count >= maximum:
                raise IterationLimitError(
                    f"workflow {graph.name} exceeded maxIterations={maximum}"
                )
            return NodeResult(output=node_input, state_delta={state_key: count})

        return guard


def _message_text(value: Any) -> str:
    """Extract plain text from an adapter message without importing ADK types."""

    if isinstance(value, str):
        return value
    if isinstance(value, dict) and isinstance(value.get("text"), str):
        return value["text"]
    parts = getattr(value, "parts", None)
    if isinstance(parts, (list, tuple)) and parts:
        first = parts[0]
        text = getattr(first, "text", None)
        if isinstance(text, str) and text:
            return text
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _structured_route(value: Any) -> str | None:
    if isinstance(value, NodeResultEnvelope):
        return value.route
    if isinstance(value, Mapping):
        route = value.get("route")
        return route if route in {"yes", "no"} else None
    return None


def _optional_string(value: Any) -> str | None:
    return str(value) if value is not None else None


def _runtime_name(name: str) -> str:
    normalized = "".join(character if character.isalnum() else "_" for character in name)
    return normalized.strip("_")[:100] or "workflow"


def _node_name(node_id: str) -> str:
    if node_id.isidentifier():
        return node_id
    readable = "".join(character if character.isalnum() else "_" for character in node_id)
    digest = hashlib.sha256(node_id.encode()).hexdigest()[:10]
    return f"node_{readable[:70]}_{digest}"


def _join_name(target: str) -> str:
    return f"__join__{target}"


def _guard_name(edge: IREdge) -> str:
    return f"__loop_guard__{edge.id}"


def _backedges(graph: IRGraph) -> set[IREdge]:
    outgoing: dict[str, list[IREdge]] = defaultdict(list)
    for edge in graph.edges:
        outgoing[edge.source].append(edge)
    visited: set[str] = set()
    active: set[str] = set()
    result: set[IREdge] = set()

    def visit(node_id: str) -> None:
        visited.add(node_id)
        active.add(node_id)
        for edge in outgoing[node_id]:
            if edge.target in active:
                result.add(edge)
            elif edge.target not in visited:
                visit(edge.target)
        active.remove(node_id)

    visit(graph.entry_node_id)
    return result
