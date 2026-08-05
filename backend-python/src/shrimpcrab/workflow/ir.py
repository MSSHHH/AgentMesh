"""Stable ADK-independent intermediate representation for Workflow DSL."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Any, Literal

from shrimpcrab.api.workflow_models import WorkflowDsl


@dataclass(frozen=True, slots=True)
class IRNode:
    id: str
    type: Literal["start", "agent", "condition", "approval", "end"]
    label: str
    config: tuple[tuple[str, Any], ...] = ()


@dataclass(frozen=True, slots=True)
class IREdge:
    id: str
    source: str
    target: str
    branch: Literal["yes", "no", "approved", "rejected"] | None = None


@dataclass(frozen=True, slots=True)
class IRGraph:
    schema_version: str
    name: str
    entry_node_id: str
    mode: Literal["dag", "state-machine"]
    max_concurrency: int
    timeout_sec: int
    max_iterations: int | None
    nodes: tuple[IRNode, ...]
    edges: tuple[IREdge, ...]

    def canonical_json(self) -> str:
        return json.dumps(
            asdict(self),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )


def normalize_workflow(model: WorkflowDsl) -> IRGraph:
    nodes: list[IRNode] = []
    for node in sorted(model.nodes, key=lambda item: str(item.id)):
        raw = node.model_dump(
            by_alias=False,
            exclude={"id", "type", "label", "position"},
            exclude_none=True,
        )
        nodes.append(
            IRNode(
                id=str(node.id),
                type=node.type,
                label=node.label,
                config=tuple(sorted(raw.items())),
            )
        )
    edges = tuple(
        IREdge(
            id=str(edge.id),
            source=str(edge.source),
            target=str(edge.target),
            branch=edge.branch,
        )
        for edge in sorted(model.edges, key=lambda item: str(item.id))
    )
    return IRGraph(
        schema_version=model.schema_version,
        name=model.name,
        entry_node_id=str(model.entry_node_id),
        mode=model.execution.mode,
        max_concurrency=model.execution.max_concurrency,
        timeout_sec=model.execution.timeout_sec,
        max_iterations=model.execution.max_iterations,
        nodes=tuple(nodes),
        edges=edges,
    )
