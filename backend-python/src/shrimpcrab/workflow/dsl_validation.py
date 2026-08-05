"""Workflow DSL structural and graph validation with stable issue codes."""

from __future__ import annotations

from collections import Counter, defaultdict, deque
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError

from shrimpcrab.api.workflow_models import WorkflowDsl


@dataclass(frozen=True, slots=True)
class DslIssue:
    code: str
    message: str
    node_id: str | None = None
    edge_id: str | None = None


class DslValidationError(ValueError):
    def __init__(self, issues: list[DslIssue]) -> None:
        self.issues = tuple(issues)
        super().__init__("; ".join(f"{issue.code}: {issue.message}" for issue in issues))


def validate_workflow_dsl(document: Mapping[str, Any]) -> WorkflowDsl:
    """Validate raw input while retaining stable, frontend-friendly error codes."""
    issues = _validate_raw(document)
    if issues:
        raise DslValidationError(issues)
    try:
        model = WorkflowDsl.model_validate(document)
    except ValidationError as exc:
        raise DslValidationError(
            [
                DslIssue(
                    "schema_validation_failed",
                    error["msg"],
                )
                for error in exc.errors()
            ]
        ) from exc
    graph_issues = _validate_graph(model)
    if graph_issues:
        raise DslValidationError(graph_issues)
    return model


def _validate_raw(document: Mapping[str, Any]) -> list[DslIssue]:
    issues: list[DslIssue] = []
    if document.get("schemaVersion") != "1.0":
        issues.append(
            DslIssue("unsupported_schema_version", "only Workflow DSL 1.0 is supported")
        )
    nodes = document.get("nodes")
    edges = document.get("edges")
    execution = document.get("execution")
    if not isinstance(nodes, list) or not isinstance(edges, list):
        issues.append(DslIssue("schema_validation_failed", "nodes and edges must be arrays"))
        return issues
    node_ids = [node.get("id") for node in nodes if isinstance(node, Mapping)]
    edge_ids = [edge.get("id") for edge in edges if isinstance(edge, Mapping)]
    for node_id, count in Counter(node_ids).items():
        if node_id is not None and count > 1:
            issues.append(
                DslIssue("duplicate_node_id", f"duplicate node id {node_id}", str(node_id))
            )
    for edge_id, count in Counter(edge_ids).items():
        if edge_id is not None and count > 1:
            issues.append(
                DslIssue("duplicate_edge_id", f"duplicate edge id {edge_id}", edge_id=str(edge_id))
            )
    starts = [
        node
        for node in nodes
        if isinstance(node, Mapping) and node.get("type") == "start"
    ]
    if len(starts) != 1:
        issues.append(DslIssue("invalid_start_count", "workflow requires exactly one start node"))
    entry = document.get("entryNodeId")
    if len(starts) != 1 or starts[0].get("id") != entry:
        issues.append(DslIssue("entry_not_start", "entryNodeId must reference the start node"))
    if not any(
        isinstance(node, Mapping) and node.get("type") == "end" for node in nodes
    ):
        issues.append(DslIssue("missing_end", "workflow requires at least one end node"))
    if not any(
        isinstance(node, Mapping) and node.get("type") == "agent" for node in nodes
    ):
        issues.append(DslIssue("missing_agent", "workflow requires at least one agent node"))
    known_ids = {str(node_id) for node_id in node_ids if node_id is not None}
    raw_outgoing: dict[str, list[str]] = defaultdict(list)
    for edge in edges:
        if not isinstance(edge, Mapping):
            continue
        edge_id = str(edge.get("id", ""))
        source = str(edge.get("from", ""))
        target = str(edge.get("to", ""))
        if source == target and source:
            issues.append(DslIssue("self_loop", "self loops are unsupported", source, edge_id))
        if source not in known_ids:
            issues.append(
                DslIssue("missing_edge_source", f"unknown edge source {source}", edge_id=edge_id)
            )
        if target not in known_ids:
            issues.append(
                DslIssue("missing_edge_target", f"unknown edge target {target}", edge_id=edge_id)
            )
        if source in known_ids and target in known_ids:
            raw_outgoing[source].append(target)
    for node in nodes:
        if not isinstance(node, Mapping) or node.get("type") != "condition":
            continue
        node_id = str(node.get("id", ""))
        branches = [
            edge.get("branch")
            for edge in edges
            if isinstance(edge, Mapping) and str(edge.get("from", "")) == node_id
        ]
        if branches.count("yes") != 1:
            issues.append(
                DslIssue(
                    "condition_missing_yes",
                    "condition requires exactly one yes branch",
                    node_id,
                )
            )
        if branches.count("no") != 1:
            issues.append(
                DslIssue(
                    "condition_missing_no",
                    "condition requires exactly one no branch",
                    node_id,
                )
            )
    for node in nodes:
        if not isinstance(node, Mapping) or node.get("type") != "approval":
            continue
        node_id = str(node.get("id", ""))
        prompt = node.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            issues.append(
                DslIssue(
                    "approval_missing_prompt",
                    "approval requires a non-empty prompt",
                    node_id,
                )
            )
        branches = [
            edge.get("branch")
            for edge in edges
            if isinstance(edge, Mapping)
            and str(edge.get("from", "")) == node_id
        ]
        if branches.count("approved") != 1:
            issues.append(
                DslIssue(
                    "approval_missing_approved",
                    "approval requires exactly one approved branch",
                    node_id,
                )
            )
        if branches.count("rejected") != 1:
            issues.append(
                DslIssue(
                    "approval_missing_rejected",
                    "approval requires exactly one rejected branch",
                    node_id,
                )
            )
    if isinstance(entry, str):
        raw_reachable: set[str] = set()
        queue = deque([entry])
        while queue:
            current = queue.popleft()
            if current in raw_reachable:
                continue
            raw_reachable.add(current)
            queue.extend(raw_outgoing[current])
        end_ids = {
            str(node.get("id"))
            for node in nodes
            if isinstance(node, Mapping) and node.get("type") == "end"
        }
        if end_ids and not end_ids.intersection(raw_reachable):
            issues.append(DslIssue("end_unreachable", "no end node is reachable from entry"))
    if not isinstance(execution, Mapping):
        issues.append(DslIssue("schema_validation_failed", "execution must be an object"))
        return issues
    concurrency = execution.get("maxConcurrency")
    timeout = execution.get("timeoutSec")
    if not isinstance(concurrency, int) or isinstance(concurrency, bool) or concurrency < 1:
        issues.append(DslIssue("max_concurrency_minimum", "maxConcurrency must be at least 1"))
    elif concurrency > 128:
        issues.append(DslIssue("max_concurrency_exceeded", "maxConcurrency cannot exceed 128"))
    if not isinstance(timeout, int) or isinstance(timeout, bool) or timeout < 1:
        issues.append(DslIssue("timeout_minimum", "timeoutSec must be at least 1"))
    elif timeout > 86_400:
        issues.append(DslIssue("timeout_exceeded", "timeoutSec cannot exceed 86400"))
    mode = execution.get("mode")
    max_iterations = execution.get("maxIterations")
    if mode == "state-machine" and (
        not isinstance(max_iterations, int)
        or isinstance(max_iterations, bool)
        or max_iterations < 1
    ):
        issues.append(
            DslIssue("max_iterations_required", "state-machine requires positive maxIterations")
        )
    elif isinstance(max_iterations, int) and max_iterations > 10_000:
        issues.append(DslIssue("max_iterations_exceeded", "maxIterations cannot exceed 10000"))
    return issues


def _validate_graph(model: WorkflowDsl) -> list[DslIssue]:
    issues: list[DslIssue] = []
    nodes = {str(node.id): node for node in model.nodes}
    outgoing: dict[str, list[Any]] = defaultdict(list)
    incoming: dict[str, list[Any]] = defaultdict(list)
    for edge in model.edges:
        source = str(edge.source)
        target = str(edge.target)
        outgoing[source].append(edge)
        incoming[target].append(edge)
        source_node = nodes[source]
        if (
            edge.branch is not None
            and source_node.type not in {"condition", "approval"}
        ):
            issues.append(
                DslIssue(
                    "branch_source_not_condition",
                    "branch labels are valid only on condition or approval edges",
                    source,
                    str(edge.id),
                )
            )
    for node_id, node in nodes.items():
        if node.type == "start" and incoming[node_id]:
            issues.append(
                DslIssue("start_has_incoming", "start cannot have incoming edges", node_id)
            )
        if node.type == "end" and outgoing[node_id]:
            issues.append(DslIssue("end_has_outgoing", "end cannot have outgoing edges", node_id))
        if node.type != "end" and not outgoing[node_id]:
            issues.append(
                DslIssue("node_has_no_exit", "non-end node has no outgoing edge", node_id)
            )
        if node.type != "start" and not incoming[node_id]:
            issues.append(
                DslIssue(
                    "node_unreachable",
                    "non-start node has no incoming edge",
                    node_id,
                )
            )
        if node.type == "condition":
            branches = [edge.branch for edge in outgoing[node_id]]
            if branches.count("yes") != 1:
                issues.append(
                    DslIssue(
                        "condition_missing_yes",
                        "condition requires exactly one yes branch",
                        node_id,
                    )
                )
            if branches.count("no") != 1:
                issues.append(
                    DslIssue(
                        "condition_missing_no",
                        "condition requires exactly one no branch",
                        node_id,
                    )
                )
            if any(branch not in {"yes", "no"} for branch in branches):
                issues.append(
                    DslIssue(
                        "condition_unlabelled_edge",
                        "all condition edges require yes/no",
                        node_id,
                    )
                )
    reachable = _reachable(str(model.entry_node_id), outgoing)
    issues.extend(
        DslIssue("node_unreachable", "node is unreachable from entry", node_id)
        for node_id in nodes.keys() - reachable
    )
    ends = {node_id for node_id, node in nodes.items() if node.type == "end"}
    reverse_reachable: set[str] = set()
    queue = deque(ends)
    while queue:
        current = queue.popleft()
        if current in reverse_reachable:
            continue
        reverse_reachable.add(current)
        queue.extend(str(edge.source) for edge in incoming[current])
    if not ends.intersection(reachable):
        issues.append(DslIssue("end_unreachable", "no end node is reachable from entry"))
    issues.extend(
            DslIssue("unsafe_termination", "reachable node has no path to an end", node_id)
        for node_id in reachable - reverse_reachable
    )
    if _has_cycle(str(model.entry_node_id), outgoing) and model.execution.mode != "state-machine":
        issues.append(
            DslIssue("cycle_requires_state_machine", "cyclic workflows require state-machine mode")
        )
    return _deduplicate(issues)


def _reachable(entry: str, outgoing: Mapping[str, list[Any]]) -> set[str]:
    seen: set[str] = set()
    queue = deque([entry])
    while queue:
        current = queue.popleft()
        if current in seen:
            continue
        seen.add(current)
        queue.extend(str(edge.target) for edge in outgoing[current])
    return seen


def _has_cycle(entry: str, outgoing: Mapping[str, list[Any]]) -> bool:
    visited: set[str] = set()
    active: set[str] = set()

    def visit(node_id: str) -> bool:
        if node_id in active:
            return True
        if node_id in visited:
            return False
        visited.add(node_id)
        active.add(node_id)
        found = any(visit(str(edge.target)) for edge in outgoing[node_id])
        active.remove(node_id)
        return found

    return visit(entry)


def _deduplicate(issues: list[DslIssue]) -> list[DslIssue]:
    return list(dict.fromkeys(issues))
