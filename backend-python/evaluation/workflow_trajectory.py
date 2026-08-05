"""Deterministic assertions for durable Workflow trajectories.

The quality gate intentionally treats the event stream as the source of truth:
event order, node routing, interrupt handling, and trace correlation are
objective checks and do not use an LLM judge.  The returned failure locator is
safe to attach to Promptfoo metadata and points at the first offending event.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

_TRACE_ID = re.compile(r"^[0-9a-f]{32}$")
_SPAN_ID = re.compile(r"^[0-9a-f]{16}$")


@dataclass(frozen=True, slots=True)
class TrajectoryFailure:
    assertion: str
    message: str
    sequence: int | None = None
    event_type: str | None = None
    node_id: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "assertion": self.assertion,
            "message": self.message,
            "sequence": self.sequence,
            "eventType": self.event_type,
            "nodeId": self.node_id,
        }


@dataclass(frozen=True, slots=True)
class TrajectoryResult:
    passed: bool
    checked_events: int
    failures: tuple[TrajectoryFailure, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "checkedEvents": self.checked_events,
            "failures": [failure.as_dict() for failure in self.failures],
        }


def assert_trajectory(
    events: Iterable[Mapping[str, Any]],
    *,
    required_types: Iterable[str] = (),
    required_nodes: Iterable[str] = (),
    forbidden_nodes: Iterable[str] = (),
    require_trace_context: bool = False,
) -> TrajectoryResult:
    """Validate one execution event stream and locate the first failures.

    ``events`` accepts the public API shape (camelCase) and the internal
    durable shape (snake_case).  Only bounded metadata is inspected; model
    input/output content is never included in failure messages.
    """

    normalized = [_normalize_event(event) for event in events]
    failures: list[TrajectoryFailure] = []
    previous_sequence = 0
    seen_types: set[str] = set()
    seen_nodes: set[str] = set()

    for event in normalized:
        sequence = event["sequence"]
        event_type = event["type"]
        node_id = event["nodeId"]
        seen_types.add(event_type)
        if node_id:
            seen_nodes.add(node_id)
        if sequence <= previous_sequence:
            failures.append(
                TrajectoryFailure(
                    "strict_sequence",
                    f"event sequence {sequence} is not after {previous_sequence}",
                    sequence,
                    event_type,
                    node_id,
                )
            )
        previous_sequence = max(previous_sequence, sequence)
        if node_id in set(forbidden_nodes):
            failures.append(
                TrajectoryFailure(
                    "forbidden_node",
                    "forbidden node appeared in the trajectory",
                    sequence,
                    event_type,
                    node_id,
                )
            )
        if require_trace_context and event_type == "runtime.event":
            details = event["details"]
            trace_id = details.get("traceId")
            span_id = details.get("spanId")
            if (
                not isinstance(trace_id, str)
                or not _TRACE_ID.fullmatch(trace_id)
                or int(trace_id, 16) == 0
            ):
                failures.append(
                    TrajectoryFailure(
                        "trace_context",
                        "runtime event has no valid trace id",
                        sequence,
                        event_type,
                        node_id,
                    )
                )
            if (
                not isinstance(span_id, str)
                or not _SPAN_ID.fullmatch(span_id)
                or int(span_id, 16) == 0
            ):
                failures.append(
                    TrajectoryFailure(
                        "trace_context",
                        "runtime event has no valid span id",
                        sequence,
                        event_type,
                        node_id,
                    )
                )

    for expected in required_types:
        if expected not in seen_types:
            failures.extend(
                [
                    TrajectoryFailure(
                        "required_event_type",
                        f"required event type is missing: {expected}",
                    )
                ]
            )
    for expected in required_nodes:
        if expected not in seen_nodes:
            failures.extend(
                [
                    TrajectoryFailure(
                        "required_node",
                        f"required node is missing: {expected}",
                    )
                ]
            )

    return TrajectoryResult(
        passed=not failures,
        checked_events=len(normalized),
        failures=tuple(failures),
    )


def _normalize_event(event: Mapping[str, Any]) -> dict[str, Any]:
    sequence = event.get("sequence", event.get("eventSequence", 0))
    try:
        sequence_value = int(sequence)
    except (TypeError, ValueError):
        sequence_value = 0
    event_type = event.get("type", event.get("eventType", ""))
    node_id = event.get("nodeId", event.get("node_id"))
    details = event.get("details", event.get("payload", {}))
    return {
        "sequence": sequence_value,
        "type": str(event_type),
        "nodeId": str(node_id) if node_id is not None else None,
        "details": details if isinstance(details, Mapping) else {},
    }
