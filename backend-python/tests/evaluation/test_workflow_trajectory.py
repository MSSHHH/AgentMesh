"""Regression gates for trajectory assertions and trace correlation."""

from __future__ import annotations

from typing import Any

import pytest
from evaluation.workflow_trajectory import assert_trajectory


@pytest.mark.evaluation
def test_trajectory_assertion_covers_branch_approval_retry_and_recovery() -> None:
    events: list[dict[str, Any]] = [
        {"sequence": 1, "type": "execution.queued", "nodeId": None},
        {"sequence": 2, "type": "activation.succeeded", "nodeId": "condition"},
        {"sequence": 3, "type": "runtime.event", "nodeId": "approve", "details": {
            "route": "approved", "traceId": "a" * 32, "spanId": "b" * 16,
        }},
        {"sequence": 4, "type": "execution.interrupted", "nodeId": "approve"},
        {"sequence": 5, "type": "interrupt.responded", "nodeId": "approve"},
        {"sequence": 6, "type": "activation.orphaned", "nodeId": "worker"},
        {"sequence": 7, "type": "activation.started", "nodeId": "worker"},
        {"sequence": 8, "type": "activation.succeeded", "nodeId": "worker"},
        {"sequence": 9, "type": "execution.succeeded", "nodeId": None},
    ]

    result = assert_trajectory(
        events,
        required_types=(
            "execution.interrupted",
            "interrupt.responded",
            "activation.orphaned",
            "execution.succeeded",
        ),
        required_nodes=("condition", "approve", "worker"),
        require_trace_context=True,
    )

    assert result.passed
    assert result.checked_events == len(events)
    assert result.as_dict()["failures"] == []


@pytest.mark.evaluation
def test_trajectory_failure_locates_first_bad_event_without_content() -> None:
    result = assert_trajectory(
        [
            {"sequence": 2, "type": "runtime.event", "nodeId": "wrong", "details": {}},
            {"sequence": 1, "type": "execution.succeeded", "nodeId": None},
        ],
        required_types=("interrupt.responded",),
        required_nodes=("approve",),
        forbidden_nodes=("wrong",),
        require_trace_context=True,
    )

    assert not result.passed
    details = result.as_dict()["failures"]
    assert details[0]["sequence"] == 2
    assert details[0]["nodeId"] == "wrong"
    assert all("secret" not in str(item) for item in details)
