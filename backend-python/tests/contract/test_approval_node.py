"""Approval-node DSL validation and interrupt/routing behavior."""

from __future__ import annotations

import pytest

from shrimpcrab.workflow.adapters.base import RuntimeInterrupt
from shrimpcrab.workflow.compiler import WorkflowCompiler
from shrimpcrab.workflow.dsl_validation import DslValidationError


APPROVAL_DSL = {
    "schemaVersion": "1.0",
    "name": "Approval flow",
    "description": "Interrupt for user approval",
    "entryNodeId": "start",
    "nodes": [
        {"id": "start", "type": "start", "label": "Input"},
        {"id": "worker", "type": "agent", "label": "worker", "kind": "worker"},
        {
            "id": "approve",
            "type": "approval",
            "label": "Approval",
            "prompt": "Approve the change?",
        },
        {"id": "end-approved", "type": "end", "label": "Approved"},
        {"id": "end-rejected", "type": "end", "label": "Rejected"},
    ],
    "edges": [
        {"id": "e1", "from": "start", "to": "worker"},
        {"id": "e2", "from": "worker", "to": "approve"},
        {"id": "e3", "from": "approve", "to": "end-approved", "branch": "approved"},
        {
            "id": "e4",
            "from": "approve",
            "to": "end-rejected",
            "branch": "rejected",
        },
    ],
    "execution": {"mode": "dag", "maxConcurrency": 1, "timeoutSec": 300},
}


class StubExecutor:
    async def execute(self, invocation):
        raise AssertionError("agent executor must not run in these tests")


class StubContext:
    def __init__(self, state: dict) -> None:
        self._state = state

    @property
    def state(self):
        return self._state

    def state_snapshot(self) -> dict:
        return dict(self._state)


def compile_approval_node():
    compiler = WorkflowCompiler(StubExecutor())
    spec = compiler.compile(compiler.parse(APPROVAL_DSL))
    return next(node for node in spec.nodes if node.name == "approve")


def test_approval_dsl_is_valid() -> None:
    compiler = WorkflowCompiler(StubExecutor())
    graph = compiler.parse(APPROVAL_DSL)
    assert {node.type for node in graph.nodes} == {
        "start",
        "agent",
        "approval",
        "end",
    }


def test_approval_requires_prompt() -> None:
    dsl = {
        **APPROVAL_DSL,
        "nodes": [
            node
            for node in APPROVAL_DSL["nodes"]
            if not (node["type"] == "approval")
        ]
        + [
            {
                "id": "approve",
                "type": "approval",
                "label": "Approval",
            }
        ],
    }
    with pytest.raises(DslValidationError) as raised:
        WorkflowCompiler(StubExecutor()).parse(dsl)
    assert "approval_missing_prompt" in {
        issue.code for issue in raised.value.issues
    }


def test_approval_requires_approved_and_rejected_branches() -> None:
    dsl = {
        **APPROVAL_DSL,
        "edges": APPROVAL_DSL["edges"][:3],
    }
    with pytest.raises(DslValidationError) as raised:
        WorkflowCompiler(StubExecutor()).parse(dsl)
    codes = {issue.code for issue in raised.value.issues}
    assert "approval_missing_rejected" in codes


def test_branch_labels_still_rejected_on_agent_edges() -> None:
    dsl = {
        **APPROVAL_DSL,
        "edges": [
            {
                "id": "e1",
                "from": "start",
                "to": "worker",
                "branch": "approved",
            },
            *APPROVAL_DSL["edges"][1:],
        ],
    }
    with pytest.raises(DslValidationError) as raised:
        WorkflowCompiler(StubExecutor()).parse(dsl)
    assert "branch_source_not_condition" in {
        issue.code for issue in raised.value.issues
    }


@pytest.mark.asyncio
async def test_approval_handler_interrupts_then_routes() -> None:
    node = compile_approval_node()

    first = await node.handler("upstream", StubContext({}))

    assert isinstance(first, RuntimeInterrupt)
    assert first.interrupt_id == "approval:approve"
    assert first.message == "Approve the change?"

    approved = await node.handler(
        "upstream",
        StubContext(
            {"approval:approve": {"approved": True, "comment": "ok"}}
        ),
    )
    assert approved.route == "approved"
    assert approved.output["approved"] is True

    rejected = await node.handler(
        "upstream",
        StubContext({"approval:approve": {"approved": False}}),
    )
    assert rejected.route == "rejected"


@pytest.mark.asyncio
async def test_agent_handler_replays_stored_output_on_resume() -> None:
    compiler = WorkflowCompiler(StubExecutor())
    spec = compiler.compile(compiler.parse(APPROVAL_DSL))
    worker_node = next(node for node in spec.nodes if node.name == "worker")
    stored = {"text": "worker already ran", "route": None}

    result = await worker_node.handler(
        "ignored",
        StubContext(
            {"__workflow_resume": True, "workflow.node.worker": stored}
        ),
    )

    assert result.output == stored


@pytest.mark.asyncio
async def test_agent_handler_reruns_without_resume_marker() -> None:
    calls = []

    class RecordingExecutor:
        async def execute(self, invocation):
            calls.append(invocation.node_id)
            from shrimpcrab.workflow.results import NodeResultEnvelope

            return NodeResultEnvelope(text=f"ran {invocation.node_id}")

    compiler = WorkflowCompiler(RecordingExecutor())
    spec = compiler.compile(compiler.parse(APPROVAL_DSL))
    worker_node = next(node for node in spec.nodes if node.name == "worker")

    await worker_node.handler(
        "ignored",
        StubContext({"workflow.node.worker": {"text": "stored"}}),
    )

    assert calls == ["worker"]
