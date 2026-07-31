"""Canonical DSL validation, normalization, and compilation contracts."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from shrimpcrab.workflow.adapters.google_adk import GoogleAdkRuntimeAdapter
from shrimpcrab.workflow.compiler import (
    ConditionRoutingError,
    IterationLimitError,
    NodeInvocation,
    WorkflowCompiler,
)
from shrimpcrab.workflow.dsl_validation import DslValidationError
from shrimpcrab.workflow.results import NodeResultEnvelope

FIXTURES = (
    Path(__file__).parents[3]
    / "migration"
    / "python-adk2"
    / "contracts"
    / "workflow-dsl"
)


class FixtureExecutor:
    def __init__(self, routes: list[str] | None = None) -> None:
        self.routes = list(routes or [])
        self.invocations: list[NodeInvocation] = []

    async def execute(self, invocation: NodeInvocation) -> NodeResultEnvelope:
        self.invocations.append(invocation)
        route = (
            self.routes.pop(0)
            if self.routes and invocation.node_id in {"draft", "evaluator"}
            else None
        )
        return NodeResultEnvelope(
            text=f"{invocation.node_id}:{_input_text(invocation.input_value)}",
            route=route,  # type: ignore[arg-type]
            diagnostics={"nodeId": invocation.node_id},
        )


def _load(relative: str) -> dict[str, Any]:
    return json.loads((FIXTURES / relative).read_text(encoding="utf-8"))


def _input_text(value: Any) -> str:
    if isinstance(value, dict) and isinstance(value.get("text"), str):
        return value["text"]
    return str(value)


async def _events(document: dict[str, Any], executor: FixtureExecutor) -> list[Any]:
    compiler = WorkflowCompiler(executor)
    adapter = GoogleAdkRuntimeAdapter()
    workflow = adapter.compile(compiler.compile(compiler.parse(document)))
    return [
        event
        async for event in adapter.run(
            workflow,
            user_id="owner",
            session_id=document["name"],
            input_value="task",
            max_events=100,
        )
    ]


@pytest.mark.contract
def test_all_captured_validation_fixtures_have_expected_issue_codes() -> None:
    expectations = _load("fixture-expectations.json")
    compiler = WorkflowCompiler(FixtureExecutor())
    for fixture in expectations["valid"]:
        compiler.parse(_load(fixture["file"]))
    for fixture in expectations["invalid"]:
        with pytest.raises(DslValidationError) as raised:
            compiler.parse(_load(fixture["file"]))
        codes = {issue.code for issue in raised.value.issues}
        assert set(fixture["expectedErrors"]) <= codes, fixture["file"]


@pytest.mark.contract
def test_normalized_ir_serialization_is_deterministic_and_adk_free() -> None:
    compiler = WorkflowCompiler(FixtureExecutor())
    graph = compiler.parse(_load("valid/linear.json"))
    canonical = graph.canonical_json()
    assert canonical == graph.canonical_json()
    assert canonical.startswith('{"edges":')
    assert '"schema_version":"1.0"' in canonical
    assert "google.adk" not in canonical


@pytest.mark.contract
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fixture",
    ["linear", "parallel", "handoff", "fallback"],
)
async def test_valid_non_branching_fixtures_execute(fixture: str) -> None:
    executor = FixtureExecutor()
    events = await _events(_load(f"valid/{fixture}.json"), executor)
    assert events[-1].output is not None
    expected_agents = {
        node["id"]
        for node in _load(f"valid/{fixture}.json")["nodes"]
        if node["type"] == "agent"
    }
    assert {invocation.node_id for invocation in executor.invocations} == expected_agents


@pytest.mark.contract
@pytest.mark.asyncio
async def test_parallel_fixture_uses_join_and_runs_merge_once() -> None:
    executor = FixtureExecutor()
    document = _load("valid/parallel.json")
    compiler = WorkflowCompiler(executor)
    spec = compiler.compile(compiler.parse(document))
    assert any(node.kind == "join" and node.name.endswith("merge") for node in spec.nodes)
    await _events(document, executor)
    assert [item.node_id for item in executor.invocations].count("merge") == 1


@pytest.mark.contract
@pytest.mark.asyncio
async def test_condition_uses_only_structured_routes() -> None:
    yes_executor = FixtureExecutor(["yes"])
    yes_events = await _events(_load("valid/conditional.json"), yes_executor)
    assert yes_events[-1].output is not None
    assert "revise" not in {item.node_id for item in yes_executor.invocations}

    no_executor = FixtureExecutor(["no"])
    no_events = await _events(_load("valid/conditional.json"), no_executor)
    assert no_events[-1].output is not None
    assert "revise" in {item.node_id for item in no_executor.invocations}


@pytest.mark.contract
@pytest.mark.asyncio
async def test_invalid_condition_result_fails_instead_of_stalling() -> None:
    with pytest.raises(ConditionRoutingError):
        await _events(_load("valid/conditional.json"), FixtureExecutor())


@pytest.mark.contract
@pytest.mark.asyncio
async def test_bounded_cycle_converges_and_preserves_repeated_activations() -> None:
    executor = FixtureExecutor(["no", "yes"])
    events = await _events(_load("valid/cyclic.json"), executor)
    assert events[-1].output is not None
    optimizer_calls = [item for item in executor.invocations if item.node_id == "optimizer"]
    assert len(optimizer_calls) == 2


@pytest.mark.contract
@pytest.mark.asyncio
async def test_bounded_cycle_fails_at_iteration_limit() -> None:
    executor = FixtureExecutor(["no", "no", "no", "no"])
    with pytest.raises(IterationLimitError, match="maxIterations=3"):
        await _events(_load("valid/cyclic.json"), executor)
