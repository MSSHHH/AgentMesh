"""Pinned Google ADK 2.x graph and adapter conformance suite."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import google.adk
import pytest
from google.adk import Context
from google.adk.events import Event
from google.adk.sessions import InMemorySessionService
from google.adk.workflow import Node

from shrimpcrab.workflow.adapters.base import (
    GraphEdge,
    GraphNode,
    GraphSpec,
    NodeResult,
    RuntimeInterrupt,
)
from shrimpcrab.workflow.adapters.google_adk import (
    START_NODE,
    SUPPORTED_ADK_VERSION,
    AdkCompatibilityError,
    GoogleAdkRuntimeAdapter,
)


async def _collect(iterator: Any) -> list[Any]:
    return [event async for event in iterator]


@pytest.mark.contract
@pytest.mark.asyncio
async def test_graph_function_branch_fanout_join_state_and_events() -> None:
    async def seed(node_input: Any, _ctx: Any) -> NodeResult:
        return NodeResult(output="seed", state_delta={"seeded": True})

    async def choose(node_input: Any, _ctx: Any) -> NodeResult:
        return NodeResult(output=node_input, route="parallel")

    async def left(node_input: Any, _ctx: Any) -> NodeResult:
        await asyncio.sleep(0)
        return NodeResult(output=f"left:{node_input}")

    async def right(node_input: Any, _ctx: Any) -> NodeResult:
        await asyncio.sleep(0)
        return NodeResult(output=f"right:{node_input}")

    async def finish(node_input: Any, _ctx: Any) -> NodeResult:
        return NodeResult(output={"joined": node_input})

    spec = GraphSpec(
        name="conformance_graph",
        max_concurrency=4,
        nodes=(
            GraphNode("seed", "function", seed),
            GraphNode("choose", "function", choose),
            GraphNode("left", "function", left),
            GraphNode("right", "function", right),
            GraphNode("join", "join"),
            GraphNode("finish", "function", finish),
        ),
        edges=(
            GraphEdge(START_NODE, "seed"),
            GraphEdge("seed", "choose"),
            GraphEdge("choose", "left", "parallel"),
            GraphEdge("choose", "right", "parallel"),
            GraphEdge("left", "join"),
            GraphEdge("right", "join"),
            GraphEdge("join", "finish"),
        ),
    )
    adapter = GoogleAdkRuntimeAdapter()
    workflow = adapter.compile(spec)

    events = await _collect(
        adapter.run(
            workflow,
            user_id="owner",
            session_id="fanout",
            input_value="start",
        )
    )

    paths = [event.node_path for event in events]
    assert any(path and "/left@" in path for path in paths)
    assert any(path and "/right@" in path for path in paths)
    assert events[-1].output == {
        "joined": {"left": "left:seed", "right": "right:seed"}
    }
    assert any(event.state_delta == {"seeded": True} for event in events)
    assert [event.event_id for event in events] == list(
        dict.fromkeys(event.event_id for event in events)
    )


@pytest.mark.contract
@pytest.mark.asyncio
async def test_bounded_cycle_routes_to_termination() -> None:
    async def increment(_node_input: Any, ctx: Any) -> NodeResult:
        count = int(ctx.state.get("count", 0)) + 1
        return NodeResult(output=count, state_delta={"count": count})

    async def route(node_input: Any, _ctx: Any) -> NodeResult:
        return NodeResult(output=node_input, route=int(node_input) < 3)

    async def finish(node_input: Any, _ctx: Any) -> NodeResult:
        return NodeResult(output=f"done:{node_input}")

    adapter = GoogleAdkRuntimeAdapter()
    workflow = adapter.compile(
        GraphSpec(
            name="bounded_cycle",
            nodes=(
                GraphNode("increment", "function", increment),
                GraphNode("route", "function", route),
                GraphNode("finish", "function", finish),
            ),
            edges=(
                GraphEdge(START_NODE, "increment"),
                GraphEdge("increment", "route"),
                GraphEdge("route", "increment", True),
                GraphEdge("route", "finish", False),
            ),
        )
    )

    events = await _collect(
        adapter.run(
            workflow,
            user_id="owner",
            session_id="cycle",
            input_value="start",
            max_events=20,
        )
    )

    assert events[-1].output == "done:3"
    assert sum(
        bool(event.node_path and "/increment@" in event.node_path)
        for event in events
    ) == 3


@pytest.mark.contract
@pytest.mark.asyncio
async def test_interrupt_resume_reconstructs_from_session_events() -> None:
    async def approval(_node_input: Any, _ctx: Any) -> RuntimeInterrupt:
        return RuntimeInterrupt(
            interrupt_id="approval",
            message="Approve?",
            response_schema=bool,
        )

    async def finish(node_input: Any, _ctx: Any) -> NodeResult:
        return NodeResult(output={"approved": node_input})

    sessions = InMemorySessionService()  # type: ignore[no-untyped-call]
    adapter = GoogleAdkRuntimeAdapter(session_service=sessions)
    workflow = adapter.compile(
        GraphSpec(
            name="interrupt_resume",
            nodes=(
                GraphNode("approval", "function", approval),
                GraphNode("finish", "function", finish),
            ),
            edges=(
                GraphEdge(START_NODE, "approval"),
                GraphEdge("approval", "finish"),
            ),
        )
    )
    interrupted = await _collect(
        adapter.run(
            workflow,
            user_id="owner",
            session_id="interrupt",
            input_value="start",
        )
    )
    assert interrupted[-1].interrupt_ids == ("approval",)

    resumed = await _collect(
        adapter.resume(
            workflow,
            user_id="owner",
            session_id="interrupt",
            interrupt_id="approval",
            response=True,
            invocation_id=interrupted[-1].invocation_id,
        )
    )

    assert resumed[-1].output == {"approved": True}
    session = await sessions.get_session(
        app_name="interrupt_resume",
        user_id="owner",
        session_id="interrupt",
    )
    assert session is not None
    assert len(session.events) >= 4


@pytest.mark.contract
@pytest.mark.asyncio
async def test_cancellation_reaches_async_node_boundary() -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def slow(_node_input: Any, _ctx: Any) -> NodeResult:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        return NodeResult(output="unreachable")

    adapter = GoogleAdkRuntimeAdapter()
    workflow = adapter.compile(
        GraphSpec(
            name="cancellation",
            nodes=(GraphNode("slow", "function", slow),),
            edges=(GraphEdge(START_NODE, "slow"),),
        )
    )

    async def consume() -> None:
        async for _ in adapter.run(
            workflow,
            user_id="owner",
            session_id="cancel",
            input_value="start",
        ):
            pass

    task = asyncio.create_task(consume())
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(cancelled.wait(), timeout=1)


class CustomNode(Node):
    async def run_node_impl(
        self, *, ctx: Context, node_input: Any
    ) -> AsyncGenerator[Any, None]:
        yield Event(output={"custom": node_input})


@pytest.mark.contract
def test_custom_node_and_upgrade_surface_are_available() -> None:
    assert google.adk.__version__ == SUPPORTED_ADK_VERSION
    assert CustomNode(name="custom").name == "custom"
    assert {"node", "session_service"} <= set(
        inspect.signature(google.adk.Runner).parameters
    )
    assert {"edges", "max_concurrency"} <= set(
        inspect.signature(google.adk.Workflow).parameters
    )
    with pytest.raises(AdkCompatibilityError):
        original = google.adk.__version__
        try:
            google.adk.__version__ = "future"
            GoogleAdkRuntimeAdapter()
        finally:
            google.adk.__version__ = original


@pytest.mark.contract
def test_adk_imports_are_confined_to_adapter() -> None:
    source_root = Path(__file__).resolve().parents[2] / "src/shrimpcrab"
    offenders = []
    for path in source_root.rglob("*.py"):
        if path.name == "google_adk.py":
            continue
        if "google.adk" in path.read_text(encoding="utf-8"):
            offenders.append(path)
    assert offenders == []
