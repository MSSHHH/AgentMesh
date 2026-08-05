"""OpenTelemetry spans prove the agent path is observable and routable."""

from __future__ import annotations

from typing import Any

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from shrimpcrab.workflow.adapters.base import GraphEdge, GraphNode, GraphSpec, NodeResult
from shrimpcrab.workflow.adapters.google_adk import START_NODE, GoogleAdkRuntimeAdapter


async def _collect(iterator: Any) -> list[Any]:
    return [event async for event in iterator]


@pytest.mark.contract
@pytest.mark.asyncio
async def test_agent_trace_contains_node_and_route_attributes() -> None:
    provider = TracerProvider()
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)

    async def worker(value: Any, _ctx: Any) -> NodeResult:
        return NodeResult(output=value, route="yes")

    adapter = GoogleAdkRuntimeAdapter()
    workflow = adapter.compile(
        GraphSpec(
            name="trace_regression",
            nodes=(GraphNode("worker", "function", worker),),
            edges=(GraphEdge(START_NODE, "worker"),),
        )
    )
    await _collect(
        adapter.run(
            workflow,
            user_id="trace-owner",
            session_id="trace-session",
            input_value="trace task",
        )
    )

    spans = exporter.get_finished_spans()
    node_spans = [span for span in spans if span.name == "workflow.node"]
    assert node_spans
    span = node_spans[-1]
    assert span.attributes["workflow.node_id"] == "worker"
    assert span.attributes["workflow.node_kind"] == "function"
    assert span.attributes["workflow.route"] == "yes"
    assert span.get_span_context().trace_id != 0
