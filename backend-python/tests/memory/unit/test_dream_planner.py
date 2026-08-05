from __future__ import annotations

from datetime import UTC, datetime

import pytest

from shrimpcrab.memory.consolidation.models import (
    ConsolidationPlan,
    DriftSignal,
    MemorySnapshot,
)
from shrimpcrab.memory.consolidation.planner import (
    DreamPlanner,
    _normalize_operations,
)


def snapshot(version_id: str) -> MemorySnapshot:
    return MemorySnapshot(
        memory_id=f"memory-{version_id}",
        version_id=version_id,
        type="project",
        topic_key=f"topic.{version_id}",
        description=f"description {version_id}",
        content=f"content {version_id}",
        importance=0.8,
        confidence=0.9,
        authority_rank=70,
        valid_from=datetime(2026, 7, 1, tzinfo=UTC),
        status="active",
        source_count=2,
    )


class FakeModel:
    def __init__(self, response: object) -> None:
        self.response = response

    async def ainvoke(self, messages):
        return _Message(self.response)


class _Message:
    def __init__(self, content: object) -> None:
        self.content = content


def make_planner(response: object) -> DreamPlanner:
    planner = DreamPlanner(
        model="test-model",
        base_url="https://llm.invalid/v1",
        api_key="test-key",
        timeout_seconds=1.0,
    )
    planner._model = FakeModel(response)
    return planner


@pytest.mark.asyncio
async def test_plan_parses_operations() -> None:
    planner = make_planner(
        '{"operations": [{"op": "archive", "versionId": "v1", '
        '"reason": "stale"}, {"op": "bogus", "reason": "x"}]}'
    )

    plan = await planner.plan(
        project_context="ctx",
        memories=(snapshot("v1"),),
        signals=(),
        max_operations=5,
    )

    assert isinstance(plan, ConsolidationPlan)
    assert len(plan.operations) == 1
    assert plan.operations[0].op == "archive"
    assert plan.operations[0].version_id == "v1"


@pytest.mark.asyncio
async def test_plan_fails_open_to_empty() -> None:
    planner = make_planner(None)

    plan = await planner.plan(
        project_context="ctx",
        memories=(snapshot("v1"),),
        signals=(),
        max_operations=5,
    )

    assert plan.operations == ()


@pytest.mark.asyncio
async def test_plan_respects_operation_cap() -> None:
    planner = make_planner(
        '{"operations": ['
        '{"op": "archive", "versionId": "v1", "reason": "a"},'
        '{"op": "archive", "versionId": "v2", "reason": "b"},'
        '{"op": "archive", "versionId": "v3", "reason": "c"}'
        "]}"
    )

    plan = await planner.plan(
        project_context="ctx",
        memories=(snapshot("v1"), snapshot("v2"), snapshot("v3")),
        signals=(),
        max_operations=2,
    )

    assert len(plan.operations) == 2


def test_normalize_operations_skips_missing_reason_and_bad_content() -> None:
    operations = _normalize_operations(
        {
            "operations": [
                {"op": "merge", "reason": "", "content": "x"},
                {"op": "supersede", "versionId": "v1", "reason": "ok"},
                {"op": "archive", "reason": "stale"},
                {"op": "unknown", "reason": "x"},
            ]
        },
        max_operations=10,
    )

    assert len(operations) == 2
    assert operations[0].op == "supersede"
    assert operations[0].version_id == "v1"
    assert operations[1].op == "archive"


def test_drift_signal_builders_are_typed() -> None:
    signal = DriftSignal(
        version_id="v1",
        kind="old",
        detail="30 days old",
    )
    assert signal.kind == "old"
