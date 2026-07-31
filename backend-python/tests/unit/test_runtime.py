"""Role lifecycle and dependency health tests."""

import asyncio

import pytest

from shrimpcrab.runtime import (
    DependencyProbe,
    LifecycleState,
    Role,
    RoleRuntime,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_runtime_starts_once_and_shuts_down_in_reverse_order() -> None:
    calls: list[str] = []

    async def start() -> None:
        calls.append("start")

    async def close_first() -> None:
        calls.append("close-first")

    async def close_second() -> None:
        calls.append("close-second")

    runtime = RoleRuntime(
        Role.WEB,
        startup_hooks=(start,),
        shutdown_hooks=(close_first, close_second),
    )

    await runtime.startup()
    await runtime.startup()
    assert runtime.state is LifecycleState.READY
    await runtime.shutdown()
    await runtime.shutdown()

    assert calls == ["start", "close-second", "close-first"]
    assert runtime.live is False
    assert str(runtime.state) == str(LifecycleState.STOPPED)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_startup_failure_marks_runtime_failed() -> None:
    async def fail() -> None:
        raise LookupError("fixture")

    runtime = RoleRuntime(Role.WORKFLOW_WORKER, startup_hooks=(fail,))

    with pytest.raises(LookupError):
        await runtime.startup()

    assert runtime.state is LifecycleState.FAILED
    assert runtime.failure_type == "LookupError"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_dependency_health_distinguishes_critical_and_optional() -> None:
    async def healthy() -> None:
        return None

    async def unhealthy() -> None:
        raise ConnectionError("details must not escape")

    runtime = RoleRuntime(
        Role.MEMORY_WORKER,
        probes=(
            DependencyProbe("postgres", healthy),
            DependencyProbe("telemetry", unhealthy, critical=False),
        ),
    )
    await runtime.startup()

    ready, statuses = await runtime.readiness()

    assert ready is True
    assert [item.healthy for item in statuses] == [True, False]
    assert statuses[1].error_type == "ConnectionError"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_critical_probe_timeout_blocks_readiness() -> None:
    async def slow() -> None:
        await asyncio.sleep(0.05)

    runtime = RoleRuntime(
        Role.WEB,
        probes=(DependencyProbe("slow", slow, timeout_seconds=0.001),),
    )
    await runtime.startup()

    ready, statuses = await runtime.readiness()

    assert ready is False
    assert statuses[0].error_type == "TimeoutError"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_created_runtime_can_stop_without_starting() -> None:
    runtime = RoleRuntime(Role.WEB)

    await runtime.shutdown()

    assert runtime.state is LifecycleState.STOPPED


@pytest.mark.unit
@pytest.mark.asyncio
async def test_invalid_lifecycle_transition_is_rejected() -> None:
    runtime = RoleRuntime(Role.WEB)
    await runtime.shutdown()

    with pytest.raises(RuntimeError, match="cannot start"):
        await runtime.startup()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_shutdown_timeout_marks_runtime_failed() -> None:
    async def slow_close() -> None:
        await asyncio.sleep(0.05)

    runtime = RoleRuntime(
        Role.WEB,
        shutdown_hooks=(slow_close,),
        shutdown_timeout_seconds=0.001,
    )
    await runtime.startup()

    with pytest.raises(TimeoutError):
        await runtime.shutdown()

    assert runtime.state is LifecycleState.FAILED
