"""Shared lifecycle and dependency-health model for all process roles."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from time import monotonic

LifecycleHook = Callable[[], Awaitable[None]]
DependencyCheck = Callable[[], Awaitable[None]]


class Role(StrEnum):
    """Independently deployable process roles."""

    WEB = "web"
    WORKFLOW_WORKER = "workflow-worker"
    MEMORY_WORKER = "memory-worker"


class LifecycleState(StrEnum):
    """Role lifecycle visible to health checks."""

    CREATED = "created"
    STARTING = "starting"
    READY = "ready"
    DRAINING = "draining"
    STOPPED = "stopped"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class DependencyProbe:
    """One bounded dependency health check."""

    name: str
    check: DependencyCheck
    critical: bool = True
    timeout_seconds: float = 2.0


@dataclass(frozen=True, slots=True)
class DependencyStatus:
    """Safe result exposed by a dependency health endpoint."""

    name: str
    healthy: bool
    critical: bool
    latency_ms: float
    error_type: str | None = None


class RoleRuntime:
    """Own role startup, readiness, dependency checks, and graceful shutdown."""

    def __init__(
        self,
        role: Role,
        *,
        probes: Sequence[DependencyProbe] = (),
        startup_hooks: Sequence[LifecycleHook] = (),
        shutdown_hooks: Sequence[LifecycleHook] = (),
        shutdown_timeout_seconds: float = 30.0,
    ) -> None:
        self.role = role
        self.state = LifecycleState.CREATED
        self.probes = tuple(probes)
        self.startup_hooks = tuple(startup_hooks)
        self.shutdown_hooks = tuple(shutdown_hooks)
        self.shutdown_timeout_seconds = shutdown_timeout_seconds
        self.failure_type: str | None = None
        self._lifecycle_lock = asyncio.Lock()

    @property
    def live(self) -> bool:
        """A stopped or failed process must be replaced."""

        return self.state not in {LifecycleState.STOPPED, LifecycleState.FAILED}

    async def startup(self) -> None:
        """Run startup hooks once and become ready only after they succeed."""

        async with self._lifecycle_lock:
            if self.state is LifecycleState.READY:
                return
            if self.state is not LifecycleState.CREATED:
                raise RuntimeError(f"cannot start role from state {self.state}")
            self.state = LifecycleState.STARTING
            try:
                for hook in self.startup_hooks:
                    await hook()
            except Exception as error:
                self.failure_type = type(error).__name__
                self.state = LifecycleState.FAILED
                raise
            self.state = LifecycleState.READY

    async def shutdown(self) -> None:
        """Stop accepting work, then execute cleanup hooks in reverse order."""

        async with self._lifecycle_lock:
            if self.state is LifecycleState.STOPPED:
                return
            if self.state is LifecycleState.CREATED:
                self.state = LifecycleState.STOPPED
                return
            self.state = LifecycleState.DRAINING
            try:
                async with asyncio.timeout(self.shutdown_timeout_seconds):
                    for hook in reversed(self.shutdown_hooks):
                        await hook()
            except Exception as error:
                self.failure_type = type(error).__name__
                self.state = LifecycleState.FAILED
                raise
            self.state = LifecycleState.STOPPED

    async def dependency_statuses(self) -> tuple[DependencyStatus, ...]:
        """Run all health probes concurrently with individual timeouts."""

        async def execute(probe: DependencyProbe) -> DependencyStatus:
            started = monotonic()
            try:
                async with asyncio.timeout(probe.timeout_seconds):
                    await probe.check()
            except Exception as error:
                return DependencyStatus(
                    name=probe.name,
                    healthy=False,
                    critical=probe.critical,
                    latency_ms=round((monotonic() - started) * 1000, 3),
                    error_type=type(error).__name__,
                )
            return DependencyStatus(
                name=probe.name,
                healthy=True,
                critical=probe.critical,
                latency_ms=round((monotonic() - started) * 1000, 3),
            )

        return tuple(await asyncio.gather(*(execute(probe) for probe in self.probes)))

    async def readiness(self) -> tuple[bool, tuple[DependencyStatus, ...]]:
        """Return ready only when lifecycle and all critical dependencies are healthy."""

        statuses = await self.dependency_statuses()
        dependencies_ready = all(item.healthy or not item.critical for item in statuses)
        return self.state is LifecycleState.READY and dependencies_ready, statuses
