"""Long-running leased workflow/chat job dispatcher."""

import asyncio
import uuid
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any

from shrimpcrab.chat.service import ChatAgentJobHandler
from shrimpcrab.memory.gateway import MemoryGateway
from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.durability_models import BackgroundJob
from shrimpcrab.persistence.jobs import FailureClass, JobLease, JobRepository
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore
from shrimpcrab.workflow.service import AgentBackend, WorkflowExecutionService


class WorkflowWorkerService:
    """Acquire jobs in short transactions and heartbeat while handlers execute."""

    def __init__(
        self,
        database: Database,
        *,
        agent_backend: AgentBackend,
        memory_gateway: MemoryGateway | None,
        artifacts: ArtifactStore | None = None,
        worker_id: str | None = None,
        lease_seconds: int = 45,
        heartbeat_seconds: int = 10,
        poll_interval_seconds: float = 0.5,
    ) -> None:
        self.database = database
        self.agent_backend = agent_backend
        self.memory_gateway = memory_gateway
        self.artifacts = artifacts
        self.worker_id = worker_id or f"workflow-{uuid.uuid4().hex}"
        self.lease_seconds = lease_seconds
        self.heartbeat_seconds = heartbeat_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self._stop = asyncio.Event()

    async def run(self) -> None:
        while not self._stop.is_set():
            lease = await self._acquire()
            if lease is None:
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._stop.wait(), timeout=self.poll_interval_seconds
                    )
                continue
            await self._handle(lease)

    def stop(self) -> None:
        self._stop.set()

    async def _acquire(self) -> JobLease | None:
        async with self.database.session() as session:
            leases = await JobRepository(session).acquire(
                queue="workflow",
                worker_id=self.worker_id,
                limit=1,
                lease_seconds=self.lease_seconds,
            )
            return leases[0] if leases else None

    async def _handle(self, lease: JobLease) -> None:
        heartbeat = asyncio.create_task(self._heartbeat(lease))
        try:
            result = await self._dispatch(lease)
        except Exception as error:
            async with self.database.session() as session:
                await JobRepository(session).fail(
                    lease,
                    classification=FailureClass.RETRYABLE,
                    error_code=type(error).__name__,
                    error_detail=str(error)[:2_000],
                )
        else:
            async with self.database.session() as session:
                await JobRepository(session).complete(lease, result=result)
        finally:
            heartbeat.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat

    async def _dispatch(self, lease: JobLease) -> dict[str, Any]:
        async with self.database.session() as session:
            job = await session.get(BackgroundJob, lease.job_id)
            if job is None:
                raise ValueError("leased job is unavailable")
            kind = job.kind
            payload = dict(job.payload)
            principal = Principal(job.tenant_id)
        if kind in {"workflow.execute", "workflow.resume"}:
            execution_id = str(payload["executionId"])
            await WorkflowExecutionService(
                self.database,
                agent_backend=self.agent_backend,
                memory_gateway=self.memory_gateway,
                artifacts=self.artifacts,
            ).execute(principal, execution_id, worker_id=self.worker_id)
            return {"executionId": execution_id, "completed": True}
        if kind == "chat-agent-invocation":
            return await ChatAgentJobHandler(
                self.database,
                self.agent_backend,
                memory_gateway=self.memory_gateway,
            )(lease)
        raise ValueError(f"unsupported workflow job kind: {kind}")

    async def _heartbeat(self, initial: JobLease) -> None:
        lease = initial
        while True:
            await asyncio.sleep(self.heartbeat_seconds)
            async with self.database.session() as session:
                lease = await JobRepository(session).heartbeat(
                    lease, lease_seconds=self.lease_seconds
                )

    async def recover_expired(self) -> tuple[int, int]:
        async with self.database.session() as session:
            return await JobRepository(session).recover_expired(queue="workflow")

    async def heartbeat_snapshot(self) -> dict[str, Any]:
        return {
            "workerId": self.worker_id,
            "stopping": self._stop.is_set(),
            "observedAt": datetime.now(UTC).isoformat(),
        }
