"""Bridge shared platform jobs into the validated Project Memory worker."""

import asyncio
import uuid
from typing import Any

from shrimpcrab.config import Settings as BackendSettings
from shrimpcrab.memory.config import Settings as ProjectMemorySettings
from shrimpcrab.memory.contracts import (
    CurationJobRequest,
    ProjectMemoryDeletionRequest,
    curation_job_idempotency_key,
)
from shrimpcrab.memory.repositories.reviews import ProjectDeletionRepository
from shrimpcrab.memory.runtime import Runtime, build_worker
from shrimpcrab.memory.shared import settings_from_backend
from shrimpcrab.memory.worker import JobWorker
from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.durability_models import BackgroundJob
from shrimpcrab.persistence.jobs import FailureClass, JobLease, JobRepository


class MemoryWorkerService:
    def __init__(
        self,
        database: Database,
        backend_settings: BackendSettings,
    ) -> None:
        self._database = database
        self._settings = settings_from_backend(
            backend_settings, ProjectMemorySettings()
        )
        self._worker_id = f"memory-{uuid.uuid4().hex}"
        self._runtime: Runtime | None = None
        self._worker: JobWorker | None = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        runtime, worker = await asyncio.to_thread(
            build_worker,
            self._settings,
            worker_id=self._worker_id,
        )
        self._runtime = runtime
        self._worker = worker
        async with self._database.session() as session:
            await JobRepository(session).recover_expired(queue="memory")

    async def run(self) -> None:
        if self._runtime is None or self._worker is None:
            raise RuntimeError("memory worker is not started")
        while not self._stop.is_set():
            bridged = await self._bridge_one()
            processed = await self._worker.run_once()
            if not bridged and not processed:
                try:
                    await asyncio.wait_for(
                        self._stop.wait(),
                        timeout=self._settings.worker_poll_seconds,
                    )
                except TimeoutError:
                    pass

    def stop(self) -> None:
        self._stop.set()

    def close(self) -> None:
        if self._runtime is not None:
            self._runtime.close()

    async def _bridge_one(self) -> bool:
        async with self._database.session() as session:
            leases = await JobRepository(session).acquire(
                queue="memory",
                worker_id=self._worker_id,
                limit=1,
                lease_seconds=self._settings.lease_seconds,
            )
        if not leases:
            return False
        lease = leases[0]
        try:
            result = await self._dispatch(lease)
        except Exception as error:
            async with self._database.session() as session:
                await JobRepository(session).fail(
                    lease,
                    classification=FailureClass.RETRYABLE,
                    error_code=type(error).__name__,
                    error_detail=str(error)[:2_000],
                )
        else:
            async with self._database.session() as session:
                await JobRepository(session).complete(lease, result=result)
        return True

    async def _dispatch(self, lease: JobLease) -> dict[str, Any]:
        if self._runtime is None:
            raise RuntimeError("memory runtime is unavailable")
        async with self._database.session() as session:
            job = await session.get(BackgroundJob, lease.job_id)
            if job is None:
                raise ValueError("memory bridge job is unavailable")
            kind = job.kind
            payload = dict(job.payload)
        if kind == "curation":
            request = CurationJobRequest.model_validate(payload["request"])
            accepted = await asyncio.to_thread(
                self._runtime.jobs.accept,
                curation_job_idempotency_key(request),
                request,
            )
            return {"memoryJobId": str(accepted.id), "accepted": True}
        if kind == "project-delete":
            request = ProjectMemoryDeletionRequest(
                user_id=str(payload["userId"]),
                project_id=str(payload["projectId"]),
            )
            result = await asyncio.to_thread(
                ProjectDeletionRepository(self._runtime.database).delete,
                idempotency_key=f"delete:{request.user_id}:{request.project_id}",
                request=request,
            )
            return {"alreadyDeleted": result.already_deleted}
        raise ValueError(f"unsupported memory job kind: {kind}")
