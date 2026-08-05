"""Lease-owning worker for durable curation jobs."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
import logging
import os
import signal
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from typing import Protocol

import psycopg

from shrimpcrab.memory.curation.embedding import EmbeddingError
from shrimpcrab.memory.curation.extractor import ExtractionError
from shrimpcrab.memory.curation.pipeline import PipelineLeaseLost
from shrimpcrab.memory.curation.source_client import SourceClientError
from shrimpcrab.memory.repositories.jobs import (
    DEFAULT_LEASE_SECONDS,
    HEARTBEAT_INTERVAL_SECONDS,
    JobRepository,
    MemoryJob,
)
from shrimpcrab.memory.repositories.memories import (
    MemoryCommitError,
    StaleMatchError,
)
from shrimpcrab.memory.metrics import (
    METRICS,
    REGISTRY,
    configure_json_logging,
    structured_log,
)


logger = logging.getLogger("project_memory.worker")


class Pipeline(Protocol):
    async def run(self, job: MemoryJob) -> None:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class FailureClassification:
    code: str
    retryable: bool


class JobWorker:
    def __init__(
        self,
        *,
        worker_id: str,
        jobs: JobRepository,
        pipeline: Pipeline,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        heartbeat_interval_seconds: float = HEARTBEAT_INTERVAL_SECONDS,
        dream_runner: object | None = None,
    ) -> None:
        if not worker_id:
            raise ValueError("worker_id is required")
        if lease_seconds <= 0 or heartbeat_interval_seconds <= 0:
            raise ValueError("lease and heartbeat intervals must be positive")
        self._worker_id = worker_id
        self._jobs = jobs
        self._pipeline = pipeline
        self._lease_seconds = lease_seconds
        self._heartbeat_interval_seconds = heartbeat_interval_seconds
        self._dream_runner = dream_runner

    async def run_once(self) -> bool:
        job = self._jobs.claim(
            self._worker_id,
            lease_seconds=self._lease_seconds,
        )
        if job is None:
            await self._maybe_consolidate()
            return False
        try:
            await self._run_with_heartbeat(job)
            METRICS.curation_jobs.labels(status="completed").inc()
            METRICS.curation_lag.observe(
                calculate_curation_lag_seconds(
                    workflow_completed_at=job.workflow_completed_at,
                    now=datetime.now(UTC),
                )
            )
        except PipelineLeaseLost:
            METRICS.curation_jobs.labels(status="lease_lost").inc()
            return True
        except Exception as error:
            classification = classify_failure(error)
            failed = self._jobs.fail(
                job.id,
                self._worker_id,
                error_code=classification.code,
                error_message=classification.code,
                retryable=classification.retryable,
            )
            status = "unknown" if failed is None else failed.status
            METRICS.curation_jobs.labels(status=status).inc()
            logger.warning(
                structured_log(
                    "curation_job_failed",
                    job_id=job.id,
                    status=status,
                    error_code=classification.code,
                )
            )
        return True

    async def _maybe_consolidate(self) -> None:
        runner = self._dream_runner
        if runner is None:
            return
        try:
            await runner.maybe_consolidate()
        except Exception as error:
            logger.warning(
                structured_log(
                    "dream_pass_failed",
                    error_class=type(error).__name__,
                )
            )

    async def _run_with_heartbeat(self, job: MemoryJob) -> None:
        stop = asyncio.Event()
        task_prefix = f"project-memory:{job.id}"
        pipeline_task = asyncio.create_task(
            self._pipeline.run(job),
            name=f"{task_prefix}:pipeline",
        )
        heartbeat_task = asyncio.create_task(
            self._heartbeat(job, stop),
            name=f"{task_prefix}:heartbeat",
        )
        try:
            done, _ = await asyncio.wait(
                {pipeline_task, heartbeat_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if heartbeat_task in done:
                error = heartbeat_task.exception()
                if error is not None:
                    pipeline_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await pipeline_task
                    raise error
            await pipeline_task
        finally:
            stop.set()
            for task in (pipeline_task, heartbeat_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(
                pipeline_task,
                heartbeat_task,
                return_exceptions=True,
            )

    async def _heartbeat(
        self,
        job: MemoryJob,
        stop: asyncio.Event,
    ) -> None:
        while True:
            try:
                await asyncio.wait_for(
                    stop.wait(),
                    timeout=self._heartbeat_interval_seconds,
                )
                return
            except TimeoutError:
                heartbeat = await asyncio.to_thread(
                    self._jobs.heartbeat,
                    job.id,
                    self._worker_id,
                    lease_seconds=self._lease_seconds,
                )
                if heartbeat is None:
                    raise PipelineLeaseLost


def classify_failure(error: Exception) -> FailureClassification:
    if isinstance(error, StaleMatchError):
        return FailureClassification(
            code=error.code,
            retryable=error.retryable,
        )
    if isinstance(
        error,
        (SourceClientError, ExtractionError, EmbeddingError),
    ):
        return FailureClassification(
            code=error.code,
            retryable=error.retryable,
        )
    if isinstance(error, MemoryCommitError):
        return FailureClassification(
            code="memory_commit_error",
            retryable=False,
        )
    if isinstance(error, (psycopg.OperationalError, psycopg.InterfaceError)):
        return FailureClassification(
            code="postgres_transient_error",
            retryable=True,
        )
    if isinstance(error, psycopg.Error):
        sqlstate = error.sqlstate or ""
        retryable = sqlstate.startswith("08") or sqlstate in {
            "40001",
            "40P01",
            "55P03",
        }
        return FailureClassification(
            code=(
                "postgres_transient_error"
                if retryable
                else "postgres_error"
            ),
            retryable=retryable,
        )
    return FailureClassification(
        code="unexpected_curation_error",
        retryable=False,
    )


def calculate_curation_lag_seconds(
    *, workflow_completed_at: datetime, now: datetime
) -> float:
    return max(0.0, (now - workflow_completed_at).total_seconds())


async def run_worker_forever(
    worker: JobWorker, *, poll_seconds: float = 1.0
) -> None:
    if poll_seconds <= 0:
        raise ValueError("worker poll interval must be positive")
    while True:
        processed = await worker.run_once()
        if not processed:
            await asyncio.sleep(poll_seconds)


async def run_worker_until_stopped(
    worker: JobWorker,
    *,
    stop: asyncio.Event,
    poll_seconds: float = 1.0,
    shutdown_grace_seconds: float = 25.0,
) -> None:
    if poll_seconds <= 0 or shutdown_grace_seconds <= 0:
        raise ValueError("worker intervals must be positive")
    while not stop.is_set():
        active = asyncio.create_task(
            worker.run_once(), name="project-memory-worker-active-job"
        )
        stopping = asyncio.create_task(
            stop.wait(), name="project-memory-worker-stop"
        )
        done, _ = await asyncio.wait(
            {active, stopping},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if stopping in done:
            active.cancel()
            try:
                await asyncio.wait_for(
                    active, timeout=shutdown_grace_seconds
                )
            except asyncio.CancelledError:
                pass
            except TimeoutError:
                logger.warning(
                    structured_log(
                        "worker_shutdown_grace_exceeded",
                        error_code="timeout",
                    )
                )
            return
        stopping.cancel()
        await asyncio.gather(stopping, return_exceptions=True)
        processed = active.result()
        if not processed:
            try:
                await asyncio.wait_for(
                    stop.wait(), timeout=poll_seconds
                )
            except TimeoutError:
                pass


def install_signal_handlers(loop, stop: asyncio.Event) -> None:
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)


class _MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path != "/metrics":
            self.send_error(404)
            return
        content_type, payload = worker_metrics_payload()
        body = payload.encode()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_: object) -> None:
        return None


def worker_metrics_payload() -> tuple[str, str]:
    return (
        "text/plain; version=0.0.4; charset=utf-8",
        REGISTRY.render(),
    )


def start_metrics_server(port: int) -> ThreadingHTTPServer:
    server = ThreadingHTTPServer(("0.0.0.0", port), _MetricsHandler)
    Thread(
        target=server.serve_forever,
        name="project-memory-worker-metrics",
        daemon=True,
    ).start()
    return server


def main() -> None:
    from shrimpcrab.config import load_settings
    from shrimpcrab.memory.runtime import build_worker
    from shrimpcrab.memory.config import Settings
    from shrimpcrab.memory.shared import settings_from_backend

    configure_json_logging(level=os.getenv("LOG_LEVEL", "INFO"))
    settings = settings_from_backend(
        load_settings(),
        Settings(),
    ).require_worker_runtime()
    worker_id = os.getenv(
        "PROJECT_MEMORY_WORKER_ID",
        f"{socket.gethostname()}-{os.getpid()}",
    )
    runtime, worker = build_worker(settings, worker_id=worker_id)
    metrics_server = start_metrics_server(settings.worker_metrics_port)
    try:
        async def serve() -> None:
            stop = asyncio.Event()
            install_signal_handlers(asyncio.get_running_loop(), stop)
            await run_worker_until_stopped(
                worker,
                stop=stop,
                poll_seconds=settings.worker_poll_seconds,
                shutdown_grace_seconds=(
                    settings.worker_shutdown_grace_seconds
                ),
            )

        asyncio.run(serve())
    finally:
        metrics_server.shutdown()
        metrics_server.server_close()
        runtime.close()


if __name__ == "__main__":
    main()
