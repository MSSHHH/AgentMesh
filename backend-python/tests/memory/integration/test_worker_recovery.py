from __future__ import annotations

import pytest
import psycopg

from shrimpcrab.memory.contracts import curation_job_idempotency_key
from shrimpcrab.memory.curation.embedding import (
    DeterministicEmbeddingProvider,
    EmbeddingProviderError,
)
from shrimpcrab.memory.curation.pipeline import CurationPipeline
from shrimpcrab.memory.curation.source_client import (
    SourceContent,
    SourceHashMismatch,
)
from shrimpcrab.memory.domain.models import MemoryCandidate
from shrimpcrab.memory.worker import JobWorker
from shrimpcrab.memory.repositories.memories import (
    MemoryRepository,
    StaleMatchError,
)


class SimulatedProcessCrash(BaseException):
    pass


class ManifestSourceClient:
    def fetch(self, execution_id, item) -> SourceContent:
        return SourceContent(
            source_id=item.source_id,
            content="The selected database is PostgreSQL.",
            content_hash=item.content_hash,
            source_type=item.source_type,
            logical_path=item.logical_path,
            authority_rank=item.authority_rank,
            observed_at=item.observed_at,
            execution_id=execution_id,
        )


class GroundedExtractor:
    async def extract(self, sources) -> list[MemoryCandidate]:
        source = sources[0]
        return [
            MemoryCandidate(
                type="semantic",
                topic_key="architecture.database.engine",
                content="The database is PostgreSQL.",
                confidence=0.94,
                authority_rank=source.authority_rank,
                source_ids=(source.source_id,),
                execution_id=source.execution_id,
            )
        ]


class CrashingEmbeddingProvider(DeterministicEmbeddingProvider):
    async def embed_texts(self, texts):
        raise SimulatedProcessCrash


class FailingPipeline:
    def __init__(self, error: Exception) -> None:
        self._error = error

    async def run(self, job) -> None:
        raise self._error


class SlowCompletingPipeline:
    def __init__(self, database, jobs) -> None:
        self._database = database
        self._jobs = jobs
        self.lease_was_extended = False

    async def run(self, job) -> None:
        import asyncio

        await asyncio.sleep(0.06)
        with self._database.transaction() as connection:
            current_expiry = connection.execute(
                "SELECT lease_expires_at FROM memory_jobs WHERE id = %s",
                (job.id,),
            ).fetchone().lease_expires_at
        self.lease_was_extended = current_expiry > job.lease_expires_at
        assert self._jobs.complete(job.id, job.lease_owner) is not None


class TwoCandidateExtractor:
    def __init__(self) -> None:
        self.calls = 0

    async def extract(self, sources) -> list[MemoryCandidate]:
        self.calls += 1
        source = sources[0]
        return [
            MemoryCandidate(
                type="semantic",
                topic_key="architecture.database.engine",
                content="The database is PostgreSQL.",
                confidence=0.94,
                authority_rank=source.authority_rank,
                source_ids=(source.source_id,),
                execution_id=source.execution_id,
            ),
            MemoryCandidate(
                type="semantic",
                topic_key="architecture.cache.engine",
                content="The cache is Redis.",
                confidence=0.91,
                authority_rank=source.authority_rank,
                source_ids=(source.source_id,),
                execution_id=source.execution_id,
            ),
        ]


class CrashOnSecondEmbedding(DeterministicEmbeddingProvider):
    def __init__(self) -> None:
        super().__init__(dimension=3)
        self.calls = 0

    async def embed_texts(self, texts):
        self.calls += 1
        if self.calls == 2:
            raise SimulatedProcessCrash
        return await super().embed_texts(texts)


class NeverSourceClient:
    def __init__(self) -> None:
        self.calls = 0

    def fetch(self, execution_id, item):
        self.calls += 1
        raise AssertionError("checkpoint recovery must not fetch sources")


class NeverExtractor:
    def __init__(self) -> None:
        self.calls = 0

    async def extract(self, sources):
        self.calls += 1
        raise AssertionError("checkpoint recovery must not extract again")


class BlockingCommitPipeline:
    def __init__(self, jobs) -> None:
        import asyncio

        self._jobs = jobs
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()

    async def run(self, job) -> None:
        import asyncio

        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise
        self._jobs.complete(job.id, job.lease_owner)


@pytest.fixture
def pipeline_request(curation_request):
    content = "The selected database is PostgreSQL."
    source = curation_request.sources[0].model_copy(
        update={
            "source_id": "6c23ed5a-652d-46af-99b0-2466c2722f28",
            "content_hash": (
                "sha256:"
                "b05f0a58d6ce5fcc663869df020ea369c157c071bb0769c88de9816965a98483"
            ),
            "content_size_bytes": len(content.encode("utf-8")),
        }
    )
    return curation_request.model_copy(
        update={
            "total_content_size_bytes": len(content.encode("utf-8")),
            "sources": [source],
        }
    )


@pytest.fixture(autouse=True)
def clean_pipeline_state(database, job_repo):
    with database.transaction() as connection:
        connection.execute(
            """
            TRUNCATE memory_entries, memory_sources,
                     project_memory_state CASCADE
            """
        )


@pytest.mark.anyio
async def test_expired_worker_recovery_creates_one_active_version(
    database, job_repo, frozen_clock, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    first_claim = job_repo.claim("worker-crashed")
    assert first_claim is not None
    memories = MemoryRepository(database)
    crashed_pipeline = CurationPipeline(
        jobs=job_repo,
        source_client=ManifestSourceClient(),
        extractor=GroundedExtractor(),
        embeddings=CrashingEmbeddingProvider(dimension=3),
        memories=memories,
    )

    with pytest.raises(SimulatedProcessCrash):
        await crashed_pipeline.run(first_claim)

    frozen_clock.advance(seconds=61)
    recovering_pipeline = CurationPipeline(
        jobs=job_repo,
        source_client=ManifestSourceClient(),
        extractor=GroundedExtractor(),
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=memories,
    )
    worker = JobWorker(
        worker_id="worker-recovery",
        jobs=job_repo,
        pipeline=recovering_pipeline,
    )

    assert await worker.run_once() is True

    with database.transaction() as connection:
        persisted_job = connection.execute(
            """
            SELECT status, attempt_count
            FROM memory_jobs
            WHERE id = %s
            """,
            (accepted.id,),
        ).fetchone()
        logical_jobs = connection.execute(
            """
            SELECT count(*)
            FROM memory_jobs
            WHERE project_id = %s
              AND execution_id = %s
              AND curator_version = %s
            """,
            (
                pipeline_request.project_id,
                pipeline_request.execution_id,
                pipeline_request.curator_version,
            ),
        ).fetchone()[0]
        active_versions = connection.execute(
            """
            SELECT count(*)
            FROM memory_versions AS version
            JOIN memory_entries AS entry
              ON entry.current_version_id = version.id
            WHERE entry.status = 'active'
            """
        ).fetchone()[0]
        candidate_count = connection.execute(
            "SELECT count(*) FROM memory_candidates WHERE job_id = %s",
            (accepted.id,),
        ).fetchone()[0]
        embedding_count = connection.execute(
            "SELECT count(*) FROM memory_embeddings"
        ).fetchone()[0]

    assert persisted_job == ("completed", 2)
    assert logical_jobs == 1
    assert active_versions == 1
    assert candidate_count == 1
    assert embedding_count == 1


@pytest.mark.anyio
async def test_worker_schedules_retry_for_provider_failure(
    database, job_repo, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    worker = JobWorker(
        worker_id="worker-retry",
        jobs=job_repo,
        pipeline=FailingPipeline(EmbeddingProviderError()),
    )

    assert await worker.run_once() is True

    with database.transaction() as connection:
        failed = connection.execute(
            """
            SELECT status, attempt_count, last_error_code
            FROM memory_jobs
            WHERE id = %s
            """,
            (accepted.id,),
        ).fetchone()
    assert failed == (
        "retry_scheduled",
        1,
        "embedding_provider_error",
    )


@pytest.mark.anyio
async def test_worker_schedules_retry_for_postgres_connection_failure(
    database, job_repo, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    worker = JobWorker(
        worker_id="worker-postgres-retry",
        jobs=job_repo,
        pipeline=FailingPipeline(psycopg.OperationalError()),
    )

    assert await worker.run_once() is True

    with database.transaction() as connection:
        failed = connection.execute(
            """
            SELECT status, attempt_count, last_error_code
            FROM memory_jobs
            WHERE id = %s
            """,
            (accepted.id,),
        ).fetchone()
    assert failed == (
        "retry_scheduled",
        1,
        "postgres_transient_error",
    )


@pytest.mark.anyio
async def test_worker_schedules_retry_for_stale_match(
    database, job_repo, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    worker = JobWorker(
        worker_id="worker-stale-match",
        jobs=job_repo,
        pipeline=FailingPipeline(StaleMatchError()),
    )

    assert await worker.run_once() is True

    with database.transaction() as connection:
        failed = connection.execute(
            """
            SELECT status, attempt_count, last_error_code
            FROM memory_jobs
            WHERE id = %s
            """,
            (accepted.id,),
        ).fetchone()
    assert failed == ("retry_scheduled", 1, "stale_match")


@pytest.mark.anyio
async def test_worker_dead_letters_terminal_source_failure(
    database, job_repo, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    worker = JobWorker(
        worker_id="worker-terminal",
        jobs=job_repo,
        pipeline=FailingPipeline(SourceHashMismatch("source-contract")),
    )

    assert await worker.run_once() is True

    with database.transaction() as connection:
        failed = connection.execute(
            """
            SELECT status, attempt_count, last_error_code
            FROM memory_jobs
            WHERE id = %s
            """,
            (accepted.id,),
        ).fetchone()
    assert failed == ("dead_letter", 1, "source_hash_mismatch")


@pytest.mark.anyio
async def test_worker_fifth_retryable_failure_is_dead_lettered(
    database, job_repo, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    with database.transaction() as connection:
        connection.execute(
            "UPDATE memory_jobs SET attempt_count = 4 WHERE id = %s",
            (accepted.id,),
        )
    worker = JobWorker(
        worker_id="worker-exhausted",
        jobs=job_repo,
        pipeline=FailingPipeline(EmbeddingProviderError()),
    )

    assert await worker.run_once() is True

    with database.transaction() as connection:
        failed = connection.execute(
            """
            SELECT status, attempt_count, last_error_code
            FROM memory_jobs
            WHERE id = %s
            """,
            (accepted.id,),
        ).fetchone()
    assert failed == (
        "dead_letter",
        5,
        "embedding_provider_error",
    )


@pytest.mark.anyio
async def test_worker_heartbeats_without_leaving_background_tasks(
    database, job_repo, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    pipeline = SlowCompletingPipeline(database, job_repo)
    worker = JobWorker(
        worker_id="worker-heartbeat",
        jobs=job_repo,
        pipeline=pipeline,
        lease_seconds=1,
        heartbeat_interval_seconds=0.01,
    )

    assert await worker.run_once() is True

    persisted = job_repo.get(
        accepted.id,
        user_id=pipeline_request.user_id,
        project_id=pipeline_request.project_id,
    )
    assert persisted is not None
    assert persisted.status == "completed"
    assert pipeline.lease_was_extended is True


@pytest.mark.anyio
async def test_recovery_uses_checkpoint_after_first_of_two_candidates_commits(
    database, job_repo, frozen_clock, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    first_claim = job_repo.claim("worker-checkpoint-crash")
    assert first_claim is not None
    memories = MemoryRepository(database)
    first_extractor = TwoCandidateExtractor()
    crashed_pipeline = CurationPipeline(
        jobs=job_repo,
        source_client=ManifestSourceClient(),
        extractor=first_extractor,
        embeddings=CrashOnSecondEmbedding(),
        memories=memories,
    )

    with pytest.raises(SimulatedProcessCrash):
        await crashed_pipeline.run(first_claim)

    with database.transaction() as connection:
        before_recovery = connection.execute(
            """
            SELECT extraction_checkpoint
            FROM memory_jobs
            WHERE id = %s
            """,
            (accepted.id,),
        ).fetchone()
        candidate_statuses = connection.execute(
            """
            SELECT status
            FROM memory_candidates
            WHERE job_id = %s
            ORDER BY topic_key
            """,
            (accepted.id,),
        ).fetchall()
        version_count = connection.execute(
            "SELECT count(*) FROM memory_versions"
        ).fetchone()[0]

    assert before_recovery.extraction_checkpoint["candidateCount"] == 2
    assert sorted(row.status for row in candidate_statuses) == [
        "accepted",
        "pending",
    ]
    assert version_count == 1
    assert first_extractor.calls == 1

    frozen_clock.advance(seconds=61)
    never_source = NeverSourceClient()
    never_extractor = NeverExtractor()
    recovery = CurationPipeline(
        jobs=job_repo,
        source_client=never_source,
        extractor=never_extractor,
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=memories,
    )
    worker = JobWorker(
        worker_id="worker-checkpoint-recovery",
        jobs=job_repo,
        pipeline=recovery,
    )

    assert await worker.run_once() is True

    persisted = job_repo.get(
        accepted.id,
        user_id=pipeline_request.user_id,
        project_id=pipeline_request.project_id,
    )
    assert persisted is not None
    assert persisted.status == "completed"
    assert never_source.calls == 0
    assert never_extractor.calls == 0
    with database.transaction() as connection:
        assert (
            connection.execute(
                "SELECT count(*) FROM memory_candidates"
            ).fetchone()[0]
            == 2
        )
        assert (
            connection.execute(
                "SELECT count(*) FROM memory_versions"
            ).fetchone()[0]
            == 2
        )


@pytest.mark.anyio
async def test_cancelling_run_once_cancels_pipeline_before_it_can_commit(
    database, job_repo, pipeline_request
) -> None:
    import asyncio

    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    pipeline = BlockingCommitPipeline(job_repo)
    worker = JobWorker(
        worker_id="worker-cancelled",
        jobs=job_repo,
        pipeline=pipeline,
        heartbeat_interval_seconds=0.01,
    )
    worker_task = asyncio.create_task(worker.run_once())
    await asyncio.wait_for(pipeline.started.wait(), timeout=1)

    worker_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await worker_task
    try:
        await asyncio.wait_for(pipeline.cancelled.wait(), timeout=0.2)
    finally:
        pipeline.release.set()
        await asyncio.sleep(0.05)

    persisted = job_repo.get(
        accepted.id,
        user_id=pipeline_request.user_id,
        project_id=pipeline_request.project_id,
    )
    assert persisted is not None
    assert persisted.status == "processing"
    assert not any(
        task.get_name().startswith("project-memory:")
        for task in asyncio.all_tasks()
        if task is not asyncio.current_task()
    )
