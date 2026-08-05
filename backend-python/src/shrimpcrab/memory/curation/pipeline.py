"""Durable evidence-grounded curation pipeline."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from time import perf_counter

from shrimpcrab.memory.contracts import CurationJobRequest
from shrimpcrab.memory.curation.embedding import EmbeddingProvider
from shrimpcrab.memory.embedding_registry import EmbeddingProviderRegistry
from shrimpcrab.memory.curation.extractor import CandidateExtractor
from shrimpcrab.memory.curation.source_client import SourceClient, SourceContent
from shrimpcrab.memory.domain.decisions import decide_candidate
from shrimpcrab.memory.domain.models import MemoryCandidate
from shrimpcrab.memory.embedding_registry import (
    EmbeddingGenerationUnavailable,
)
from shrimpcrab.memory.repositories.jobs import JobRepository, MemoryJob
from shrimpcrab.memory.repositories.memories import MemoryRepository
from shrimpcrab.memory.metrics import METRICS


class PipelineLeaseLost(RuntimeError):
    """The worker no longer owns a live lease for this job."""

    code = "lease_lost"
    retryable = False


class CurationPipeline:
    def __init__(
        self,
        *,
        jobs: JobRepository,
        source_client: SourceClient,
        extractor: CandidateExtractor,
        memories: MemoryRepository,
        embeddings: EmbeddingProvider | None = None,
        embedding_registry: EmbeddingProviderRegistry | None = None,
    ) -> None:
        if (embeddings is None) == (embedding_registry is None):
            raise ValueError(
                "exactly one embedding provider or registry is required"
            )
        self._jobs = jobs
        self._source_client = source_client
        self._extractor = extractor
        self._embedding_registry = (
            embedding_registry
            if embedding_registry is not None
            else EmbeddingProviderRegistry.single(embeddings)
        )
        self._memories = memories

    async def run(self, job: MemoryJob) -> None:
        candidates = await self.persist_extraction(job)
        if not candidates:
            commit_started_at = await self._start_stage(job, "commit")
            completed = self._jobs.complete(
                job.id,
                self._worker_id(job),
                commit_started_at=commit_started_at,
            )
            if completed is None:
                raise PipelineLeaseLost
            return

        for candidate in candidates:
            match = await self._timed_stage(
                job,
                "match",
                lambda candidate=candidate: asyncio.to_thread(
                    self._memories.match_candidate,
                    job,
                    candidate,
                ),
            )

            async def decide_and_embed():
                decision = decide_candidate(
                    candidate, match.current, match.relation
                )
                if decision.operation not in {"INSERT", "SUPERSEDE"}:
                    return None, None, True
                try:
                    generation = await asyncio.to_thread(
                        self._memories.active_embedding_generation,
                        job,
                    )
                    provider = self._embedding_registry.require(generation)
                except EmbeddingGenerationUnavailable:
                    return None, None, False
                vectors = await provider.embed_texts(
                    [candidate.content]
                )
                return provider, vectors[0], True

            embedding_result = await self._timed_stage(
                job, "decide", decide_and_embed
            )
            provider, embedding, require_embedding = embedding_result
            commit_started_at = await self._start_stage(job, "commit")
            started = perf_counter()
            result = self._memories.commit_decision(
                job,
                candidate,
                match.relation,
                match_snapshot=match,
                embedding=embedding,
                embedding_model=(
                    provider.model
                    if provider is not None
                    else None
                ),
                embedding_generation=(
                    provider.generation
                    if provider is not None
                    else None
                ),
                require_embedding=require_embedding,
                commit_started_at=commit_started_at,
            )
            self._jobs.finish_stage(
                job.id,
                self._worker_id(job),
                "commit",
                duration_ms=(perf_counter() - started) * 1000,
            )
            METRICS.curation_stage_duration.labels(
                stage="commit", status="completed"
            ).observe(max(0.0, perf_counter() - started))
            METRICS.candidates.labels(
                operation=result.operation.lower(),
                memory_type=candidate.type,
            ).inc()

    async def persist_extraction(
        self,
        job: MemoryJob,
    ) -> list[MemoryCandidate]:
        checkpointed = await asyncio.to_thread(
            self._memories.checkpointed_candidates,
            job,
        )
        if checkpointed is not None:
            return checkpointed
        manifest = CurationJobRequest.model_validate(job.manifest)

        async def collect() -> list[SourceContent]:
            return list(
                await asyncio.gather(
                    *(
                        asyncio.to_thread(
                            self._source_client.fetch,
                            job.execution_id,
                            item,
                        )
                        for item in manifest.sources
                    )
                )
            )

        sources = await self._timed_stage(job, "collect", collect)
        extracted = await self._timed_stage(
            job,
            "extract",
            lambda: self._extractor.extract(sources),
        )
        return await asyncio.to_thread(
            self._memories.persist_extraction,
            job,
            sources,
            extracted,
        )

    async def _timed_stage(
        self,
        job: MemoryJob,
        stage: str,
        operation: Callable[[], Awaitable[object]],
    ):
        await self._start_stage(job, stage)
        started = perf_counter()
        try:
            result = await operation()
        except Exception:
            METRICS.curation_stage_duration.labels(
                stage=stage, status="failed"
            ).observe(max(0.0, perf_counter() - started))
            raise
        METRICS.curation_stage_duration.labels(
            stage=stage, status="completed"
        ).observe(max(0.0, perf_counter() - started))
        if not self._jobs.finish_stage(
            job.id,
            self._worker_id(job),
            stage,
            duration_ms=(perf_counter() - started) * 1000,
        ):
            raise PipelineLeaseLost
        return result

    async def _start_stage(
        self,
        job: MemoryJob,
        stage: str,
    ) -> datetime:
        started_at = datetime.now(UTC)
        if not self._jobs.start_stage(
            job.id, self._worker_id(job), stage
        ):
            raise PipelineLeaseLost
        return started_at

    @staticmethod
    def _worker_id(job: MemoryJob) -> str:
        if job.lease_owner is None:
            raise PipelineLeaseLost
        return job.lease_owner
