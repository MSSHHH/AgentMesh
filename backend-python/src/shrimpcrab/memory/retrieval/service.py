"""Orchestrate embedding, dual recall, reranking, and token packing."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
import math
from time import perf_counter

from shrimpcrab.memory.contracts import (
    MemorySearchMetadata,
    MemorySearchRequest,
    MemorySearchResponse,
)
from shrimpcrab.memory.curation.embedding import (
    EmbeddingDimensionMismatch,
    EmbeddingError,
    EmbeddingProvider,
    EmbeddingProviderError,
    EmbeddingResponseInvalid,
)
from shrimpcrab.memory.embedding_registry import EmbeddingProviderRegistry
from shrimpcrab.memory.repositories.search import (
    RetrievalTimeout,
    SearchCandidate,
    SearchRepository,
    TenantScope,
)
from shrimpcrab.memory.retrieval.fusion import (
    FusedCandidate,
    RecallHit,
    reciprocal_rank_fusion,
)
from shrimpcrab.memory.retrieval.lexical import normalize_lexical_text
from shrimpcrab.memory.retrieval.packing import (
    TokenizerRegistry,
    build_packable_memory,
    pack_results,
    project_memory_budget,
)
from shrimpcrab.memory.retrieval.rerank import (
    RerankCandidate,
    RankedCandidate,
    rerank,
)
from shrimpcrab.memory.metrics import METRICS


class MemoryRetrievalService:
    def __init__(
        self,
        repository: SearchRepository,
        embedding_provider: EmbeddingProvider | EmbeddingProviderRegistry,
        *,
        tokenizers: TokenizerRegistry | None = None,
        monotonic_clock: Callable[[], float] = perf_counter,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self._repository = repository
        self._embedding_registry = (
            embedding_provider
            if isinstance(embedding_provider, EmbeddingProviderRegistry)
            else EmbeddingProviderRegistry.single(embedding_provider)
        )
        self._tokenizers = tokenizers or TokenizerRegistry.default()
        self._monotonic_clock = monotonic_clock
        self._now = now or (lambda: datetime.now(UTC))

    async def search(
        self,
        request: MemorySearchRequest,
        *,
        deadline_seconds: float = 0.75,
    ) -> MemorySearchResponse:
        if deadline_seconds <= 0:
            raise ValueError("retrieval deadline must be positive")
        started_at = self._monotonic_clock()
        token_counter = await asyncio.to_thread(
            self._tokenizers.counter_for,
            request.target_model,
        )
        memory_budget = min(
            request.max_tokens,
            project_memory_budget(request.available_input_tokens),
        )
        scope = TenantScope(request.user_id, request.project_id)
        generation_reader = getattr(
            self._repository, "active_embedding_generation", None
        )
        remaining_seconds = (
            deadline_seconds
            - (self._monotonic_clock() - started_at)
        )
        if remaining_seconds < 0.001:
            raise RetrievalTimeout
        generation = (
            await asyncio.to_thread(
                generation_reader,
                scope,
                connection_timeout_seconds=_pool_acquisition_timeout(
                    remaining_seconds
                ),
            )
            if callable(generation_reader)
            else self._embedding_registry.default_generation
        )
        provider = self._embedding_registry.require(generation)
        query = _query_text(request)
        embedding = await _embed_query(provider, query)
        remaining_seconds = (
            deadline_seconds
            - (self._monotonic_clock() - started_at)
        )
        if remaining_seconds < 0.001:
            raise RetrievalTimeout
        snapshot = await asyncio.to_thread(
            self._repository.recall,
            scope,
            query_tokens=normalize_lexical_text(query),
            query_embedding=embedding.vector,
            embedding_generation=embedding.generation,
            embedding_model=embedding.model,
            embedding_dimension=embedding.dimension,
            types=tuple(request.types),
            include_disputed=request.include_disputed,
            statement_timeout_ms=_statement_timeout_ms(
                remaining_seconds
            ),
            connection_timeout_seconds=_pool_acquisition_timeout(
                remaining_seconds
            ),
        )
        lexical = tuple(
            RecallHit(
                candidate=hit.candidate,
                rank=index,
                retrieval_score=hit.retrieval_score,
            )
            for index, hit in enumerate(snapshot.lexical, start=1)
        )
        vector = tuple(
            RecallHit(
                candidate=hit.candidate,
                rank=index,
                retrieval_score=hit.retrieval_score,
            )
            for index, hit in enumerate(snapshot.vector, start=1)
        )
        fused = reciprocal_rank_fusion(lexical, vector)
        now = self._now()
        ranked = tuple(
            _rank_fused(item, now=now) for item in fused
        )
        procedural = tuple(
            _rank_procedural(candidate) for candidate in snapshot.procedural
        )
        packable = tuple(
            build_packable_memory(item, token_counter)
            for item in procedural + ranked
        )
        packed = pack_results(
            procedural=[
                item for item in packable if item.type == "procedural"
            ],
            semantic=[
                item for item in packable if item.type == "semantic"
            ],
            episodic=[
                item for item in packable if item.type == "episodic"
            ],
            max_tokens=memory_budget,
        )
        results = [
            item.result for item in packed.items if item.result is not None
        ]
        for channel, count in (
            ("procedural", len(snapshot.procedural)),
            ("lexical", len(snapshot.lexical)),
            ("vector", len(snapshot.vector)),
            ("fused", len(fused)),
            ("selected", len(results)),
        ):
            METRICS.search_results.labels(channel=channel).observe(count)
        elapsed_ms = max(
            0.0,
            (self._monotonic_clock() - started_at) * 1_000,
        )
        return MemorySearchResponse(
            project_revision=snapshot.project_revision,
            results=results,
            metadata=MemorySearchMetadata(
                retrieval_latency_ms=elapsed_ms,
                packed_token_count=packed.total_tokens,
                memory_budget_tokens=packed.budget_tokens,
                embedding_generation=embedding.generation,
                embedding_model=embedding.model,
                target_model=request.target_model,
                tokenizer_encoding=token_counter.encoding_name,
                lexical_candidate_count=len(snapshot.lexical),
                vector_candidate_count=len(snapshot.vector),
                selected_version_ids=[
                    item.version_id for item in packed.items
                ],
            ),
        )


def _query_text(request: MemorySearchRequest) -> str:
    return "\n".join(
        part
        for part in (
            request.workflow_task,
            request.node.role,
            request.node.task,
            request.upstream_summary,
        )
        if part
    )


@dataclass(frozen=True, slots=True)
class QueryEmbedding:
    vector: tuple[float, ...]
    model: str
    dimension: int
    generation: int


async def _embed_query(
    provider: EmbeddingProvider,
    query: str,
) -> QueryEmbedding:
    try:
        model = provider.model
        dimension = provider.dimension
        generation = provider.generation
    except (AttributeError, TypeError):
        raise EmbeddingResponseInvalid from None
    if (
        not isinstance(model, str)
        or not model.strip()
        or not isinstance(dimension, int)
        or isinstance(dimension, bool)
        or dimension < 1
        or not isinstance(generation, int)
        or isinstance(generation, bool)
        or generation < 1
    ):
        raise EmbeddingResponseInvalid
    try:
        vectors = await provider.embed_texts([query])
    except EmbeddingError:
        raise
    except Exception:
        raise EmbeddingProviderError from None
    if not isinstance(vectors, list) or len(vectors) != 1:
        raise EmbeddingResponseInvalid
    raw_vector = vectors[0]
    if not isinstance(raw_vector, (list, tuple)):
        raise EmbeddingResponseInvalid
    if len(raw_vector) != dimension:
        raise EmbeddingDimensionMismatch
    if any(
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        for value in raw_vector
    ):
        raise EmbeddingResponseInvalid
    return QueryEmbedding(
        vector=tuple(float(value) for value in raw_vector),
        model=model,
        dimension=dimension,
        generation=generation,
    )


def _statement_timeout_ms(deadline_seconds: float) -> int:
    return max(1, math.floor(deadline_seconds * 1_000 * 0.9))


def _pool_acquisition_timeout(remaining_seconds: float) -> float:
    return max(0.001, min(0.5, remaining_seconds))


def _rank_fused(
    fused: FusedCandidate,
    *,
    now: datetime,
) -> RankedCandidate:
    candidate = fused.candidate
    return rerank(
        RerankCandidate(
            candidate=candidate,
            fused_relevance=fused.fused_relevance,
            authority=candidate.authority_rank / 100.0,
            importance=candidate.importance,
            confidence=candidate.confidence,
            type_aware_recency=_episodic_recency(candidate, now=now),
        )
    )


def _rank_procedural(candidate: SearchCandidate) -> RankedCandidate:
    return rerank(
        RerankCandidate(
            candidate=candidate,
            fused_relevance=1.0,
            authority=candidate.authority_rank / 100.0,
            importance=candidate.importance,
            confidence=candidate.confidence,
            type_aware_recency=0.0,
        )
    )


def _episodic_recency(
    candidate: SearchCandidate,
    *,
    now: datetime,
) -> float:
    if candidate.type != "episodic":
        return 0.0
    valid_from = candidate.valid_from
    if valid_from.tzinfo is None:
        valid_from = valid_from.replace(tzinfo=UTC)
    age_days = max(0.0, (now - valid_from).total_seconds() / 86_400)
    return math.exp(-math.log(2) * age_days / 30.0)
