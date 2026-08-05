from __future__ import annotations

from dataclasses import replace
import pytest

from shrimpcrab.memory.contracts import curation_job_idempotency_key
from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.curation.evidence import sha256_text
from shrimpcrab.memory.curation.pipeline import CurationPipeline
from shrimpcrab.memory.curation.source_client import SourceContent
from shrimpcrab.memory.domain.models import MemoryCandidate
from shrimpcrab.memory.embedding_registry import EmbeddingProviderRegistry
from shrimpcrab.memory.repositories.memories import MemoryRepository


class ManifestSourceClient:
    def fetch(self, execution_id, item) -> SourceContent:
        content = "The selected database is PostgreSQL."
        assert item.content_hash == sha256_text(content)
        return SourceContent(
            source_id=item.source_id,
            content=content,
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
                type="project",
                topic_key="architecture.database.engine",
                content="The database is PostgreSQL.",
                description="the selected database engine",
                confidence=0.94,
                authority_rank=source.authority_rank,
                source_ids=(source.source_id,),
                execution_id=source.execution_id,
            )
        ]


@pytest.fixture
def pipeline_request(curation_request):
    content = "The selected database is PostgreSQL."
    source = curation_request.sources[0].model_copy(
        update={
            "source_id": "6c23ed5a-652d-46af-99b0-2466c2722f28",
            "content_hash": sha256_text(content),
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
async def test_pipeline_persists_grounded_candidate_version_and_embedding(
    database, job_repo, pipeline_request
) -> None:
    accepted = job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    claimed = job_repo.claim("worker-pipeline")
    assert claimed is not None
    memories = MemoryRepository(database)
    pipeline = CurationPipeline(
        jobs=job_repo,
        source_client=ManifestSourceClient(),
        extractor=GroundedExtractor(),
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=memories,
    )

    await pipeline.run(claimed)

    with database.transaction() as connection:
        job = connection.execute(
            """
            SELECT status, stage, stage_timings
            FROM memory_jobs
            WHERE id = %s
            """,
            (accepted.id,),
        ).fetchone()
        source = connection.execute(
            """
            SELECT source_type, authority_rank, execution_id
            FROM memory_sources
            WHERE user_id = %s AND project_id = %s
            """,
            (claimed.user_id, claimed.project_id),
        ).fetchone()
        candidate = connection.execute(
            """
            SELECT status, decision, execution_id
            FROM memory_candidates
            WHERE job_id = %s
            """,
            (accepted.id,),
        ).fetchone()
        embedding = connection.execute(
            """
            SELECT model, dimension, generation, embedding
            FROM memory_embeddings
            """
        ).fetchone()
        entry_description = connection.execute(
            """
            SELECT description
            FROM memory_entries
            WHERE user_id = %s AND project_id = %s
            """,
            (claimed.user_id, claimed.project_id),
        ).fetchone()

    assert job.status == "completed"
    assert job.stage == "completed"
    assert set(job.stage_timings) >= {
        "collect",
        "extract",
        "match",
        "decide",
        "commit",
    }
    assert source == ("project_document", 80, claimed.execution_id)
    assert candidate == ("accepted", "INSERT", claimed.execution_id)
    assert embedding.model == "deterministic-fake-v1"
    assert embedding.dimension == 3
    assert embedding.generation == 1
    assert list(embedding.embedding) != [0.0, 0.0, 0.0]
    assert entry_description[0] == "the selected database engine"


@pytest.mark.anyio
async def test_new_project_curation_uses_configured_generation_without_gen1(
    database, job_repo, pipeline_request
) -> None:
    job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    claimed = job_repo.claim("worker-generation-two")
    assert claimed is not None
    pipeline = CurationPipeline(
        jobs=job_repo,
        source_client=ManifestSourceClient(),
        extractor=GroundedExtractor(),
        embedding_registry=EmbeddingProviderRegistry.single(
            DeterministicEmbeddingProvider(
                model="embedding-v2", dimension=3, generation=2
            )
        ),
        memories=MemoryRepository(
            database, default_embedding_generation=2
        ),
    )

    await pipeline.run(claimed)

    with database.transaction() as connection:
        embedding = connection.execute(
            """
            SELECT generation, model
            FROM memory_embeddings
            """
        ).fetchone()
        state = connection.execute(
            """
            SELECT embedding_generation
            FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (claimed.user_id, claimed.project_id),
        ).fetchone()
    assert embedding == (2, "embedding-v2")
    assert state.embedding_generation == 2


@pytest.mark.anyio
async def test_stale_lease_cannot_commit_persisted_candidate(
    database, job_repo, frozen_clock, pipeline_request
) -> None:
    job_repo.accept(
        curation_job_idempotency_key(pipeline_request),
        pipeline_request,
    )
    stale = job_repo.claim("worker-stale")
    assert stale is not None
    memories = MemoryRepository(database)
    pipeline = CurationPipeline(
        jobs=job_repo,
        source_client=ManifestSourceClient(),
        extractor=GroundedExtractor(),
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=memories,
    )
    candidates = await pipeline.persist_extraction(stale)
    stale_match = memories.match_candidate(stale, candidates[0])
    frozen_clock.advance(seconds=61)
    current = job_repo.claim("worker-current")
    assert current is not None

    with pytest.raises(ValueError, match="leased"):
        memories.commit_decision(
            stale,
            replace(candidates[0], authority_rank=100),
            relation="none",
            match_snapshot=stale_match,
            embedding=[0.1, 0.2, 0.3],
            embedding_model="deterministic-fake-v1",
            embedding_generation=1,
        )

    with database.transaction() as connection:
        versions = connection.execute(
            "SELECT count(*) FROM memory_versions"
        ).fetchone()[0]
    assert versions == 0


@pytest.mark.anyio
async def test_pipeline_rejects_duplicate_manifest_source_identity(
    database, job_repo, pipeline_request
) -> None:
    duplicate_request = pipeline_request.model_copy(
        update={
            "total_content_size_bytes": (
                pipeline_request.total_content_size_bytes * 2
            ),
            "sources": [
                pipeline_request.sources[0],
                pipeline_request.sources[0],
            ],
        }
    )
    job_repo.accept(
        curation_job_idempotency_key(duplicate_request),
        duplicate_request,
    )
    claimed = job_repo.claim("worker-duplicate-source")
    assert claimed is not None
    pipeline = CurationPipeline(
        jobs=job_repo,
        source_client=ManifestSourceClient(),
        extractor=GroundedExtractor(),
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=MemoryRepository(database),
    )

    with pytest.raises(ValueError, match="accepted manifest"):
        await pipeline.persist_extraction(claimed)
