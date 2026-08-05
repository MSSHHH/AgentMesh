"""Production dependency wiring for API and worker processes."""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import dataclass

from shrimpcrab.memory.config import Settings
from shrimpcrab.memory.curation.extractor import CandidateExtractor
from shrimpcrab.memory.curation.langmem_adapter import LangMemCandidateExtractor
from shrimpcrab.memory.curation.pipeline import CurationPipeline
from shrimpcrab.memory.curation.source_client import SourceClient
from shrimpcrab.memory.consolidation import (
    ConsolidationRepository,
    DreamPlanner,
    DreamRunner,
)
from shrimpcrab.memory.consolidation.light import LightDreamRunner
from shrimpcrab.memory.db import Database
from shrimpcrab.memory.embedding_registry import EmbeddingProviderRegistry
from shrimpcrab.memory.embedding_indexes import (
    generation_index_matches,
    load_generation_index_metadata,
)
from shrimpcrab.memory.main import ReadinessChecker, create_app
from shrimpcrab.memory.metrics import configure_json_logging
from shrimpcrab.memory.migrate import MIGRATIONS_DIRECTORY
from shrimpcrab.memory.repositories.jobs import JobRepository
from shrimpcrab.memory.repositories.memories import MemoryRepository
from shrimpcrab.memory.repositories.reviews import (
    ProjectDeletionRepository,
    ReviewRepository,
)
from shrimpcrab.memory.repositories.search import SearchRepository
from shrimpcrab.memory.retrieval.service import MemoryRetrievalService
from shrimpcrab.memory.retrieval.selector import selector_from_settings
from shrimpcrab.memory.worker import JobWorker


@dataclass(frozen=True, slots=True)
class DatabaseReadiness:
    database: Database
    name: str = "database"

    def check(self) -> None:
        expected_migrations = {
            path.stem for path in MIGRATIONS_DIRECTORY.glob("*.sql")
        }
        with self.database.transaction() as connection:
            extensions = {
                row.extname
                for row in connection.execute(
                    """
                    SELECT extname FROM pg_extension
                    WHERE extname IN ('vector', 'pg_trgm')
                    """
                ).fetchall()
            }
            migrations = {
                row.version
                for row in connection.execute(
                    "SELECT version FROM schema_migrations"
                ).fetchall()
            }
        if extensions != {"vector", "pg_trgm"}:
            raise RuntimeError("required database extensions are unavailable")
        if not expected_migrations <= migrations:
            raise RuntimeError("database migrations are incomplete")


@dataclass(frozen=True, slots=True)
class ConfigurationReadiness:
    settings: Settings
    name: str = "configuration"

    def check(self) -> None:
        self.settings.require_api_runtime()


@dataclass(frozen=True, slots=True)
class DependencyReadiness:
    settings: Settings
    name: str = "dependencies"

    def check(self) -> None:
        self.settings.embedding_registry()


@dataclass(frozen=True, slots=True)
class EmbeddingRoutesReadiness:
    database: Database
    registry: EmbeddingProviderRegistry
    default_generation: int = 1
    name: str = "embedding_routes"

    def check(self) -> None:
        self.registry.require(self.default_generation)
        with self.database.transaction() as connection:
            generations = {
                row.embedding_generation
                for row in connection.execute(
                    """
                    SELECT DISTINCT embedding_generation
                    FROM project_memory_state
                    """
                ).fetchall()
            }
            coverage = connection.execute(
                """
                SELECT state.embedding_generation AS generation,
                       count(*) AS current_count,
                       count(embedding.id) AS embedded_count
                FROM project_memory_state AS state
                JOIN memory_entries AS entry
                  ON entry.user_id = state.user_id
                 AND entry.project_id = state.project_id
                 AND entry.status IN ('active', 'disputed')
                JOIN memory_versions AS version
                  ON version.id = entry.current_version_id
                 AND version.user_id = entry.user_id
                 AND version.project_id = entry.project_id
                 AND version.valid_from <= now()
                 AND (
                   version.valid_to IS NULL OR version.valid_to > now()
                 )
                LEFT JOIN memory_embeddings AS embedding
                  ON embedding.version_id = version.id
                 AND embedding.user_id = version.user_id
                 AND embedding.project_id = version.project_id
                 AND embedding.generation = state.embedding_generation
                GROUP BY state.embedding_generation
                """
            ).fetchall()
            for row in coverage:
                if row.current_count != row.embedded_count:
                    raise RuntimeError(
                        "active embedding generation is incomplete"
                    )
            rows = connection.execute(
                """
                SELECT state.embedding_generation AS generation,
                       embedding.model, embedding.dimension
                FROM project_memory_state AS state
                JOIN memory_entries AS entry
                  ON entry.user_id = state.user_id
                 AND entry.project_id = state.project_id
                 AND entry.status IN ('active', 'disputed')
                JOIN memory_versions AS version
                  ON version.id = entry.current_version_id
                 AND version.user_id = entry.user_id
                 AND version.project_id = entry.project_id
                 AND version.valid_from <= now()
                 AND (
                   version.valid_to IS NULL OR version.valid_to > now()
                 )
                JOIN memory_embeddings AS embedding
                  ON embedding.version_id = version.id
                 AND embedding.user_id = version.user_id
                 AND embedding.project_id = version.project_id
                 AND embedding.generation = state.embedding_generation
                GROUP BY state.embedding_generation,
                         embedding.model, embedding.dimension
                ORDER BY state.embedding_generation,
                         embedding.model, embedding.dimension
                """
            ).fetchall()
            pairs: dict[int, set[tuple[str, int]]] = {}
            for row in rows:
                pairs.setdefault(row.generation, set()).add(
                    (row.model, row.dimension)
                )
            for generation, metadata_pairs in pairs.items():
                if len(metadata_pairs) != 1:
                    raise RuntimeError(
                        "active embedding metadata is inconsistent"
                    )
                model, dimension = next(iter(metadata_pairs))
                provider = self.registry.require(generation)
                if (
                    provider.model != model
                    or provider.dimension != dimension
                ):
                    raise RuntimeError(
                        "active embedding metadata does not match registry"
                    )
                index = load_generation_index_metadata(
                    connection, generation
                )
                if index is None or not generation_index_matches(
                    index,
                    generation=generation,
                    model=model,
                    dimension=dimension,
                ):
                    raise RuntimeError(
                        "active embedding index metadata is invalid"
                    )
        if set(generations) - set(self.registry.generations):
            raise RuntimeError(
                "active embedding generation has no configured provider"
            )


@dataclass(slots=True)
class Runtime:
    settings: Settings
    database: Database
    jobs: JobRepository
    memories: MemoryRepository
    embeddings: EmbeddingProviderRegistry

    def close(self) -> None:
        self.database.close()


def build_runtime(settings: Settings | None = None) -> Runtime:
    configured = (settings or Settings()).require_api_runtime()
    database = Database(configured.database_url)
    try:
        DatabaseReadiness(database).check()
        return Runtime(
            settings=configured,
            database=database,
            jobs=JobRepository(
                database,
                max_attempts=configured.max_attempts,
                retry_initial_seconds=configured.retry_initial_seconds,
                retry_max_seconds=configured.retry_max_seconds,
            ),
            memories=MemoryRepository(
                database,
                default_embedding_generation=(
                    configured.new_project_embedding_generation
                ),
            ),
            embeddings=configured.embedding_registry(),
        )
    except Exception:
        database.close()
        raise


def create_runtime_app():
    configure_json_logging()
    runtime = build_runtime()
    settings = runtime.settings
    settings.require_selector_runtime()
    registry = settings.embedding_registry()
    retrieval = MemoryRetrievalService(
        SearchRepository(
            runtime.database,
            default_embedding_generation=(
                settings.new_project_embedding_generation
            ),
        ),
        runtime.embeddings,
        selector=selector_from_settings(settings),
        selector_max_selected=settings.selector_max_selected,
        mode=settings.retrieval_mode,
    )
    @asynccontextmanager
    async def lifespan(_app):
        try:
            yield
        finally:
            runtime.close()

    try:
        app = create_app(
            job_repository=runtime.jobs,
            retrieval_service=retrieval,
            review_repository=ReviewRepository(
                runtime.database,
                default_embedding_generation=(
                    settings.new_project_embedding_generation
                ),
            ),
            project_deletion_repository=ProjectDeletionRepository(
                runtime.database
            ),
            service_token=settings.service_token,
            search_timeout_seconds=max(
                settings.search_timeout_seconds,
                (
                    settings.selector_timeout_seconds + 1.0
                    if settings.selector_enabled
                    else 0.0
                ),
            ),
            readiness=ReadinessChecker(
                (
                    DatabaseReadiness(runtime.database),
                    ConfigurationReadiness(settings),
                    DependencyReadiness(settings),
                    *(
                        (
                            EmbeddingRoutesReadiness(
                                runtime.database,
                                runtime.embeddings,
                                settings.new_project_embedding_generation,
                            ),
                        )
                        if registry
                        else ()
                    ),
                )
            ),
            lifespan=lifespan,
        )
    except Exception:
        runtime.close()
        raise
    app.state.runtime = runtime
    return app


def build_worker(
    settings: Settings | None = None,
    *,
    worker_id: str,
    extractor: CandidateExtractor | None = None,
) -> tuple[Runtime, JobWorker]:
    configured_input = (settings or Settings()).require_worker_runtime()
    runtime = build_runtime(configured_input)
    configured = runtime.settings
    pipeline = CurationPipeline(
        jobs=runtime.jobs,
        source_client=SourceClient(
            configured.platform_internal_base_url,
            configured.service_token,
        ),
        extractor=extractor
        or LangMemCandidateExtractor.from_openai_compatible(
            model=configured.curator_model,
            base_url=configured.curator_base_url,
            api_key=configured.curator_api_key,
        ),
        embedding_registry=runtime.embeddings,
        memories=runtime.memories,
    )
    dream_runner = _build_dream_runner(configured, runtime)
    return runtime, JobWorker(
        worker_id=worker_id,
        jobs=runtime.jobs,
        pipeline=pipeline,
        lease_seconds=configured.lease_seconds,
        heartbeat_interval_seconds=configured.heartbeat_seconds,
        dream_runner=dream_runner,
    )


def _build_dream_runner(
    settings: Settings,
    runtime: Runtime,
) -> DreamRunner | None:
    if not settings.dream_enabled:
        return None
    # 轻量 CC 式 auto dream：确定性去重整理，无 LLM 规划 / drift /
    # supersede-archive 内容操作 / embedding。门控参数沿用现有配置。
    return LightDreamRunner(
        repository=ConsolidationRepository(
            runtime.database,
            default_embedding_generation=(
                settings.new_project_embedding_generation
            ),
        ),
        enabled=settings.dream_enabled,
        min_interval_hours=settings.dream_min_interval_hours,
        min_executions=settings.dream_min_executions,
        poll_seconds=settings.dream_poll_seconds,
    )
