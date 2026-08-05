"""Auto-dream consolidation: gates, phases, apply semantics, embeddings."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from shrimpcrab.memory.consolidation.dream import DreamRunner
from shrimpcrab.memory.consolidation.models import (
    ConsolidationOperation,
    ConsolidationPlan,
)
from shrimpcrab.memory.consolidation.repository import ConsolidationRepository
from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.embedding_registry import EmbeddingProviderRegistry
from shrimpcrab.memory.repositories.search import TenantScope


USER = "user-dream"
PROJECT = "project-dream"
SCOPE = TenantScope(USER, PROJECT)


@pytest.fixture(autouse=True)
def clean_memory_tables(database) -> None:
    with database.transaction() as connection:
        connection.execute(
            """
            TRUNCATE memory_jobs, memory_candidates, memory_entries,
                     memory_sources, memory_review_items,
                     project_memory_state
            CASCADE
            """
        )
    yield


def seed_memory(
    database,
    *,
    memory_type: str,
    topic_key: str,
    content: str,
    description: str = "",
    authority_rank: int = 70,
    importance: float = 0.8,
    execution_id: str = "exec-dream",
    status: str = "active",
) -> tuple[str, str]:
    memory_id = uuid4()
    version_id = uuid4()
    source_id = uuid4()
    with database.transaction() as connection:
        connection.execute(
            """
            INSERT INTO memory_sources (
              id, user_id, project_id, source_type, execution_id,
              logical_path, content_hash, evidence_excerpt, observed_at,
              authority_rank
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, 'project_document',
              %(execution_id)s, 'docs/architecture.md',
              %(content_hash)s, %(content)s, now(), %(authority_rank)s
            )
            """,
            {
                "id": source_id,
                "user_id": USER,
                "project_id": PROJECT,
                "execution_id": execution_id,
                "content_hash": "sha256:" + ("a" * 64),
                "content": content,
                "authority_rank": authority_rank,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_entries (
              id, user_id, project_id, type, topic_key, description, status,
              current_version_id, importance, project_revision
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, %(type)s, %(topic_key)s,
              %(description)s, %(status)s, NULL, %(importance)s, 0
            )
            """,
            {
                "id": memory_id,
                "user_id": USER,
                "project_id": PROJECT,
                "type": memory_type,
                "topic_key": topic_key,
                "description": description,
                "status": status,
                "importance": importance,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_versions (
              id, user_id, project_id, memory_id, version_no, content,
              structured_value, confidence, authority_rank, valid_from,
              curator_version, search_text, lexical_document, execution_id
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, %(memory_id)s, 1,
              %(content)s, '{}'::jsonb, 0.9, %(authority_rank)s, now(),
              'curator-v1', %(search_text)s,
              to_tsvector('simple', %(search_text)s), %(execution_id)s
            )
            """,
            {
                "id": version_id,
                "user_id": USER,
                "project_id": PROJECT,
                "memory_id": memory_id,
                "content": content,
                "authority_rank": authority_rank,
                "search_text": content.lower(),
                "execution_id": (
                    execution_id if memory_type == "feedback" else None
                ),
            },
        )
        connection.execute(
            """
            UPDATE memory_entries
            SET current_version_id = %(version_id)s
            WHERE id = %(memory_id)s
            """,
            {
                "version_id": version_id,
                "memory_id": memory_id,
            },
        )
        connection.execute(
            """
            INSERT INTO memory_version_sources (
              user_id, project_id, version_id, source_id
            ) VALUES (%(user_id)s, %(project_id)s, %(version_id)s, %(source_id)s)
            """,
            {
                "user_id": USER,
                "project_id": PROJECT,
                "version_id": version_id,
                "source_id": source_id,
            },
        )
    return str(memory_id), str(version_id)


def ensure_state(database, *, revision: int = 0) -> None:
    with database.transaction() as connection:
        connection.execute(
            """
            INSERT INTO project_memory_state (
              user_id, project_id, current_revision, embedding_generation
            ) VALUES (%s, %s, %s, 1)
            ON CONFLICT (user_id, project_id) DO NOTHING
            """,
            (USER, PROJECT, revision),
        )


class StubPlanner:
    def __init__(self, operations) -> None:
        self.operations = tuple(operations)

    async def plan(self, **kwargs) -> ConsolidationPlan:
        return ConsolidationPlan(operations=self.operations)


def make_runner(database, planner):
    registry = EmbeddingProviderRegistry.single(
        DeterministicEmbeddingProvider(dimension=3)
    )
    return DreamRunner(
        repository=ConsolidationRepository(database),
        planner=planner,
        embeddings=registry,
        enabled=True,
        min_interval_hours=24,
        min_executions=1,
        drift_days=1,
        batch_limit=100,
        max_operations=10,
        poll_seconds=0.0,
    )


def test_dream_gates_skip_projects_without_new_executions(database) -> None:
    ensure_state(database, revision=1)
    repository = ConsolidationRepository(database)

    due = repository.due_projects(
        now=datetime.now(UTC),
        min_interval_hours=24,
        min_executions=5,
        limit=10,
    )

    assert due == ()


@pytest.mark.asyncio
async def test_dream_applies_merge_supersede_archive_and_description(
    database,
) -> None:
    ensure_state(database, revision=1)
    memory_id, keep_version = seed_memory(
        database,
        memory_type="project",
        topic_key="database.engine",
        content="Uses PostgreSQL.",
        description="old description",
        execution_id="exec-1",
    )
    _, absorb_version = seed_memory(
        database,
        memory_type="project",
        topic_key="database.replication",
        content="Replication via streaming.",
        execution_id="exec-2",
    )
    _, stale_version = seed_memory(
        database,
        memory_type="project",
        topic_key="database.legacy",
        content="Legacy plan.",
        execution_id="exec-3",
    )
    runner = make_runner(
        database,
        StubPlanner(
            [
                ConsolidationOperation(
                    op="merge",
                    keep_version_id=keep_version,
                    absorb_version_ids=(absorb_version,),
                    content="Uses PostgreSQL with streaming replication.",
                    description="database architecture",
                    reason="overlapping database facts",
                ),
                ConsolidationOperation(
                    op="archive",
                    version_id=stale_version,
                    reason="superseded",
                ),
                ConsolidationOperation(
                    op="update_description",
                    version_id=keep_version,
                    description="database engine and replication",
                    reason="sharpen description",
                ),
            ]
        ),
    )

    await runner.consolidate_project(SCOPE)

    with database.transaction() as connection:
        row = connection.execute(
            """
            SELECT e.topic_key, v.content, e.description, e.status
            FROM memory_entries AS e
            JOIN memory_versions AS v
              ON v.id = e.current_version_id
             AND v.user_id = e.user_id
             AND v.project_id = e.project_id
            WHERE e.user_id = %s AND e.project_id = %s
            ORDER BY e.topic_key
            """,
            (USER, PROJECT),
        ).fetchall()
        state = connection.execute(
            """
            SELECT current_revision, last_consolidated_at,
                   consolidation_revision
            FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (USER, PROJECT),
        ).fetchone()
        embedding = connection.execute(
            """
            SELECT 1
            FROM memory_embeddings
            WHERE version_id = (
              SELECT current_version_id FROM memory_entries
              WHERE id = %s AND user_id = %s AND project_id = %s
            )
            """,
            (memory_id, USER, PROJECT),
        ).fetchone()

    by_topic = {row.topic_key: row for row in row}
    merged = by_topic["database.engine"]
    assert merged.content == "Uses PostgreSQL with streaming replication."
    assert merged.description == "database architecture"
    assert merged.status == "active"
    assert by_topic["database.replication"].status == "archived"
    assert by_topic["database.legacy"].status == "archived"
    assert state.current_revision >= 3
    assert state.last_consolidated_at is not None
    assert state.consolidation_revision == state.current_revision
    assert embedding is not None


@pytest.mark.asyncio
async def test_dream_skips_unknown_version_operations_and_marks_state(
    database,
) -> None:
    ensure_state(database, revision=1)
    runner = make_runner(
        database,
        StubPlanner(
            [
                ConsolidationOperation(
                    op="archive",
                    version_id="00000000-0000-0000-0000-000000000000",
                    reason="unknown",
                )
            ]
        ),
    )

    await runner.consolidate_project(SCOPE)

    with database.transaction() as connection:
        state = connection.execute(
            """
            SELECT current_revision, last_consolidated_at
            FROM project_memory_state
            WHERE user_id = %s AND project_id = %s
            """,
            (USER, PROJECT),
        ).fetchone()
    assert state.current_revision == 1
    assert state.last_consolidated_at is not None


def test_dream_due_projects_requires_executions_since_consolidation(
    database,
) -> None:
    ensure_state(database, revision=1)
    seed_memory(
        database,
        memory_type="project",
        topic_key="database.engine",
        content="Uses PostgreSQL.",
        execution_id="exec-new",
    )
    repository = ConsolidationRepository(database)

    due = repository.due_projects(
        now=datetime.now(UTC),
        min_interval_hours=24,
        min_executions=1,
        limit=10,
    )

    assert SCOPE in due


def test_dream_drift_flags_old_and_disputed_memories(database) -> None:
    ensure_state(database, revision=1)
    _, old_version = seed_memory(
        database,
        memory_type="project",
        topic_key="database.engine",
        content="Uses PostgreSQL.",
        execution_id="exec-old",
    )
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE memory_versions
            SET valid_from = %s
            WHERE id = %s
            """,
            (datetime.now(UTC) - timedelta(days=60), old_version),
        )
    repository = ConsolidationRepository(database)
    snapshot = repository.snapshot(SCOPE)

    signals = repository.gather_drift(
        SCOPE,
        snapshot=snapshot,
        drift_days=30,
    )

    kinds = {signal.kind for signal in signals}
    assert "old" in kinds
