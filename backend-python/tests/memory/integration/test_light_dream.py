"""Lightweight auto-dream: gates and deterministic dedupe semantics."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from shrimpcrab.memory.consolidation.light import LightDreamRunner
from shrimpcrab.memory.consolidation.repository import ConsolidationRepository
from shrimpcrab.memory.repositories.search import TenantScope
from tests.memory.integration.test_dream_consolidation import (
    PROJECT,
    SCOPE,
    USER,
    seed_memory,
)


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


def _runner(database) -> LightDreamRunner:
    return LightDreamRunner(
        ConsolidationRepository(
            database,
            default_embedding_generation=1,
        ),
        min_interval_hours=1,
        min_executions=1,
        poll_seconds=0,
    )


@pytest.mark.asyncio
async def test_light_dream_archives_duplicate_topic_versions(
    database,
) -> None:
    memory_id, old_version = seed_memory(
        database,
        memory_type="project",
        topic_key="runtime.service.port",
        content="port 8100",
        authority_rank=80,
    )
    with database.transaction() as connection:
        new_version = uuid4()
        connection.execute(
            """
            INSERT INTO memory_versions (
              id, user_id, project_id, memory_id, version_no, content,
              structured_value, confidence, authority_rank, valid_from,
              curator_version, search_text, lexical_document, execution_id
            ) VALUES (
              %(id)s, %(user_id)s, %(project_id)s, %(memory_id)s, 2,
              'port 8200', '{}'::jsonb, 0.9, 80, now(),
              'curator-v1', 'port 8200',
              to_tsvector('simple', 'port 8200'), NULL
            )
            """,
            {
                "id": new_version,
                "user_id": USER,
                "project_id": PROJECT,
                "memory_id": memory_id,
            },
        )
        connection.execute(
            """
            UPDATE memory_versions
            SET valid_from = valid_from + interval '1 hour'
            WHERE id = %s
            """,
            (new_version,),
        )

    await _runner(database).consolidate_project(SCOPE)

    with database.transaction() as connection:
        old_row = connection.execute(
            "SELECT valid_to FROM memory_versions WHERE id = %s",
            (old_version,),
        ).fetchone()
        new_row = connection.execute(
            "SELECT valid_to FROM memory_versions WHERE id = %s",
            (new_version,),
        ).fetchone()
        entry = connection.execute(
            """
            SELECT current_version_id, status
            FROM memory_entries
            WHERE id = %s
            """,
            (memory_id,),
        ).fetchone()
    assert old_row.valid_to is not None
    assert new_row.valid_to is None
    assert str(entry.current_version_id) == str(new_version)
    assert entry.status == "active"


@pytest.mark.asyncio
async def test_light_dream_leaves_single_topic_untouched(
    database,
) -> None:
    memory_id, version_id = seed_memory(
        database,
        memory_type="project",
        topic_key="architecture.engine",
        content="PostgreSQL",
        authority_rank=80,
    )

    await _runner(database).consolidate_project(SCOPE)

    with database.transaction() as connection:
        row = connection.execute(
            "SELECT valid_to FROM memory_versions WHERE id = %s",
            (version_id,),
        ).fetchone()
        entry = connection.execute(
            """
            SELECT current_version_id
            FROM memory_entries
            WHERE id = %s
            """,
            (memory_id,),
        ).fetchone()
    assert row.valid_to is None
    assert str(entry.current_version_id) == str(version_id)


def test_light_dream_gate_skips_project_without_new_executions(
    database,
) -> None:
    seed_memory(
        database,
        memory_type="project",
        topic_key="a.b",
        content="fact",
    )
    runner = _runner(database)
    with database.transaction() as connection:
        connection.execute(
            """
            UPDATE project_memory_state
            SET last_consolidated_at = now()
            WHERE user_id = %s AND project_id = %s
            """,
            (USER, PROJECT),
        )

    due = runner._repository.due_projects(
        now=datetime.now(UTC),
        min_interval_hours=1,
        min_executions=1,
    )
    assert due == ()
