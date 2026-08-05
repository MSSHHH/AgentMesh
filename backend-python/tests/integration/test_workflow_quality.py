"""Durable retry/checkpoint gates used by the Workflow quality evaluation."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import select
from testcontainers.community.postgres import PostgresContainer

from shrimpcrab.config import DatabaseSettings
from shrimpcrab.persistence.control_plane import User
from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.workflow_models import WorkflowEvent
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.runtime import WorkflowRuntimeRepository

PROJECT_ROOT = Path(__file__).resolve().parents[2]
POSTGRES_IMAGE = "pgvector/pgvector:0.8.6-pg17-bookworm"


@pytest.fixture(scope="module")
def database() -> Iterator[Database]:
    with PostgresContainer(POSTGRES_IMAGE, driver="psycopg") as postgres:
        url = postgres.get_connection_url()
        alembic = Config(PROJECT_ROOT / "alembic.ini")
        alembic.set_main_option("sqlalchemy.url", url)
        asyncio.run(asyncio.to_thread(command.upgrade, alembic, "head"))
        db = Database(DatabaseSettings(dsn=SecretStr(url)))
        try:
            yield db
        finally:
            asyncio.run(db.dispose())


@pytest.mark.integration
@pytest.mark.asyncio
async def test_retry_same_activation_and_checkpoint_recovery(
    database: Database,
) -> None:
    owner = Principal("quality-owner")
    now = datetime.now(UTC)
    async with database.session() as session:
        session.add(
            User(
                id=owner.user_id,
                email="workflow-quality@example.invalid",
                username="workflow-quality",
                password_hash="fixture",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        dsl = {
            "schemaVersion": "1.0",
            "name": "quality retry",
            "entryNodeId": "start",
            "nodes": [
                {"id": "start", "type": "start", "label": "Input"},
                {"id": "worker", "type": "agent", "label": "Worker", "kind": "worker"},
                {"id": "end", "type": "end", "label": "End"},
            ],
            "edges": [
                {"id": "e1", "from": "start", "to": "worker"},
                {"id": "e2", "from": "worker", "to": "end"},
            ],
            "execution": {"mode": "dag", "maxConcurrency": 1, "timeoutSec": 300},
        }
        runtime = WorkflowRuntimeRepository(session)
        creation = await runtime.create_execution(
            owner,
            dsl=dsl,
            normalized_ir={"fixture": "quality"},
            input_value={"task": "retry and recover"},
            idempotency_key=f"quality-{now.timestamp()}",
            timeout_seconds=300,
        )
        activation = await runtime.create_activation(
            owner,
            creation.execution.id,
            node_id="worker",
            input_value={"task": "retry"},
        )
        first = await runtime.start_attempt(
            owner, activation.id, worker_id="quality-1", lease_token="lease-1"
        )
        await runtime.mark_attempt_orphaned(
            owner, first.id, detail="simulated worker crash"
        )
        second = await runtime.start_attempt(
            owner, activation.id, worker_id="quality-2", lease_token="lease-2"
        )
        await runtime.complete_attempt(
            owner,
            second.id,
            output={"text": "recovered"},
            state_delta={"worker": "recovered"},
        )
        await runtime.checkpoint(
            owner,
            creation.execution.id,
            adk_events=[{"eventId": "quality-2", "output": "recovered"}],
        )
        reconstructed = await runtime.reconstruct(owner, creation.execution.id)
        events = list(
            (
                await session.scalars(
                    select(WorkflowEvent)
                    .where(WorkflowEvent.execution_id == creation.execution.id)
                    .order_by(WorkflowEvent.sequence)
                )
            ).all()
        )

    assert [first.attempt_number, second.attempt_number] == [1, 2]
    assert first.orphaned is True
    assert activation.status.value == "succeeded"
    assert reconstructed.state["worker"] == "recovered"
    assert reconstructed.adk_events[0]["eventId"] == "quality-2"
    assert [event.sequence for event in events] == list(range(1, len(events) + 1))
    assert {event.type for event in events} >= {
        "activation.orphaned",
        "activation.succeeded",
    }
