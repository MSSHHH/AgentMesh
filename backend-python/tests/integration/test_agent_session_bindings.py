"""PostgreSQL-backed Agent session binding continuity and isolation tests."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from testcontainers.community.postgres import PostgresContainer

from shrimpcrab.agents.adapters import AgentPlatform
from shrimpcrab.agents.sessions import AgentSessionService
from shrimpcrab.config import DatabaseSettings
from shrimpcrab.persistence.control_plane import Agent, User
from shrimpcrab.persistence.database import Database
from shrimpcrab.workflow.compiler import NodeInvocation

PROJECT_ROOT = Path(__file__).resolve().parents[2]
POSTGRES_IMAGE = "pgvector/pgvector:0.8.6-pg17-bookworm"


@pytest.fixture(scope="module")
def database() -> Iterator[Database]:
    with PostgresContainer(POSTGRES_IMAGE, driver="psycopg") as postgres:
        url = postgres.get_connection_url()
        alembic = Config(PROJECT_ROOT / "alembic.ini")
        alembic.set_main_option("sqlalchemy.url", url)
        asyncio.run(asyncio.to_thread(command.upgrade, alembic, "head"))
        database = Database(DatabaseSettings(dsn=SecretStr(url)))
        try:
            yield database
        finally:
            asyncio.run(database.dispose())


def _invocation(conversation_id: str) -> NodeInvocation:
    return NodeInvocation(
        node_id="researcher",
        label="Researcher",
        kind="worker",
        role="assistant",
        input_template=None,
        input_value="continue",
        state={
            "conversationId": conversation_id,
            "__principalUserId": "owner",
            "__projectId": "project",
        },
        agent_instance_id="agent",
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_binding_survives_service_restart_and_isolates_conversations(
    database: Database,
    tmp_path: Path,
) -> None:
    now = datetime.now(UTC)
    async with database.session() as session:
        session.add(
            User(
                id="owner",
                email="owner@example.com",
                username="owner",
                password_hash="hash",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        agent = Agent(
            id="agent",
            user_id="owner",
            name="Codex",
            agent_key="codex",
            manifest={"platform": "codex"},
            created_at=now,
            updated_at=now,
        )
        session.add(agent)

    first_service = AgentSessionService(database, session_root=tmp_path)
    async with first_service.acquire(
        agent=agent,
        platform=AgentPlatform.CODEX,
        invocation=_invocation("conversation-1"),
    ) as first:
        assert first is not None
        assert first.is_new
        await first_service.record_success(first, provider_session_id="thread-1")

    restarted_service = AgentSessionService(database, session_root=tmp_path)
    async with restarted_service.acquire(
        agent=agent,
        platform=AgentPlatform.CODEX,
        invocation=_invocation("conversation-1"),
    ) as resumed:
        assert resumed is not None
        assert not resumed.is_new
        assert resumed.context_id == first.context_id
        assert resumed.provider_session_id == "thread-1"
        reset = await restarted_service.reset(resumed, error="session not found")
        assert reset.context_id == resumed.context_id
        assert reset.provider_session_id is None
        assert reset.is_new
        await restarted_service.record_success(reset, provider_session_id="thread-2")

    second_restart = AgentSessionService(database, session_root=tmp_path)
    async with second_restart.acquire(
        agent=agent,
        platform=AgentPlatform.CODEX,
        invocation=_invocation("conversation-1"),
    ) as recovered_after_reset:
        assert recovered_after_reset is not None
        assert recovered_after_reset.provider_session_id == "thread-2"
        assert recovered_after_reset.context_id == first.context_id

    async with second_restart.acquire(
        agent=agent,
        platform=AgentPlatform.CODEX,
        invocation=_invocation("conversation-2"),
    ) as isolated:
        assert isolated is not None
        assert isolated.context_id != first.context_id
        assert isolated.provider_session_id is None
