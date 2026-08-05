"""Durable workflow interrupt / user-approval / resume integration tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import func, select
from testcontainers.community.postgres import PostgresContainer

from shrimpcrab.config import DatabaseSettings
from shrimpcrab.persistence.control_plane import Project, User
from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.repositories import TenantRepository
from shrimpcrab.persistence.workflow_models import (
    WorkflowActivation,
    WorkflowEvent,
    WorkflowInterrupt,
)
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.adapters.google_adk import GoogleAdkRuntimeAdapter
from shrimpcrab.workflow.runtime import (
    ExecutionStatus,
    WorkflowRuntimeRepository,
)
from shrimpcrab.workflow.service import (
    FixtureAgentBackend,
    WorkflowExecutionService,
    _non_task_reply,
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]
POSTGRES_IMAGE = "pgvector/pgvector:0.8.6-pg17-bookworm"


APPROVAL_DSL = {
    "schemaVersion": "1.0",
    "name": "Approval flow",
    "description": "Interrupt for user approval",
    "entryNodeId": "start",
    "nodes": [
        {
            "id": "start",
            "type": "start",
            "label": "Input",
            "outputKey": "user_task",
        },
        {
            "id": "worker",
            "type": "agent",
            "label": "worker",
            "kind": "worker",
            "inputTemplate": "{{upstream_outputs}}",
            "outputKey": "worker_output",
        },
        {
            "id": "approve",
            "type": "approval",
            "label": "Approval",
            "prompt": "Approve publishing the change?",
        },
        {
            "id": "end-approved",
            "type": "end",
            "label": "Approved",
        },
        {
            "id": "end-rejected",
            "type": "end",
            "label": "Rejected",
        },
    ],
    "edges": [
        {"id": "e1", "from": "start", "to": "worker"},
        {"id": "e2", "from": "worker", "to": "approve"},
        {
            "id": "e3",
            "from": "approve",
            "to": "end-approved",
            "branch": "approved",
        },
        {
            "id": "e4",
            "from": "approve",
            "to": "end-rejected",
            "branch": "rejected",
        },
    ],
    "execution": {
        "mode": "dag",
        "maxConcurrency": 1,
        "timeoutSec": 300,
    },
    "metadata": {"source": "template", "generatedBy": "interrupt-test"},
}


LINEAR_DSL = {
    "schemaVersion": "1.0",
    "name": "Linear pause flow",
    "description": "Linear flow for pause/resume verification",
    "entryNodeId": "start",
    "nodes": [
        {"id": "start", "type": "start", "label": "Input", "outputKey": "user_task"},
        {
            "id": "worker",
            "type": "agent",
            "label": "worker",
            "kind": "worker",
            "inputTemplate": "{{upstream_outputs}}",
            "outputKey": "worker_output",
        },
        {"id": "end", "type": "end", "label": "Output", "resultKey": "final_output"},
    ],
    "edges": [
        {"id": "e1", "from": "start", "to": "worker"},
        {"id": "e2", "from": "worker", "to": "end"},
    ],
    "execution": {"mode": "dag", "maxConcurrency": 1, "timeoutSec": 300},
    "metadata": {"source": "template", "generatedBy": "pause-test"},
}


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


def durable_adapter_factory(database: Database):
    from google.adk.sessions import DatabaseSessionService

    session_service = DatabaseSessionService(db_engine=database.engine)
    return lambda: GoogleAdkRuntimeAdapter(session_service=session_service)


@pytest.mark.asyncio
async def test_approval_interrupt_pauses_and_resumes(
    database: Database,
) -> None:
    owner = Principal("approval-owner")
    now = datetime.now(UTC)
    async with database.session() as session:
        session.add(
            User(
                id=owner.user_id,
                email="approval@example.invalid",
                username="approval-owner",
                password_hash="fixture",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        session.add(
            Project(
                id="approval-project",
                user_id=owner.user_id,
                name="Approval Project",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        creation = await WorkflowRuntimeRepository(session).create_execution(
            owner,
            dsl=APPROVAL_DSL,
            normalized_ir={"fixture": "approval"},
            input_value={"task": "prepare the change for approval"},
            idempotency_key="approval-flow-1",
            timeout_seconds=300,
            project_id="approval-project",
        )
        execution_id = creation.execution.id

    service = WorkflowExecutionService(
        database,
        adapter_factory=durable_adapter_factory(database),
    )

    # First run: reaches the approval node and pauses durably.
    await service.execute(owner, execution_id, worker_id="interrupt-worker")

    async with database.session() as session:
        runtime = WorkflowRuntimeRepository(session)
        execution = await runtime.get_execution(owner, execution_id)
        assert execution.status == ExecutionStatus.INTERRUPTED
        interrupt = await runtime.latest_responded_interrupt(owner, execution_id)
        assert interrupt is None
        interrupts = (
            await session.scalars(
                select(WorkflowInterrupt).where(
                    WorkflowInterrupt.execution_id == execution_id
                )
            )
        ).all()
        assert len(interrupts) == 1
        assert interrupts[0].status == "pending"
        assert interrupts[0].prompt == "Approve publishing the change?"
        assert interrupts[0].interrupt_key == "approval:approve"

    # User approves; execution resumes and completes.
    async with database.session() as session:
        await WorkflowRuntimeRepository(session).respond_interrupt(
            owner,
            interrupts[0].id,
            response={"approved": True, "comment": "looks good"},
        )

    await service.execute(owner, execution_id, worker_id="interrupt-worker")

    async with database.session() as session:
        runtime = WorkflowRuntimeRepository(session)
        execution = await runtime.get_execution(owner, execution_id)
        assert execution.status == ExecutionStatus.SUCCEEDED
        events = (
            await session.scalars(
                select(WorkflowEvent).where(
                    WorkflowEvent.execution_id == execution_id
                )
            )
        ).all()
        for debug_event in events:
            print(
                "EVENT",
                debug_event.type,
                debug_event.node_id,
                "payload=",
                debug_event.payload,
            )
        assert any(
            event.payload.get("route") == "approved"
            for event in events
        )


@pytest.mark.asyncio
async def test_approval_rejection_routes_to_rejected_branch(
    database: Database,
) -> None:
    owner = Principal("reject-owner")
    now = datetime.now(UTC)
    async with database.session() as session:
        session.add(
            User(
                id=owner.user_id,
                email="reject@example.invalid",
                username="reject-owner",
                password_hash="fixture",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        session.add(
            Project(
                id="reject-project",
                user_id=owner.user_id,
                name="Reject Project",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        creation = await WorkflowRuntimeRepository(session).create_execution(
            owner,
            dsl=APPROVAL_DSL,
            normalized_ir={"fixture": "approval"},
            input_value={"task": "prepare the change for rejection"},
            idempotency_key="approval-flow-2",
            timeout_seconds=300,
            project_id="reject-project",
        )
        execution_id = creation.execution.id

    service = WorkflowExecutionService(
        database,
        adapter_factory=durable_adapter_factory(database),
    )
    await service.execute(owner, execution_id, worker_id="interrupt-worker")

    async with database.session() as session:
        runtime = WorkflowRuntimeRepository(session)
        interrupt = (
            await session.scalars(
                select(WorkflowInterrupt).where(
                    WorkflowInterrupt.execution_id == execution_id
                )
            )
        ).one()
        await runtime.respond_interrupt(
            owner,
            interrupt.id,
            response={"approved": False, "comment": "not now"},
        )

    await service.execute(owner, execution_id, worker_id="interrupt-worker")

    async with database.session() as session:
        execution = await WorkflowRuntimeRepository(session).get_execution(
            owner, execution_id
        )
        assert execution.status == ExecutionStatus.SUCCEEDED
        events = (
            await session.scalars(
                select(WorkflowEvent).where(
                    WorkflowEvent.execution_id == execution_id
                )
            )
        ).all()
        assert any(
            event.payload.get("route") == "rejected"
            for event in events
        )


@pytest.mark.asyncio
async def test_user_pause_and_resume_running_execution(
    database: Database,
) -> None:
    owner = Principal("pause-owner")
    now = datetime.now(UTC)
    async with database.session() as session:
        session.add(
            User(
                id=owner.user_id,
                email="pause@example.invalid",
                username="pause-owner",
                password_hash="fixture",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        session.add(
            Project(
                id="pause-project",
                user_id=owner.user_id,
                name="Pause Project",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        creation = await WorkflowRuntimeRepository(session).create_execution(
            owner,
            dsl=LINEAR_DSL,
            normalized_ir={"fixture": "linear"},
            input_value={"task": "run once"},
            idempotency_key="pause-flow-1",
            timeout_seconds=300,
            project_id="pause-project",
        )
        execution_id = creation.execution.id

    service = WorkflowExecutionService(
        database,
        adapter_factory=durable_adapter_factory(database),
    )

    # User requests a pause before/while running; the worker pauses the run.
    async with database.session() as session:
        paused_view = await WorkflowRuntimeRepository(session).request_pause(
            owner, execution_id
        )
        assert paused_view.pause_requested_at is not None

    await service.execute(owner, execution_id, worker_id="pause-worker")

    async with database.session() as session:
        execution = await WorkflowRuntimeRepository(session).get_execution(
            owner, execution_id
        )
        assert execution.status == ExecutionStatus.PAUSED
        assert execution.pause_requested_at is None

    # User resumes; the run continues to completion.
    async with database.session() as session:
        resumed = await WorkflowRuntimeRepository(session).request_resume(
            owner, execution_id
        )
        assert resumed.status == ExecutionStatus.QUEUED

    await service.execute(owner, execution_id, worker_id="pause-worker")

    async with database.session() as session:
        execution = await WorkflowRuntimeRepository(session).get_execution(
            owner, execution_id
        )
        assert execution.status == ExecutionStatus.SUCCEEDED
        events = (
            await session.scalars(
                select(WorkflowEvent).where(
                    WorkflowEvent.execution_id == execution_id
                )
            )
        ).all()
        assert any(event.type == "execution.paused" for event in events)
        assert any(event.type == "execution.resumed" for event in events)


@pytest.mark.asyncio
async def test_user_cancel_stops_running_execution(
    database: Database,
) -> None:
    owner = Principal("cancel-owner")
    now = datetime.now(UTC)
    async with database.session() as session:
        session.add(
            User(
                id=owner.user_id,
                email="cancel@example.invalid",
                username="cancel-owner",
                password_hash="fixture",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        session.add(
            Project(
                id="cancel-project",
                user_id=owner.user_id,
                name="Cancel Project",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        creation = await WorkflowRuntimeRepository(session).create_execution(
            owner,
            dsl=LINEAR_DSL,
            normalized_ir={"fixture": "linear"},
            input_value={"task": "run once"},
            idempotency_key="cancel-flow-1",
            timeout_seconds=300,
            project_id="cancel-project",
        )
        execution_id = creation.execution.id

    service = WorkflowExecutionService(
        database,
        adapter_factory=durable_adapter_factory(database),
    )

    async with database.session() as session:
        await WorkflowRuntimeRepository(session).request_cancel(
            owner, execution_id
        )

    await service.execute(owner, execution_id, worker_id="cancel-worker")

    async with database.session() as session:
        execution = await WorkflowRuntimeRepository(session).get_execution(
            owner, execution_id
        )
        assert execution.status == ExecutionStatus.CANCELLED


class FinalizingFixtureBackend(FixtureAgentBackend):
    def __init__(self, polished: str | None, *, raise_error: bool = False) -> None:
        self._polished = polished
        self._raise_error = raise_error

    async def finalize_output(self, principal, *, task: str, raw_output: str) -> str | None:
        if self._raise_error:
            raise RuntimeError("finalizer down")
        return self._polished


async def _run_linear(
    database: Database,
    backend,
    *,
    key: str,
    user_id: str,
    task: str = "run once",
):
    owner = Principal(user_id)
    now = datetime.now(UTC)
    async with database.session() as session:
        session.add(
            User(
                id=owner.user_id,
                email=f"{user_id}@example.invalid",
                username=user_id,
                password_hash="fixture",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        session.add(
            Project(
                id=f"{user_id}-project",
                user_id=owner.user_id,
                name=f"{user_id} Project",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        creation = await WorkflowRuntimeRepository(session).create_execution(
            owner,
            dsl=LINEAR_DSL,
            normalized_ir={"fixture": "linear"},
            input_value={"task": task},
            idempotency_key=key,
            timeout_seconds=300,
            project_id=f"{user_id}-project",
        )
        execution_id = creation.execution.id
    service = WorkflowExecutionService(
        database,
        agent_backend=backend,
        adapter_factory=durable_adapter_factory(database),
    )
    await service.execute(owner, execution_id, worker_id=f"{user_id}-worker")
    async with database.session() as session:
        return await WorkflowRuntimeRepository(session).get_execution(
            owner, execution_id
        )


@pytest.mark.asyncio
async def test_finalizer_polishes_final_output(
    database: Database,
) -> None:
    execution = await _run_linear(
        database,
        FinalizingFixtureBackend("任务已完成，最终结果是：OK"),
        key="finalize-ok-1",
        user_id="finalize-ok",
    )
    assert execution.status == ExecutionStatus.SUCCEEDED
    assert (execution.final_result or {}).get("text") == "任务已完成，最终结果是：OK"


@pytest.mark.asyncio
async def test_finalizer_failure_falls_back_to_raw_output(
    database: Database,
) -> None:
    execution = await _run_linear(
        database,
        FinalizingFixtureBackend(None, raise_error=True),
        key="finalize-fail-1",
        user_id="finalize-fail",
    )
    assert execution.status == ExecutionStatus.SUCCEEDED
    raw = (execution.final_result or {}).get("text")
    assert raw and "worker:" in raw


@pytest.mark.asyncio
async def test_intent_gate_completes_greeting_without_running_agents(
    database: Database,
) -> None:
    execution = await _run_linear(
        database,
        FixtureAgentBackend(),
        key="intent-gate-1",
        user_id="intent-gate",
        task="你好",
    )
    assert execution.status == ExecutionStatus.SUCCEEDED
    assert (execution.final_result or {}).get("text") == "你好！请问有什么可以帮助你的吗？"
    async with database.session() as session:
        activation_count = (
            await session.scalar(
                select(func.count())
                .select_from(WorkflowActivation)
                .where(
                    WorkflowActivation.execution_id == execution.id
                )
            )
            or 0
        )
        assert activation_count == 0


@pytest.mark.asyncio
async def test_intent_gate_allows_actionable_tasks_to_run(
    database: Database,
) -> None:
    execution = await _run_linear(
        database,
        FixtureAgentBackend(),
        key="intent-gate-2",
        user_id="intent-gate-ok",
        task="创建 hello.py 并运行",
    )
    assert execution.status == ExecutionStatus.SUCCEEDED
    async with database.session() as session:
        activation_count = (
            await session.scalar(
                select(func.count())
                .select_from(WorkflowActivation)
                .where(
                    WorkflowActivation.execution_id == execution.id
                )
            )
            or 0
        )
        assert activation_count >= 1


def test_non_task_reply_detects_greetings_only() -> None:
    assert _non_task_reply("你好") == "你好！请问有什么可以帮助你的吗？"
    assert _non_task_reply("  hi  ") is not None
    assert _non_task_reply("今天过得怎么样？随便聊聊吧") is not None
    assert _non_task_reply("创建 hello.py 并运行") is None
    assert _non_task_reply("你好，帮我写一个脚本") is None
    assert _non_task_reply("帮我看看这个项目") is None
