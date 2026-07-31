"""Real pgvector PostgreSQL migration and transaction tests."""

import asyncio
import base64
import hashlib
import json
import sqlite3
import zipfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path

import jwt
import psycopg
import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession
from testcontainers.community.postgres import PostgresContainer

from shrimpcrab.api.agent_routes import create_agent_router
from shrimpcrab.api.architecture_routes import create_architecture_router
from shrimpcrab.api.conversation_routes import create_conversation_router
from shrimpcrab.api.integration_routes import create_integration_router
from shrimpcrab.api.internal_memory_routes import create_internal_memory_router
from shrimpcrab.api.market_routes import create_market_router
from shrimpcrab.api.models import LoginRequest
from shrimpcrab.api.profile_routes import create_profile_router
from shrimpcrab.api.project_routes import create_project_router
from shrimpcrab.api.provider_routes import create_provider_router
from shrimpcrab.api.social_routes import create_social_router
from shrimpcrab.api.tea_party_routes import create_tea_party_router
from shrimpcrab.api.upload_routes import create_upload_router
from shrimpcrab.api.workflow_routes import create_workflow_router
from shrimpcrab.auth import AuthService, hash_password
from shrimpcrab.chat.runtime import ChatRuntimeRepository
from shrimpcrab.chat.service import ChatAgentJobHandler
from shrimpcrab.config import DatabaseSettings, EncryptionSettings, JwtSettings
from shrimpcrab.legacy_migration.exporter import SQLiteExporter
from shrimpcrab.legacy_migration.importer import PostgreSQLImporter
from shrimpcrab.legacy_migration.reconcile import reconcile
from shrimpcrab.persistence.control_plane import Agent, Conversation, Project, User
from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.durability_models import BackgroundJob, OutboxEvent
from shrimpcrab.persistence.jobs import (
    FailureClass,
    JobLease,
    JobRepository,
    JobStatus,
    LostLeaseError,
)
from shrimpcrab.persistence.outbox import OutboxWriter
from shrimpcrab.persistence.repositories import (
    OwnershipViolationError,
    ResourceNotFoundError,
    TenantRepository,
)
from shrimpcrab.principal import Principal
from shrimpcrab.storage.local import LocalStore
from shrimpcrab.storage.snapshots import SnapshotStore
from shrimpcrab.workflow.projection import WorkflowEventProjector
from shrimpcrab.workflow.results import NodeResultEnvelope
from shrimpcrab.workflow.runtime import (
    DuplicateInterruptResponseError,
    ExecutionStatus,
    WorkflowAccessError,
    WorkflowRuntimeRepository,
)
from shrimpcrab.workflow.service import WorkflowExecutionService

PROJECT_ROOT = Path(__file__).resolve().parents[2]
POSTGRES_IMAGE = "pgvector/pgvector:0.8.6-pg17-bookworm"


def psycopg_url(container: PostgresContainer) -> str:
    """Normalize Testcontainers' URL to the SQLAlchemy psycopg3 driver."""

    return container.get_connection_url().replace("postgresql+psycopg2://", "postgresql+psycopg://")


@pytest.mark.integration
@pytest.mark.asyncio
async def test_migrations_extensions_health_and_rollback(tmp_path: Path) -> None:
    with PostgresContainer(POSTGRES_IMAGE, driver="psycopg") as postgres:
        url = psycopg_url(postgres)
        alembic = Config(PROJECT_ROOT / "alembic.ini")
        alembic.set_main_option("sqlalchemy.url", url)
        await asyncio.to_thread(command.upgrade, alembic, "head")

        database = Database(DatabaseSettings(dsn=SecretStr(url)))
        now = datetime.now(UTC)
        owner = Principal("owner-user")
        outsider = Principal("outsider-user")
        async with database.session() as session:
            session.add_all(
                [
                    User(
                        id=owner.user_id,
                        email="owner@example.invalid",
                        username="owner",
                        password_hash="fixture",
                        created_at=now,
                        updated_at=now,
                    ),
                    User(
                        id=outsider.user_id,
                        email="outsider@example.invalid",
                        username="outsider",
                        password_hash="fixture",
                        created_at=now,
                        updated_at=now,
                    ),
                ]
            )
            await session.flush()
            repository = TenantRepository(session, Project)
            project = Project(
                id="owner-project",
                user_id=owner.user_id,
                name="Owned Project",
                created_at=now,
                updated_at=now,
            )
            await repository.add(owner, project)
            assert await repository.get(owner, project.id) is project
            assert await repository.list(owner) == [project]

            with pytest.raises(ResourceNotFoundError):
                await repository.get(outsider, project.id)
            with pytest.raises(ResourceNotFoundError):
                await repository.delete(outsider, project.id)
            with pytest.raises(OwnershipViolationError):
                await repository.add(
                    owner,
                    Project(
                        id="forged-project",
                        user_id=outsider.user_id,
                        name="Forged",
                        created_at=now,
                        updated_at=now,
                    ),
                )

            await repository.mutate(owner, project.id, lambda item: setattr(item, "notes", "safe"))
            with pytest.raises(OwnershipViolationError):
                await repository.mutate(
                    owner,
                    project.id,
                    lambda item: setattr(item, "user_id", outsider.user_id),
                )
            project.user_id = owner.user_id
            await repository.delete(owner, project.id)
            with pytest.raises(ResourceNotFoundError):
                await repository.get(owner, project.id)
        await database.dispose()
        await asyncio.to_thread(command.upgrade, alembic, "head")

        with psycopg.connect(url.replace("postgresql+psycopg://", "postgresql://")) as connection:
            schemas = {
                row[0]
                for row in connection.execute(
                    "SELECT schema_name FROM information_schema.schemata "
                    "WHERE schema_name IN ('control_plane', 'workflow_runtime', 'project_memory')"
                )
            }
            extensions = {
                row[0]
                for row in connection.execute(
                    "SELECT extname FROM pg_extension WHERE extname IN ('vector', 'pgcrypto')"
                )
            }
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = 'control_plane'"
                )
            }
            normalized_types = {
                (row[0], row[1], row[2])
                for row in connection.execute(
                    "SELECT table_name, column_name, data_type "
                    "FROM information_schema.columns "
                    "WHERE table_schema = 'control_plane' "
                    "AND (table_name, column_name) IN "
                    "(('projects', 'gantt_enabled'), ('projects', 'gantt_plan'), "
                    "('users', 'created_at'), ('providers', 'encrypted_api_key'))"
                )
            }
        assert schemas == {"control_plane", "workflow_runtime", "project_memory"}
        assert extensions == {"vector", "pgcrypto"}
        assert len(tables - {"outbox_events"}) == 19
        assert "outbox_events" in tables
        assert normalized_types == {
            ("projects", "gantt_enabled", "boolean"),
            ("projects", "gantt_plan", "jsonb"),
            ("users", "created_at", "timestamp with time zone"),
            ("providers", "encrypted_api_key", "bytea"),
        }

        with psycopg.connect(url.replace("postgresql+psycopg://", "postgresql://")) as connection:
            expected_indexes = {
                "ix_projects_owner_recent",
                "ix_conversations_owner_updated",
                "ix_messages_conversation_order",
                "ix_deliverables_execution",
                "ix_deliverables_owner_project_status",
                "ix_deliverables_object_key",
                "ix_background_jobs_available",
                "ix_background_jobs_lease_expiry",
                "ix_outbox_available_unpublished",
                "ix_workflow_execution_tenant_created",
                "ix_workflow_event_replay",
            }
            actual_indexes = {
                row[0]
                for row in connection.execute(
                    "SELECT indexname FROM pg_indexes "
                    "WHERE schemaname IN ('control_plane', 'workflow_runtime')"
                )
            }
            assert expected_indexes <= actual_indexes

            connection.execute("SET enable_seqscan = off")
            plan_cases = {
                "ix_projects_owner_recent": (
                    "SELECT * FROM control_plane.projects "
                    "WHERE user_id = 'owner-user' "
                    "ORDER BY last_opened_at, updated_at LIMIT 20"
                ),
                "ix_conversations_owner_updated": (
                    "SELECT * FROM control_plane.conversations "
                    "WHERE user_id = 'owner-user' ORDER BY updated_at LIMIT 20"
                ),
                "ix_messages_conversation_order": (
                    "SELECT * FROM control_plane.messages "
                    "WHERE conversation_id = 'conversation' "
                    "ORDER BY created_at, id LIMIT 100"
                ),
                "ix_deliverables_execution": (
                    "SELECT * FROM control_plane.deliverables "
                    "WHERE execution_id = 'execution' ORDER BY created_at"
                ),
                "ix_background_jobs_available": (
                    "SELECT * FROM workflow_runtime.background_jobs "
                    "WHERE queue = 'workflow' AND status IN ('queued', 'retry') "
                    "AND available_at <= now() LIMIT 10"
                ),
                "ix_background_jobs_lease_expiry": (
                    "SELECT * FROM workflow_runtime.background_jobs "
                    "WHERE queue = 'workflow' AND status = 'leased' "
                    "AND lease_expires_at <= now() LIMIT 10"
                ),
                "ix_outbox_available_unpublished": (
                    "SELECT * FROM control_plane.outbox_events "
                    "WHERE published_at IS NULL AND available_at <= now() LIMIT 10"
                ),
                "ix_workflow_execution_tenant_created": (
                    "SELECT * FROM workflow_runtime.workflow_executions "
                    "WHERE tenant_id = 'owner-user' ORDER BY created_at, id LIMIT 20"
                ),
                "ix_workflow_event_replay": (
                    "SELECT * FROM workflow_runtime.workflow_events "
                    "WHERE execution_id = 'execution' AND sequence > 10 "
                    "ORDER BY sequence LIMIT 100"
                ),
            }
            for index_name, query in plan_cases.items():
                plan = "\n".join(row[0] for row in connection.execute(f"EXPLAIN {query}"))
                assert index_name in plan, plan

        database = Database(DatabaseSettings(dsn=SecretStr(url)))
        outbox = OutboxWriter()
        rollback_project_id = "rollback-project"
        with pytest.raises(RuntimeError, match="rollback outbox"):
            async with database.session() as session:
                session.add(
                    Project(
                        id=rollback_project_id,
                        user_id=owner.user_id,
                        name="Rollback Project",
                        created_at=now,
                        updated_at=now,
                    )
                )
                await outbox.enqueue(
                    session,
                    owner,
                    aggregate_type="project",
                    aggregate_id=rollback_project_id,
                    topic="project.created",
                    payload={"projectId": rollback_project_id},
                    dedupe_key=f"project-created:{rollback_project_id}",
                )
                raise RuntimeError("rollback outbox")

        async with database.session() as session:
            assert (
                await session.scalar(
                    text("SELECT COUNT(*) FROM control_plane.projects WHERE id = :id"),
                    {"id": rollback_project_id},
                )
                == 0
            )
            assert (
                await session.scalar(
                    text(
                        "SELECT COUNT(*) FROM control_plane.outbox_events WHERE aggregate_id = :id"
                    ),
                    {"id": rollback_project_id},
                )
                == 0
            )

        committed_project_id = "committed-project"
        async with database.session() as session:
            session.add(
                Project(
                    id=committed_project_id,
                    user_id=owner.user_id,
                    name="Committed Project",
                    created_at=now,
                    updated_at=now,
                )
            )
            event = await outbox.enqueue(
                session,
                owner,
                aggregate_type="project",
                aggregate_id=committed_project_id,
                topic="project.created",
                payload={"projectId": committed_project_id},
                dedupe_key=f"project-created:{committed_project_id}",
            )
            assert event.tenant_id == owner.user_id
        async with database.session() as session:
            assert (
                await session.scalar(
                    text("SELECT COUNT(*) FROM control_plane.projects WHERE id = :id"),
                    {"id": committed_project_id},
                )
                == 1
            )
            session.add(
                Agent(
                    id="owner-agent",
                    user_id=owner.user_id,
                    source_version="1.0.0",
                    name="Owner Agent",
                    description="",
                    agent_key="owner-agent",
                    status="idle",
                    manifest={"platform": "codex"},
                    tags=[],
                    conversation_count=0,
                    total_messages=0,
                    created_at=now,
                    updated_at=now,
                )
            )
            assert (
                await session.scalar(
                    text(
                        "SELECT COUNT(*) FROM control_plane.outbox_events WHERE aggregate_id = :id"
                    ),
                    {"id": committed_project_id},
                )
                == 1
            )

        async with database.session() as session:
            jobs = JobRepository(session)
            for priority in (3, 2, 1):
                await jobs.enqueue(
                    owner,
                    queue="workflow",
                    kind="fixture",
                    payload={"priority": priority},
                    priority=priority,
                )

        first_session = database.session_factory()
        second_session = database.session_factory()
        try:
            await first_session.begin()
            first_repository = JobRepository(first_session)
            first_leases = await first_repository.acquire(
                queue="workflow",
                worker_id="worker-one",
                limit=2,
                lease_seconds=60,
            )
            await second_session.begin()
            second_leases = await JobRepository(second_session).acquire(
                queue="workflow",
                worker_id="worker-two",
                limit=2,
                lease_seconds=60,
            )
            await second_session.commit()
            await first_session.commit()
        finally:
            await first_session.close()
            await second_session.close()
        assert len(first_leases) == 2
        assert len(second_leases) == 1
        assert {lease.job_id for lease in first_leases}.isdisjoint(
            {lease.job_id for lease in second_leases}
        )

        async with database.session() as session:
            jobs = JobRepository(session)
            renewed = await jobs.heartbeat(first_leases[0], lease_seconds=60)
            assert renewed.expires_at > first_leases[0].expires_at
            await jobs.complete(renewed, result={"ok": True})
            with pytest.raises(LostLeaseError):
                await jobs.complete(renewed, result={"duplicate": True})
            status = await jobs.fail(
                first_leases[1],
                classification=FailureClass.RETRYABLE,
                error_code="transient",
                error_detail="fixture retry",
            )
            assert status is JobStatus.RETRY
            expired_job = await session.get(BackgroundJob, second_leases[0].job_id)
            assert expired_job is not None
            expired_job.lease_expires_at = now

        async with database.session() as session:
            jobs = JobRepository(session)
            assert await jobs.recover_expired(queue="workflow") == (1, 0)
            retry_leases = await jobs.acquire(
                queue="workflow",
                worker_id="worker-three",
                limit=2,
                lease_seconds=60,
            )
            assert len(retry_leases) == 2
            assert (
                await jobs.fail(
                    retry_leases[0],
                    classification=FailureClass.NON_RETRYABLE,
                    error_code="invalid",
                    error_detail="fixture terminal",
                )
                is JobStatus.DEAD
            )
            await jobs.complete(retry_leases[1], result={"recovered": True})

        async with database.session() as session:
            assert (
                await session.scalar(
                    text(
                        "SELECT COUNT(*) FROM workflow_runtime.background_jobs "
                        "WHERE status = 'completed'"
                    )
                )
                == 2
            )
            assert (
                await session.scalar(
                    text(
                        "SELECT COUNT(*) FROM workflow_runtime.background_jobs "
                        "WHERE status = 'dead'"
                    )
                )
                == 1
            )
            assert await session.scalar(select(OutboxEvent.id).limit(1)) is not None

        await database.ping()
        async with database.engine.begin() as connection:
            await connection.execute(
                text("CREATE TABLE control_plane.transaction_fixture (value integer)")
            )

        with pytest.raises(RuntimeError, match="force rollback"):
            async with database.session() as session:
                await session.execute(
                    text("INSERT INTO control_plane.transaction_fixture VALUES (1)")
                )
                raise RuntimeError("force rollback")

        async with database.session() as session:
            count = await session.scalar(
                text("SELECT COUNT(*) FROM control_plane.transaction_fixture")
            )
        assert count == 0

        dsl = {
            "schemaVersion": "1.0",
            "name": "Durable fixture",
            "entryNodeId": "start",
        }
        async with database.session() as session:
            runtime = WorkflowRuntimeRepository(session)
            creation = await runtime.create_execution(
                owner,
                dsl=dsl,
                normalized_ir={"nodes": ["start", "worker", "end"]},
                input_value={"task": "prove durability"},
                idempotency_key="durable-fixture",
                timeout_seconds=300,
                project_id="owner-project",
            )
            execution_id = creation.execution.id
            assert creation.created
            duplicate = await runtime.create_execution(
                owner,
                dsl=dsl,
                normalized_ir={"nodes": ["start", "worker", "end"]},
                input_value={"task": "prove durability"},
                idempotency_key="durable-fixture",
                timeout_seconds=300,
            )
            assert not duplicate.created
            assert duplicate.execution.id == execution_id
            activation = await runtime.create_activation(
                owner,
                execution_id,
                node_id="worker",
                input_value={"task": "first visit"},
            )
            attempt = await runtime.start_attempt(
                owner,
                activation.id,
                worker_id="workflow-worker",
                lease_token="fixture-lease",
            )
            await runtime.complete_attempt(
                owner,
                attempt.id,
                output={"text": "done"},
                state_delta={"worker": "done"},
                artifact_references=[
                    {"objectId": "object-1", "role": "output", "name": "result.txt"}
                ],
            )
            repeated = await runtime.create_activation(
                owner,
                execution_id,
                node_id="worker",
                input_value={"task": "loop visit"},
            )
            assert repeated.ordinal == 2
            repeated_attempt = await runtime.start_attempt(
                owner,
                repeated.id,
                worker_id="workflow-worker",
                lease_token="fixture-loop-lease",
            )
            heartbeat = await runtime.heartbeat_attempt(owner, repeated_attempt.id)
            assert heartbeat.heartbeat_at >= heartbeat.started_at
            orphaned = await runtime.mark_attempt_orphaned(
                owner,
                repeated_attempt.id,
                detail="fixture child survived cancellation",
            )
            assert orphaned.orphaned
            checkpoint = await runtime.checkpoint(
                owner,
                execution_id,
                adk_events=[{"eventId": "adk-1", "output": "done"}],
            )
            assert checkpoint.state == {"worker": "done"}
            interrupt = await runtime.create_interrupt(
                owner,
                execution_id,
                interrupt_key="approval",
                node_id="worker",
                prompt="Approve?",
                response_schema={"required": ["approved"]},
            )
            await runtime.respond_interrupt(
                owner,
                interrupt.id,
                response={"approved": True},
            )
            pending_messages = await runtime.consume_pending_messages(
                owner,
                execution_id,
            )
            assert len(pending_messages) == 1
            assert pending_messages[0].consumed_at is not None
            with pytest.raises(DuplicateInterruptResponseError):
                await runtime.respond_interrupt(
                    owner,
                    interrupt.id,
                    response={"approved": True},
                )
            with pytest.raises(WorkflowAccessError):
                await runtime.get_execution(outsider, execution_id)
            events = await runtime.replay_events(
                owner,
                execution_id,
                after_sequence=0,
            )
            assert [event.sequence for event in events] == list(range(1, len(events) + 1))
            projected = await WorkflowEventProjector(session).project(owner, events[-1])
            assert projected.execution_id == execution_id
            assert projected.event.sequence == events[-1].sequence
            assert projected.workflow_name == "Durable fixture"
            reconstructed = await runtime.reconstruct(owner, execution_id)
            assert reconstructed.checkpoint_sequence == checkpoint.sequence
            assert reconstructed.state["worker"] == "done"
            assert reconstructed.adk_events[0]["eventId"] == "adk-1"
            assert reconstructed.tail_events
            await runtime.request_cancel(owner, execution_id)
            finished = await runtime.finish_execution(
                owner,
                execution_id,
                status=ExecutionStatus.CANCELLED,
            )
            assert finished.status == ExecutionStatus.CANCELLED

        for fixture_name in (
            "linear",
            "parallel",
            "conditional",
            "cyclic",
            "handoff",
            "fallback",
        ):
            fixture_path = (
                PROJECT_ROOT.parent
                / "migration"
                / "python-adk2"
                / "contracts"
                / "workflow-dsl"
                / "valid"
                / f"{fixture_name}.json"
            )
            fixture_dsl = json.loads(fixture_path.read_text(encoding="utf-8"))
            async with database.session() as session:
                creation = await WorkflowRuntimeRepository(session).create_execution(
                    owner,
                    dsl=fixture_dsl,
                    normalized_ir={"fixture": fixture_name},
                    input_value={"task": f"execute {fixture_name} fixture"},
                    idempotency_key=f"vertical-{fixture_name}",
                    timeout_seconds=300,
                    project_id="owner-project",
                )
                vertical_execution_id = creation.execution.id
            await WorkflowExecutionService(database).execute(
                owner,
                vertical_execution_id,
                worker_id="vertical-worker",
            )
            async with database.session() as session:
                completed = await WorkflowRuntimeRepository(session).get_execution(
                    owner,
                    vertical_execution_id,
                )
                assert completed.status == ExecutionStatus.SUCCEEDED
                assert completed.final_result is not None
                assert (
                    await session.scalar(
                        text(
                            "SELECT COUNT(*) FROM workflow_runtime.workflow_events "
                            "WHERE execution_id = :execution_id"
                        ),
                        {"execution_id": vertical_execution_id},
                    )
                    or 0
                ) > 2

        jwt_settings = JwtSettings()
        token = jwt.encode(
            {
                "userId": owner.user_id,
                "email": "owner@example.com",
                "exp": int(datetime.now(UTC).timestamp()) + 300,
            },
            jwt_settings.secret.get_secret_value(),
            algorithm="HS256",
        )

        async def api_session() -> AsyncIterator[AsyncSession]:
            async with database.session() as session:
                yield session

        api = FastAPI()
        integration_artifacts = LocalStore(tmp_path / "integration-objects")
        api.include_router(
            create_workflow_router(
                api_session,
                jwt_settings=jwt_settings,
            )
        )
        api.include_router(
            create_agent_router(
                api_session,
                jwt_settings=jwt_settings,
                artifacts=integration_artifacts,
            )
        )
        api.include_router(
            create_architecture_router(api_session, jwt_settings=jwt_settings)
        )
        api.include_router(create_tea_party_router(api_session, jwt_settings=jwt_settings))
        api.include_router(
            create_provider_router(
                api_session,
                jwt_settings=jwt_settings,
                encryption_settings=EncryptionSettings(),
            )
        )
        api.include_router(
            create_project_router(
                api_session,
                jwt_settings=jwt_settings,
                artifacts=integration_artifacts,
            )
        )
        api.include_router(
            create_conversation_router(
                api_session,
                jwt_settings=jwt_settings,
            )
        )
        api.include_router(create_market_router(api_session, jwt_settings=jwt_settings))
        api.include_router(create_social_router(api_session, jwt_settings=jwt_settings))
        api.include_router(
            create_upload_router(
                api_session,
                jwt_settings=jwt_settings,
                artifacts=integration_artifacts,
                max_upload_bytes=2 * 1024 * 1024,
            )
        )
        api.include_router(
            create_integration_router(
                api_session,
                jwt_settings=jwt_settings,
                encryption_settings=EncryptionSettings(),
            )
        )
        memory_service_token = SecretStr("integration-memory-service-token")
        api.include_router(
            create_internal_memory_router(
                api_session,
                service_token=memory_service_token,
            )
        )
        api.include_router(create_profile_router(PROJECT_ROOT.parent))
        headers = {"Authorization": f"Bearer {token}"}
        async with AsyncClient(
            transport=ASGITransport(app=api),
            base_url="http://test",
        ) as client:
            generated = await client.post(
                "/api/workflows/generate-dsl",
                headers=headers,
                json={
                    "prompt": "research then review",
                    "availableAgents": [
                        {"id": "researcher", "name": "Researcher"},
                        {"id": "reviewer", "name": "Reviewer"},
                    ],
                },
            )
            assert generated.status_code == 200
            generated_dsl = generated.json()["workflowDsl"]
            started = await client.post(
                "/api/workflows/execute",
                headers={**headers, "Idempotency-Key": "http-vertical"},
                json={
                    "workflowDsl": generated_dsl,
                    "task": "run HTTP vertical slice",
                    "projectId": "owner-project",
                    "dryRun": True,
                },
            )
            assert started.status_code == 202
            http_execution_id = started.json()["execution"]["id"]
            listed = await client.get(
                "/api/workflows/executions?projectId=owner-project",
                headers=headers,
            )
            assert http_execution_id in {item["id"] for item in listed.json()["executions"]}
            fetched = await client.get(
                f"/api/workflows/executions/{http_execution_id}",
                headers=headers,
            )
            assert fetched.status_code == 200
            cancelled = await client.post(
                f"/api/workflows/executions/{http_execution_id}/cancel",
                headers=headers,
            )
            assert cancelled.json()["execution"]["status"] == "running"
            missing = await client.get(
                "/api/workflows/executions/missing",
                headers=headers,
            )
            assert missing.status_code == 404
            invalid = await client.post(
                "/api/workflows/execute",
                headers=headers,
                json={"workflowDsl": {}, "task": "invalid"},
            )
            assert invalid.status_code == 400

            created_conversation = await client.post(
                "/api/conversations",
                headers=headers,
                json={
                    "agentInstanceId": "owner-agent",
                    "projectId": committed_project_id,
                    "title": "Durable chat",
                },
            )
            assert created_conversation.status_code == 201
            conversation_id = created_conversation.json()["conversation"]["id"]
            saved_message = await client.post(
                f"/api/conversations/{conversation_id}/messages",
                headers=headers,
                json={
                    "role": "user",
                    "content": "hello",
                    "metadata": {"source": "integration"},
                },
            )
            assert saved_message.status_code == 201
            exported = await client.get(
                f"/api/conversations/{conversation_id}/export",
                headers=headers,
            )
            assert exported.json()["messages"][0]["content"] == "hello"
            outsider_token = jwt.encode(
                {
                    "userId": outsider.user_id,
                    "email": "outsider@example.com",
                    "exp": int(datetime.now(UTC).timestamp()) + 300,
                },
                jwt_settings.secret.get_secret_value(),
                algorithm="HS256",
            )
            denied = await client.get(
                f"/api/conversations/{conversation_id}/messages",
                headers={"Authorization": f"Bearer {outsider_token}"},
            )
            assert denied.status_code == 404

            provider_response = await client.post(
                "/api/providers",
                headers=headers,
                json={
                    "name": "Fixture Provider",
                    "type": "codex",
                    "apiKey": "never-return-this-secret",
                    "models": ["fixture-model"],
                },
            )
            assert provider_response.status_code == 200
            provider = provider_response.json()["provider"]
            assert provider["apiKey"] == "••••••••"
            assert "never-return" not in provider_response.text

            cave_response = await client.post(
                "/api/agents/caves",
                headers=headers,
                json={"name": "Fixture Cave", "color": "#123456"},
            )
            cave_id = cave_response.json()["cave"]["id"]
            agent_response = await client.post(
                "/api/agents",
                headers=headers,
                json={
                    "name": "API Agent",
                    "manifest": {"platform": "codex"},
                    "tags": ["test"],
                },
            )
            api_agent_id = agent_response.json()["agent"]["id"]
            configured = await client.patch(
                f"/api/agents/{api_agent_id}/config",
                headers=headers,
                json={
                    "providerId": provider["id"],
                    "model": "fixture-model",
                },
            )
            assert configured.json()["agent"]["providerId"] == provider["id"]
            moved = await client.post(
                f"/api/agents/{api_agent_id}/move",
                headers=headers,
                json={"caveId": cave_id},
            )
            assert moved.json() == {"success": True}
            avatar = await client.post(
                f"/api/agents/{api_agent_id}/avatar",
                headers=headers,
                files={"avatar": ("avatar.png", b"\x89PNG-fixture", "image/png")},
            )
            assert avatar.status_code == 200
            avatar_content = await client.get(
                f"/api/agents/{api_agent_id}/avatar/content",
                headers=headers,
            )
            assert avatar_content.content == b"\x89PNG-fixture"
            chat_asset = await client.post(
                f"/api/agents/{api_agent_id}/chat-assets",
                headers=headers,
                files={"image": ("photo.png", b"\x89PNG-chat", "image/png")},
            )
            assert chat_asset.status_code == 201
            preview = await client.get(chat_asset.json()["asset"]["previewUrl"])
            assert preview.content == b"\x89PNG-chat"
            skill = await client.post(
                f"/api/agents/{api_agent_id}/skills",
                headers=headers,
                data={"name": "Reviewer"},
                files={"skill": ("SKILL.md", b"# Review carefully", "text/markdown")},
            )
            assert skill.status_code == 201
            assert skill.json()["skill"]["name"] == "Reviewer"
            unsafe_skill_bytes = BytesIO()
            with zipfile.ZipFile(unsafe_skill_bytes, "w") as archive:
                archive.writestr("../escape.md", "# unsafe")
            unsafe_skill = await client.post(
                f"/api/agents/{api_agent_id}/skills",
                headers=headers,
                files={
                    "skill": (
                        "unsafe.zip",
                        unsafe_skill_bytes.getvalue(),
                        "application/zip",
                    )
                },
            )
            assert unsafe_skill.status_code == 400

            architecture = await client.post(
                "/api/architectures",
                headers=headers,
                json={
                    "name": "Fixture Team",
                    "orchestratorAgentId": api_agent_id,
                    "members": [
                        {
                            "agentId": api_agent_id,
                            "role": "orchestrator",
                            "sortOrder": 0,
                        }
                    ],
                },
            )
            assert architecture.status_code == 201
            team_id = architecture.json()["architecture"]["id"]
            assert architecture.json()["architecture"]["members"][0]["agentId"] == api_agent_id
            assert architecture.json()["architecture"]["agents"][0] == {
                "id": api_agent_id,
                "name": "API Agent",
                "role": "orchestrator",
                "status": "standby",
                "isManager": True,
                "linkedLobsterId": api_agent_id,
            }
            second_architecture = await client.post(
                "/api/architectures",
                headers=headers,
                json={
                    "name": "Second Fixture Team",
                    "members": [{"agentId": api_agent_id, "role": "worker"}],
                },
            )
            assert second_architecture.status_code == 201
            architecture_selects: list[str] = []

            def capture_architecture_selects(
                _connection: object,
                _cursor: object,
                statement: str,
                _parameters: object,
                _context: object,
                _executemany: bool,
            ) -> None:
                if statement.lstrip().upper().startswith("SELECT"):
                    architecture_selects.append(statement)

            sqlalchemy_event.listen(
                database.engine.sync_engine,
                "before_cursor_execute",
                capture_architecture_selects,
            )
            try:
                listed_architectures = await client.get(
                    "/api/architectures",
                    headers=headers,
                )
            finally:
                sqlalchemy_event.remove(
                    database.engine.sync_engine,
                    "before_cursor_execute",
                    capture_architecture_selects,
                )
            assert listed_architectures.status_code == 200
            assert len(listed_architectures.json()["architectures"]) == 2
            assert len(architecture_selects) == 3
            tea_turn = await client.post(
                "/api/agents/tea-party/turn",
                headers=headers,
                json={"agentId": api_agent_id, "prompt": "讨论架构"},
            )
            assert tea_turn.status_code == 200
            assert tea_turn.json()["agent"]["id"] == api_agent_id
            tea_session = await client.post(
                "/api/agents/tea-party/sessions/fixture-session/messages",
                headers=headers,
                json={
                    "sessionName": "Fixture Tea Party",
                    "userMessage": {
                        "id": "user-message",
                        "senderId": owner.user_id,
                        "senderName": "我",
                        "content": "开始讨论",
                    },
                    "members": [{"id": api_agent_id, "name": "API Agent"}],
                    "messages": [],
                    "whiteboardNotes": [],
                },
            )
            assert tea_session.status_code == 200
            assert tea_session.json()["round"] == 1
            restored_tea_session = await client.get(
                "/api/agents/tea-party/sessions/fixture-session",
                headers=headers,
            )
            assert restored_tea_session.json()["messages"][-1]["senderId"] == api_agent_id
            stopped_tea_session = await client.post(
                "/api/agents/tea-party/sessions/fixture-session/stop",
                headers=headers,
            )
            assert stopped_tea_session.json()["active"] is False
            assert stopped_tea_session.json()["stopRequested"] is True

            published = await client.post(
                "/api/market/publish",
                headers=headers,
                json={
                    "agentInstanceId": api_agent_id,
                    "name": "Published Fixture",
                    "tags": ["test"],
                    "visibility": "public",
                },
            )
            assert published.status_code == 200
            market_id = published.json()["marketAgentId"]
            market_detail = await client.get(f"/api/market/{market_id}")
            assert market_detail.json()["agent"]["name"] == "Published Fixture"
            downloaded = await client.post(
                f"/api/market/{market_id}/download",
                headers={"Authorization": f"Bearer {outsider_token}"},
            )
            assert downloaded.status_code == 200
            duplicate_download = await client.post(
                f"/api/market/{market_id}/download",
                headers={"Authorization": f"Bearer {outsider_token}"},
            )
            assert duplicate_download.json()["duplicate"] is True

            post = await client.post(
                "/api/social/posts",
                headers=headers,
                json={
                    "content": "durable social fixture",
                    "authorId": api_agent_id,
                    "authorType": "agent",
                },
            )
            assert post.status_code == 201
            post_id = post.json()["post"]["id"]
            comment = await client.post(
                f"/api/social/posts/{post_id}/comments",
                headers=headers,
                json={
                    "content": "comment",
                    "authorId": api_agent_id,
                    "authorType": "agent",
                },
            )
            assert comment.status_code == 201
            liked = await client.post(
                "/api/social/like",
                headers=headers,
                json={"targetType": "post", "targetId": post_id},
            )
            assert liked.json() == {"liked": True, "likeCount": 1}
            followed = await client.post(
                "/api/social/follow",
                headers=headers,
                json={"followingType": "agent", "followingId": api_agent_id},
            )
            assert followed.json() == {"following": True}

            feishu = await client.post(
                f"/api/integrations/feishu/config/team/{team_id}",
                headers=headers,
                json={
                    "appId": "fixture-app",
                    "appSecret": "must-remain-encrypted",
                    "verificationToken": "callback-token",
                },
            )
            assert feishu.status_code == 200
            config = await client.get(
                f"/api/integrations/feishu/config/team/{team_id}",
                headers=headers,
            )
            assert config.json()["config"]["appSecretMasked"] == "••••••••"
            assert "must-remain-encrypted" not in config.text
            challenge = await client.post(
                f"/api/integrations/feishu/team/{team_id}/callback-token",
                json={"challenge": "verified"},
            )
            assert challenge.json() == {"challenge": "verified"}
            bad_callback = await client.post(
                f"/api/integrations/feishu/team/{team_id}/wrong-token",
                json={"event": {}},
            )
            assert bad_callback.status_code == 401

            imported = await client.post(
                "/api/upload",
                headers=headers,
                json={
                    "name": "Imported Fixture",
                    "uploadType": "folder",
                    "agentType": "codex",
                    "files": [
                        {
                            "path": "fixture/manifest.json",
                            "content": base64.b64encode(
                                b'{"version":"2.0.0","capabilities":["chat"]}'
                            ).decode(),
                        },
                        {
                            "path": "fixture/README.md",
                            "content": base64.b64encode(b"safe import").decode(),
                        },
                    ],
                },
            )
            assert imported.status_code == 200
            assert imported.json()["fileCount"] == 2
            unsafe_import = await client.post(
                "/api/upload",
                headers=headers,
                json={
                    "name": "Unsafe",
                    "uploadType": "folder",
                    "files": [{"path": "../escape", "content": "eA=="}],
                },
            )
            assert unsafe_import.status_code == 400
            default_profile = await client.get("/api/profile/default/codex")
            assert default_profile.headers["content-type"].startswith("image/svg+xml")

            project_response = await client.post(
                "/api/projects",
                headers=headers,
                json={"name": "API Project"},
            )
            assert project_response.status_code == 201
            api_project_id = project_response.json()["project"]["id"]
            snapshot_id = await SnapshotStore(
                integration_artifacts
            ).create_snapshot(
                owner,
                {
                    "README.md": b"hello",
                    "src/main.py": b"print('ok')",
                },
            )
            async with database.session() as session:
                project = await session.get(Project, api_project_id)
                assert project is not None
                project.workspace_snapshot_id = snapshot_id
            tree = await client.get(
                f"/api/projects/{api_project_id}/files",
                headers=headers,
            )
            assert len(tree.json()["tree"]) == 2
            content = await client.get(
                f"/api/projects/{api_project_id}/files/content?path=README.md",
                headers=headers,
            )
            assert content.json()["file"]["content"] == "hello"
            renamed = await client.patch(
                f"/api/projects/{api_project_id}/files",
                headers=headers,
                json={"path": "README.md", "name": "README-renamed.md"},
            )
            assert renamed.json()["file"]["path"] == "README-renamed.md"
            outsider_headers = {"Authorization": f"Bearer {outsider_token}"}
            for protected_path in (
                f"/api/agents/{api_agent_id}",
                f"/api/providers/{provider['id']}",
                f"/api/projects/{api_project_id}",
                f"/api/architectures/{team_id}",
                f"/api/integrations/feishu/config/team/{team_id}",
                f"/api/workflows/executions/{http_execution_id}",
            ):
                denied_resource = await client.get(
                    protected_path,
                    headers=outsider_headers,
                )
                assert denied_resource.status_code == 404
                assert api_agent_id not in denied_resource.text
            malformed_jwt = await client.get(
                "/api/agents",
                headers={"Authorization": "Bearer malformed.jwt"},
            )
            assert malformed_jwt.status_code == 401
            archived_project = await client.delete(
                f"/api/projects/{api_project_id}",
                headers=headers,
            )
            assert archived_project.json() == {"success": True}

        async with database.session() as session:
            conversation = await session.get(
                Conversation,
                conversation_id,
            )
            assert conversation is not None
            chat = await ChatRuntimeRepository(session).start(owner, conversation)
            saved, chat_job_id = await ChatRuntimeRepository(session).submit_message(
                owner,
                chat.id,
                content="durable invocation",
            )
            assert saved.content == "durable invocation"
            assert chat_job_id
            events = await ChatRuntimeRepository(session).replay(owner, chat.id)
            assert [event.sequence for event in events] == [1, 2]

        class ChatBackend:
            async def invoke(self, invocation) -> NodeResultEnvelope:
                assert invocation.state["__principalUserId"] == owner.user_id
                return NodeResultEnvelope(text=f"reply: {invocation.input_value}")

        await ChatAgentJobHandler(database, ChatBackend())(
            JobLease(
                chat_job_id,
                "fixture",
                1,
                datetime.now(UTC),
            )
        )
        async with database.session() as session:
            events = await ChatRuntimeRepository(session).replay(owner, chat.id)
            assert [event.type for event in events[-2:]] == [
                "agent.output",
                "invocation.completed",
            ]
            stopped = await ChatRuntimeRepository(session).stop(owner, chat.id)
            assert stopped.status == "stopped"

        async with AsyncClient(
            transport=ASGITransport(app=api),
            base_url="http://test",
        ) as client:
            source_path = (
                "/internal/v1/workflow-executions/"
                f"{vertical_execution_id}/memory-sources/result"
            )
            unauthorized_source = await client.get(source_path)
            assert unauthorized_source.status_code == 401
            source = await client.get(
                source_path,
                headers={
                    "Authorization": "Bearer "
                    f"{memory_service_token.get_secret_value()}"
                },
            )
            assert source.status_code == 200
            source_content = source.json()["content"]
            assert source.json()["contentHash"] == (
                f"sha256:{hashlib.sha256(source_content.encode()).hexdigest()}"
            )

        legacy_path = tmp_path / "legacy-import.db"
        migrated_hash = hash_password(SecretStr("migrated-password"))
        with sqlite3.connect(legacy_path) as legacy:
            legacy.execute(
                "CREATE TABLE users ("
                "id TEXT PRIMARY KEY, email TEXT, username TEXT, "
                "passwordHash TEXT, createdAt TEXT, updatedAt TEXT)"
            )
            legacy.execute(
                "INSERT INTO users VALUES (?, ?, ?, ?, ?, ?)",
                (
                    "migrated-user",
                    "migrated@example.com",
                    "migrated",
                    migrated_hash,
                    "2026-01-01T00:00:00Z",
                    "2026-01-01T00:00:00Z",
                ),
            )
        legacy_export = SQLiteExporter().export(legacy_path)
        async with database.session() as session:
            first_import = await PostgreSQLImporter(session).import_export(
                legacy_export
            )
            second_import = await PostgreSQLImporter(session).import_export(
                legacy_export
            )
            assert first_import.accepted and second_import.accepted
            report = await reconcile(session, legacy_export)
            assert report.matched
            auth = await AuthService(
                session,
                jwt_settings=jwt_settings,
            ).login(
                LoginRequest(
                    email="migrated@example.com",
                    password="migrated-password",
                )
            )
            assert auth.user.id == "migrated-user"

        for index, injected_stage in enumerate(
            ("execution.persisted", "execution.job-published", "event.persisted")
        ):

            def fail_transition(stage: str, target: str = injected_stage) -> None:
                if stage == target:
                    raise RuntimeError(f"injected transition failure: {target}")

            with pytest.raises(RuntimeError, match="injected transition failure"):
                async with database.session() as session:
                    await WorkflowRuntimeRepository(
                        session,
                        fault_hook=fail_transition,
                    ).create_execution(
                        owner,
                        dsl=dsl,
                        normalized_ir={"nodes": []},
                        input_value={},
                        idempotency_key=f"must-rollback-{index}",
                        timeout_seconds=300,
                    )
        async with database.session() as session:
            assert (
                await session.scalar(
                    text(
                        "SELECT COUNT(*) FROM workflow_runtime.workflow_executions "
                        "WHERE idempotency_key LIKE 'must-rollback-%'"
                    )
                )
                == 0
            )
        async with database.engine.begin() as connection:
            await connection.execute(text("DROP TABLE control_plane.transaction_fixture"))
        await database.dispose()

        await asyncio.to_thread(command.downgrade, alembic, "0001_platform_schemas")
        with psycopg.connect(url.replace("postgresql+psycopg://", "postgresql://")) as connection:
            table_count = connection.execute(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_schema = 'control_plane'"
            ).fetchone()
        assert table_count == (0,)
        await asyncio.to_thread(command.upgrade, alembic, "head")
