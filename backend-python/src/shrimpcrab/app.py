"""ASGI application factories for ShrimpCrab process roles."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.agents.backend import ProcessAgentBackend
from shrimpcrab.api.agent_routes import create_agent_router, create_skills_router
from shrimpcrab.api.architecture_routes import create_architecture_router
from shrimpcrab.api.auth_routes import create_auth_router
from shrimpcrab.api.conversation_routes import create_conversation_router
from shrimpcrab.api.errors import RequestBodyLimitMiddleware, install_error_handlers
from shrimpcrab.api.integration_routes import create_integration_router
from shrimpcrab.api.internal_memory_routes import create_internal_memory_router
from shrimpcrab.api.market_routes import create_market_router
from shrimpcrab.api.profile_routes import create_profile_router
from shrimpcrab.api.project_routes import create_project_router
from shrimpcrab.api.provider_routes import create_provider_router
from shrimpcrab.api.social_routes import create_social_router
from shrimpcrab.api.tea_party_routes import create_tea_party_router
from shrimpcrab.api.upload_routes import create_upload_router
from shrimpcrab.api.workflow_routes import create_workflow_router
from shrimpcrab.api.workflow_socket import create_workflow_socket_router
from shrimpcrab.config import Settings, load_settings
from shrimpcrab.integrations.feishu_gateway import FeishuGatewayService
from shrimpcrab.memory.bridge import MemoryWorkerService
from shrimpcrab.memory.config import Settings as ProjectMemorySettings
from shrimpcrab.memory.gateway import DurableMemoryJobPublisher, MemoryGateway
from shrimpcrab.memory.mem0_client import Mem0Client
from shrimpcrab.memory.shared import LazyMemoryRetrieval, settings_from_backend
from shrimpcrab.observability import CorrelationIdMiddleware
from shrimpcrab.persistence.database import Database
from shrimpcrab.platform_metrics import install_platform_metrics
from shrimpcrab.runtime import DependencyProbe, Role, RoleRuntime
from shrimpcrab.storage import LocalStore, S3Store
from shrimpcrab.workflow.worker_service import WorkflowWorkerService


def create_role_app(
    role: Role,
    *,
    settings: Settings | None = None,
    runtime: RoleRuntime | None = None,
) -> FastAPI:
    """Create a role ASGI app with consistent lifecycle and health semantics."""

    resolved_settings = settings or load_settings()
    database = (
        Database(resolved_settings.database)
        if role in {Role.WEB, Role.WORKFLOW_WORKER, Role.MEMORY_WORKER}
        else None
    )
    start_background_workers = runtime is None
    resolved_runtime = runtime or RoleRuntime(
        role,
        probes=((DependencyProbe("postgresql", database.ping),) if database is not None else ()),
        shutdown_timeout_seconds=(
            resolved_settings.web.graceful_shutdown_seconds
            if role is Role.WEB
            else resolved_settings.worker.shutdown_grace_seconds
        ),
    )
    if resolved_runtime.role is not role:
        raise ValueError("runtime role does not match application role")
    artifacts = (
        S3Store.from_settings(resolved_settings.storage)
        if resolved_settings.storage.backend.value == "s3"
        else LocalStore(resolved_settings.storage.local_root)
    )
    use_mem0 = resolved_settings.memory.provider == "mem0"
    lazy_memory = (
        LazyMemoryRetrieval(resolved_settings) if database is not None and not use_mem0 else None
    )
    mem0_client = (
        Mem0Client(
            resolved_settings.memory.mem0_base_url,
            resolved_settings.memory.mem0_api_key.get_secret_value(),
            mode=resolved_settings.memory.mem0_mode,
            timeout_seconds=resolved_settings.memory.mem0_timeout_seconds,
        )
        if database is not None and use_mem0
        else None
    )
    memory_project_settings = settings_from_backend(resolved_settings, ProjectMemorySettings())
    selector_budget = (
        memory_project_settings.selector_timeout_seconds + 1.0
        if memory_project_settings.selector_enabled
        else 0.0
    )
    memory_gateway = (
        MemoryGateway(
            lazy_memory,
            DurableMemoryJobPublisher(database),
            enabled=resolved_settings.memory.enabled,
            retrieval_timeout_seconds=(
                max(
                    resolved_settings.memory.retrieval_timeout_ms / 1000,
                    selector_budget,
                )
            ),
            enqueue_timeout_seconds=resolved_settings.memory.enqueue_timeout_ms / 1000,
            retrieval_limit=resolved_settings.memory.retrieval_limit,
            fail_open=resolved_settings.memory.fail_open_on_retrieval_error,
            mem0=mem0_client,
            app_prefix=resolved_settings.memory.mem0_app_prefix,
        )
        if database is not None and (lazy_memory is not None or mem0_client is not None)
        else None
    )
    workflow_worker = (
        WorkflowWorkerService(
            database,
            agent_backend=ProcessAgentBackend(
                database,
                artifacts,
                runtime_settings=resolved_settings.agent_runtime,
                encryption_settings=resolved_settings.encryption,
            ),
            memory_gateway=memory_gateway,
            artifacts=artifacts,
            lease_seconds=resolved_settings.worker.lease_seconds,
            heartbeat_seconds=resolved_settings.worker.heartbeat_seconds,
            poll_interval_seconds=resolved_settings.worker.poll_interval_seconds,
            encryption_settings=resolved_settings.encryption,
        )
        if role is Role.WORKFLOW_WORKER and database is not None
        else None
    )
    feishu_gateway = (
        FeishuGatewayService(
            database,
            encryption_settings=resolved_settings.encryption,
            feishu_settings=resolved_settings.feishu,
        )
        if role is Role.WORKFLOW_WORKER and database is not None
        else None
    )
    memory_worker = (
        MemoryWorkerService(database, resolved_settings)
        if role is Role.MEMORY_WORKER and database is not None
        else None
    )

    async def session_dependency() -> AsyncIterator[AsyncSession]:
        if database is None:
            raise RuntimeError("database sessions are only available to the web role")
        async with database.session() as session:
            yield session

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await resolved_runtime.startup()
        worker_task: asyncio.Task[None] | None = None
        gateway_task: asyncio.Task[None] | None = None
        if workflow_worker is not None and start_background_workers:
            await workflow_worker.recover_expired()
            worker_task = asyncio.create_task(workflow_worker.run())
            if feishu_gateway is not None:
                gateway_task = asyncio.create_task(feishu_gateway.run())
        if memory_worker is not None and start_background_workers:
            await memory_worker.start()
            worker_task = asyncio.create_task(memory_worker.run())
        try:
            yield
        finally:
            if workflow_worker is not None:
                workflow_worker.stop()
            if feishu_gateway is not None:
                feishu_gateway.stop()
            if memory_worker is not None:
                memory_worker.stop()
            if worker_task is not None:
                worker_task.cancel()
                with suppress(asyncio.CancelledError):
                    await worker_task
            if gateway_task is not None:
                gateway_task.cancel()
                with suppress(asyncio.CancelledError):
                    await gateway_task
            if feishu_gateway is not None:
                await feishu_gateway.close()
            await resolved_runtime.shutdown()
            if database is not None:
                await database.dispose()
            if lazy_memory is not None:
                lazy_memory.close()
            if mem0_client is not None:
                await mem0_client.close()
            if memory_worker is not None:
                memory_worker.close()

    app = FastAPI(
        title=f"ShrimpCrab {role.value}",
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/docs" if role is Role.WEB else None,
        redoc_url=None,
    )
    app.state.settings = resolved_settings
    app.state.runtime = resolved_runtime
    app.state.database = database
    app.state.feishu_gateway = feishu_gateway
    app.add_middleware(CorrelationIdMiddleware)
    install_platform_metrics(app, database=database, role=role.value)
    if role is Role.WEB:
        app.add_middleware(
            RequestBodyLimitMiddleware,
            max_bytes=resolved_settings.limits.request_body_bytes,
            path_limits={
                "/api/projects/import/folder": resolved_settings.limits.upload_bytes,
            },
        )
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(resolved_settings.cors.allowed_origins),
            allow_credentials=resolved_settings.cors.allow_credentials,
            allow_methods=list(resolved_settings.cors.allowed_methods),
            allow_headers=list(resolved_settings.cors.allowed_headers),
        )
        install_error_handlers(app)
        app.include_router(
            create_auth_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
            )
        )
        app.include_router(
            create_agent_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
                artifacts=artifacts,
                max_upload_bytes=resolved_settings.limits.upload_bytes,
            )
        )
        app.include_router(
            create_skills_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
                artifacts=artifacts,
                max_upload_bytes=resolved_settings.limits.upload_bytes,
            )
        )
        app.include_router(
            create_tea_party_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
            )
        )
        app.include_router(
            create_architecture_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
            )
        )
        app.include_router(
            create_workflow_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
            )
        )
        app.include_router(
            create_conversation_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
            )
        )
        app.include_router(
            create_provider_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
                encryption_settings=resolved_settings.encryption,
            )
        )
        app.include_router(
            create_project_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
                artifacts=artifacts,
                memory_gateway=memory_gateway,
                max_upload_bytes=resolved_settings.limits.upload_bytes,
                max_import_entries=resolved_settings.limits.project_import_entries,
                import_timeout_seconds=resolved_settings.limits.project_import_timeout_seconds,
            )
        )
        app.include_router(
            create_market_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
            )
        )
        app.include_router(
            create_social_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
            )
        )
        app.include_router(
            create_upload_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
                artifacts=artifacts,
                max_upload_bytes=resolved_settings.limits.upload_bytes,
            )
        )
        app.include_router(
            create_integration_router(
                session_dependency,
                jwt_settings=resolved_settings.jwt,
                encryption_settings=resolved_settings.encryption,
                database=database,
            )
        )
        app.include_router(create_profile_router(Path(__file__).resolve().parents[2]))
        app.include_router(
            create_internal_memory_router(
                session_dependency,
                service_token=resolved_settings.memory.service_token,
            )
        )
        if database is not None:
            app.include_router(
                create_workflow_socket_router(
                    database,
                    jwt_settings=resolved_settings.jwt,
                )
            )

    @app.get("/health/live", tags=["health"])
    async def liveness() -> JSONResponse:
        status_code = 200 if resolved_runtime.live else 503
        return JSONResponse(
            status_code=status_code,
            content={
                "status": "ok" if resolved_runtime.live else "failed",
                "role": role.value,
                "state": resolved_runtime.state.value,
            },
        )

    if role is Role.WEB:

        @app.get("/health", tags=["health"])
        async def legacy_health() -> dict[str, object]:
            """Preserve the legacy health contract used by existing clients."""

            return {
                "status": "ok",
                "timestamp": datetime.now(UTC).isoformat(),
                "wsPort": resolved_settings.web.websocket_port,
            }

    @app.get("/health/ready", tags=["health"])
    async def readiness() -> JSONResponse:
        ready, statuses = await resolved_runtime.readiness()
        return JSONResponse(
            status_code=200 if ready else 503,
            content={
                "status": "ready" if ready else "not-ready",
                "role": role.value,
                "state": resolved_runtime.state.value,
                "dependencies": [
                    {
                        "name": item.name,
                        "healthy": item.healthy,
                        "critical": item.critical,
                        "latencyMs": item.latency_ms,
                        "errorType": item.error_type,
                    }
                    for item in statuses
                ],
            },
        )

    @app.get("/health/dependencies", tags=["health"])
    async def dependencies() -> JSONResponse:
        statuses = await resolved_runtime.dependency_statuses()
        healthy = all(item.healthy or not item.critical for item in statuses)
        return JSONResponse(
            status_code=200 if healthy else 503,
            content={
                "status": "ok" if healthy else "degraded",
                "role": role.value,
                "dependencies": [
                    {
                        "name": item.name,
                        "healthy": item.healthy,
                        "critical": item.critical,
                        "latencyMs": item.latency_ms,
                        "errorType": item.error_type,
                    }
                    for item in statuses
                ],
            },
        )

    if role is Role.WORKFLOW_WORKER:

        @app.get("/health/feishu", tags=["health"])
        async def feishu_health() -> dict[str, object]:
            if feishu_gateway is None:
                return {"enabled": False, "connections": []}
            return await feishu_gateway.snapshot()

    return app


def create_web_app() -> FastAPI:
    """Create the public HTTP and WebSocket role."""

    return create_role_app(Role.WEB)


def create_workflow_worker_app() -> FastAPI:
    """Create the workflow worker's health/admin ASGI app."""

    return create_role_app(Role.WORKFLOW_WORKER)


def create_memory_worker_app() -> FastAPI:
    """Create the memory worker's health/admin ASGI app."""

    return create_role_app(Role.MEMORY_WORKER)
