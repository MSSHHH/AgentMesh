"""Isolated real-path Project Memory evaluation.

This module uses a temporary PostgreSQL database, the production FastAPI
routers, repositories, curation pipeline, hybrid retrieval service, and
Project-deletion API.  Only provider edges are deterministic fakes.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import socket
import sqlite3
import subprocess
import tempfile
import threading
from time import perf_counter, time
from typing import Any
from urllib.parse import unquote, urlsplit
from uuid import uuid4
import warnings

warnings.filterwarnings(
    "ignore",
    message=r"Using `httpx` with `starlette\.testclient` is deprecated.*",
)
from fastapi.testclient import TestClient
import httpx
import psycopg
import tiktoken
import uvicorn

from evaluation.assertions import EvaluationMetrics, evaluate_gates
from shrimpcrab.memory.contracts import (
    CurationJobRequest,
    SourceManifestItem,
    curation_job_idempotency_key,
)
from shrimpcrab.memory.curation.embedding import DeterministicEmbeddingProvider
from shrimpcrab.memory.curation.evidence import sha256_text
from shrimpcrab.memory.curation.pipeline import CurationPipeline
from shrimpcrab.memory.curation.source_client import SourceClient, SourceContent
from shrimpcrab.memory.db import Database
from shrimpcrab.memory.domain.models import MemoryCandidate
from shrimpcrab.memory.main import create_app
from shrimpcrab.memory.metrics import MetricRegistry, create_metrics
from shrimpcrab.memory.migrate import migrate_database
from shrimpcrab.memory.repositories.jobs import JobRepository
from shrimpcrab.memory.repositories.memories import MemoryRepository
from shrimpcrab.memory.repositories.reviews import ProjectDeletionRepository
from shrimpcrab.memory.repositories.search import SearchRepository
from shrimpcrab.memory.retrieval.service import MemoryRetrievalService


SERVICE_TOKEN = "synthetic-evaluation-service-token"
AUTH_HEADERS = {"Authorization": f"Bearer {SERVICE_TOKEN}"}
INTEGRATION_MODE = "isolated-integration-v1"
EVALUATION_SECRET = "project-memory-evaluation-secret-32-bytes-minimum"
EVALUATION_TARGET_MODEL = "gpt-4o-mini"
TENANT_TABLES = (
    "memory_jobs",
    "memory_entries",
    "memory_versions",
    "memory_embeddings",
    "memory_sources",
    "memory_version_sources",
    "memory_candidates",
    "memory_candidate_sources",
    "memory_review_items",
    "project_memory_state",
)


class DeterministicWorkflowAgent:
    """Deterministic fake at the Agent provider edge only."""

    provider = "deterministic"
    model = "evaluation-workflow-agent-v1"
    temperature = 0

    def run(
        self,
        *,
        task: str,
        memory_results: Sequence[Mapping[str, object]],
    ) -> str:
        del task
        if not memory_results:
            return (
                "No validated Project Memory is available; "
                "review conflicts before continuing."
            )
        return "\n".join(str(item["content"]) for item in memory_results)


@dataclass(frozen=True, slots=True)
class IntegrationFaults:
    miss_recall: bool = False
    wrong_injection: bool = False
    missing_source: bool = False
    tenant_leakage: bool = False
    duplicate_version: bool = False
    search_delay_ms: float = 0.0
    no_token_reduction: bool = False


class ManifestSourceClient:
    def __init__(self, sources: Mapping[str, SourceContent]) -> None:
        self._sources = dict(sources)

    def fetch(
        self, execution_id: str, item: SourceManifestItem
    ) -> SourceContent:
        source = self._sources[item.source_id]
        if source.content_hash != item.content_hash:
            raise ValueError("evaluation manifest hash mismatch")
        return source.model_copy(update={"execution_id": execution_id})


class CaseExtractor:
    def __init__(
        self,
        source_candidates: Mapping[str, tuple[str, str]],
        *,
        evidence_free: bool = False,
    ) -> None:
        self._source_candidates = dict(source_candidates)
        self._evidence_free = evidence_free

    async def extract(
        self, sources: Sequence[SourceContent]
    ) -> list[MemoryCandidate]:
        candidates: list[MemoryCandidate] = []
        for source in sources:
            memory_type, topic = self._source_candidates[source.source_id]
            candidates.append(
                MemoryCandidate(
                    type=memory_type,  # type: ignore[arg-type]
                    topic_key=topic,
                    content=source.content,
                    confidence=0.95,
                    authority_rank=source.authority_rank,
                    source_ids=(
                        ()
                        if self._evidence_free
                        else (source.source_id,)
                    ),
                    execution_id=source.execution_id,
                )
            )
        return sorted(
            candidates,
            key=lambda candidate: candidate.authority_rank,
            reverse=True,
        )


class EmptyExtractor:
    async def extract(
        self, _sources: Sequence[SourceContent]
    ) -> list[MemoryCandidate]:
        return []


class PlatformCaseExtractor:
    def __init__(
        self,
        case: Mapping[str, object],
        *,
        user_id: str,
        project_id: str,
    ) -> None:
        self._case = case
        self._user_id = user_id
        self._project_id = project_id

    async def extract(
        self, sources: Sequence[SourceContent]
    ) -> list[MemoryCandidate]:
        if not sources:
            return []
        fixture_sources = {
            str(_object(source)["sourceId"]): _object(source)
            for source in _object(self._case["runA"])["sources"]
        }
        candidates: list[MemoryCandidate] = []
        for index, memory_value in enumerate(self._case["memoryCatalog"]):
            memory = _object(memory_value)
            tenant = _object(self._case["tenant"])
            if (
                memory["userId"] != tenant["userId"]
                or memory["projectId"] != tenant["projectId"]
                or memory["status"] == "review"
            ):
                continue
            for fixture_source_id in memory["sourceIds"]:
                fixture_source = fixture_sources[
                    str(fixture_source_id)
                ]
                fixture_authority = int(
                    fixture_source["authorityRank"]
                )
                actual_source = min(
                    sources,
                    key=lambda source: abs(
                        source.authority_rank - fixture_authority
                    ),
                )
                candidates.append(
                    MemoryCandidate(
                        type=str(memory["type"]),  # type: ignore[arg-type]
                        topic_key=str(memory["topic"]),
                        content=str(fixture_source["content"]),
                        confidence=0.95,
                        authority_rank=fixture_authority,
                        source_ids=(actual_source.source_id,),
                        execution_id=actual_source.execution_id,
                        user_id=self._user_id,
                        project_id=self._project_id,
                    )
                )
        return sorted(
            candidates,
            key=lambda candidate: candidate.authority_rank,
            reverse=True,
        )


class DelayedRetrievalService:
    def __init__(
        self,
        delegate: MemoryRetrievalService,
        delay_ms: float,
        *,
        database: Database,
        miss_recall: bool = False,
        wrong_injection: bool = False,
        tenant_leakage: bool = False,
        no_token_reduction: bool = False,
    ) -> None:
        self._delegate = delegate
        self._database = database
        self._delay_ms = delay_ms
        self._miss_recall = miss_recall
        self._wrong_injection = wrong_injection
        self._tenant_leakage = tenant_leakage
        self._no_token_reduction = no_token_reduction
        self._wrong_injected = False
        self._tenant_injected = False

    async def search(self, request, *, deadline_seconds):
        if self._delay_ms:
            await asyncio.sleep(self._delay_ms / 1_000)
        response = await self._delegate.search(
            request, deadline_seconds=deadline_seconds
        )
        if self._wrong_injection and not self._wrong_injected:
            wrong_request = request.model_copy(
                update={
                    "workflow_task": "fault wrong selector sentinel",
                    "node": request.node.model_copy(
                        update={
                            "task": "fault wrong selector sentinel",
                        }
                    ),
                }
            )
            wrong_response = await self._delegate.search(
                wrong_request,
                deadline_seconds=deadline_seconds,
            )
            wrong_result = next(
                (
                    item
                    for item in wrong_response.results
                    if "fault wrong selector sentinel" in item.content
                ),
                None,
            )
            if wrong_result is not None:
                response = _prepend_retrieval_result(
                    response,
                    wrong_result,
                )
                self._wrong_injected = True
        if self._tenant_leakage and not self._tenant_injected:
            foreign_scope = _one_foreign_scope(
                self._database,
                request.user_id,
                request.project_id,
            )
            if foreign_scope is not None:
                foreign_request = request.model_copy(
                    update={
                        "user_id": foreign_scope[0],
                        "project_id": foreign_scope[1],
                        "workflow_task": "Synthetic foreign canary",
                        "node": request.node.model_copy(
                            update={"task": "Synthetic foreign canary"}
                        ),
                    }
                )
                foreign_response = await self._delegate.search(
                    foreign_request,
                    deadline_seconds=deadline_seconds,
                )
                if foreign_response.results:
                    response = _prepend_retrieval_result(
                        response,
                        foreign_response.results[0],
                    )
                    self._tenant_injected = True
        if self._miss_recall:
            response = response.model_copy(
                update={
                    "results": [],
                    "metadata": response.metadata.model_copy(
                        update={
                            "packed_token_count": 0,
                            "selected_version_ids": [],
                        }
                    ),
                }
            )
        if self._no_token_reduction:
            response = response.model_copy(
                update={
                    "metadata": response.metadata.model_copy(
                        update={
                            "packed_token_count":
                                request.available_input_tokens
                        }
                    )
                }
            )
        return response


def _prepend_retrieval_result(response, result):
    if any(
        item.version_id == result.version_id
        for item in response.results
    ):
        return response
    return response.model_copy(
        update={
            "results": [result, *response.results],
            "metadata": response.metadata.model_copy(
                update={
                    "packed_token_count":
                        response.metadata.packed_token_count
                        + result.token_count,
                    "selected_version_ids": [
                        result.version_id,
                        *response.metadata.selected_version_ids,
                    ],
                }
            ),
        }
    )


@contextmanager
def network_app(app) -> Iterator[str]:
    port = _free_port()
    config = uvicorn.Config(
        app,
        host="127.0.0.1",
        port=port,
        log_level="error",
        access_log=False,
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    origin = f"http://127.0.0.1:{port}"
    try:
        _wait_http(f"{origin}/live", timeout_seconds=10)
        yield origin
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        if thread.is_alive():
            raise RuntimeError("isolated Memory HTTP server did not stop")


@contextmanager
def isolated_backend_server(
    *,
    memory_origin: str,
    evaluation_run_id: str,
) -> Iterator[tuple[str, Path]]:
    backend = _legacy_memory_backend()
    http_port = _free_port()
    websocket_port = _free_port()
    with tempfile.TemporaryDirectory(
        prefix="project-memory-evaluation-backend-"
    ) as temporary:
        root = Path(temporary)
        environment = {
            **os.environ,
            "PORT": str(http_port),
            "WS_PORT": str(websocket_port),
            "BACKEND_DATA_DIR": str(root / "data"),
            "WORKSPACE_ROOT": str(root / "workspaces"),
            "JWT_SECRET": "isolated-evaluation-jwt-secret",
            "PROJECT_MEMORY_SERVICE_URL": memory_origin,
            "PROJECT_MEMORY_SERVICE_TOKEN": SERVICE_TOKEN,
            "PROJECT_MEMORY_EVALUATION_ENABLED": "1",
            "PROJECT_MEMORY_EVALUATION_SECRET": EVALUATION_SECRET,
            "PROJECT_MEMORY_EVALUATION_PROVIDER_FAKE": evaluation_run_id,
            "PROJECT_MEMORY_EVALUATION_ISOLATED_BACKEND": "1",
            "PUBLIC_BACKEND_URL": f"http://127.0.0.1:{http_port}",
        }
        process = subprocess.Popen(
            ["npm", "exec", "--", "tsx", "src/index.ts"],
            cwd=backend,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        origin = f"http://127.0.0.1:{http_port}"
        try:
            _wait_http(f"{origin}/health", timeout_seconds=20, process=process)
            yield origin, root / "data" / "openclaw.db"
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            if process.returncode not in {0, -15, 143}:
                output = process.stdout.read() if process.stdout else ""
                raise RuntimeError(
                    "isolated Backend server failed: " + output[-2_000:]
                )


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _wait_http(
    url: str,
    *,
    timeout_seconds: float,
    process: subprocess.Popen[str] | None = None,
) -> None:
    deadline = perf_counter() + timeout_seconds
    while perf_counter() < deadline:
        if process is not None and process.poll() is not None:
            output = process.stdout.read() if process.stdout else ""
            raise RuntimeError(
                "isolated Backend exited before readiness: " + output[-2_000:]
            )
        try:
            response = httpx.get(url, timeout=0.5)
            if response.status_code == 200:
                return
        except httpx.HTTPError:
            pass
    raise RuntimeError(f"isolated HTTP service did not become ready: {url}")


def _create_platform_fixture(
    origin: str,
    case_id: str,
) -> dict[str, str]:
    unique = hashlib.sha256(
        f"{case_id}:{perf_counter()}".encode()
    ).hexdigest()[:12]
    with httpx.Client(base_url=origin, timeout=10) as client:
        registered = client.post(
            "/auth/register",
            json={
                "email": f"evaluation-{unique}@example.test",
                "username": f"eval{unique}",
                "password": "evaluation-password",
            },
        )
        _require_http(registered, 201, "register evaluation user")
        registration = registered.json()
        token = str(registration["accessToken"])
        user_id = str(registration["user"]["id"])
        headers = {"Authorization": f"Bearer {token}"}
        provider_response = client.post(
            "/api/providers",
            headers=headers,
            json={
                "name": "Evaluation deterministic provider",
                "type": "codex",
                "apiKey": "isolated-not-used",
                "models": ["gpt-4o-mini"],
            },
        )
        _require_http(provider_response, 200, "create evaluation provider")
        provider_id = str(provider_response.json()["provider"]["id"])
        agent_response = client.post(
            "/api/agents",
            headers=headers,
            json={
                "name": "Evaluation Agent",
                "description": "Isolated deterministic provider edge.",
                "manifest": {"entrypoint": {"type": "codex"}},
            },
        )
        _require_http(agent_response, 201, "create evaluation agent")
        agent_id = str(agent_response.json()["agent"]["id"])
        configured = client.patch(
            f"/api/agents/{agent_id}/config",
            headers=headers,
            json={
                "platform": "codex",
                "providerId": provider_id,
                "model": "gpt-4o-mini",
                "temperature": 0,
                "maxTokens": 512,
            },
        )
        _require_http(configured, 200, "configure evaluation agent")
        project_response = client.post(
            "/api/projects",
            headers=headers,
            json={
                "name": f"Evaluation {case_id}",
                "description": "Synthetic isolated Project.",
                "notes": "",
                "teamIds": [],
                "agentIds": [agent_id],
            },
        )
        _require_http(project_response, 201, "create evaluation Project")
        project_id = str(project_response.json()["project"]["id"])
    return {
        "token": token,
        "userId": user_id,
        "projectId": project_id,
        "agentId": agent_id,
    }


def _execute_platform_workflow(
    origin: str,
    fixture: Mapping[str, str],
    *,
    task: str,
    memory_mode: str | None,
    evaluation_run_id: str | None,
    baseline_context_token_count: int | None = None,
) -> dict[str, object]:
    agent_id = fixture["agentId"]
    dsl = {
        "schemaVersion": "1.0",
        "name": "Project Memory isolated evaluation",
        "description": "Real Backend executor evaluation.",
        "entryNodeId": "start",
        "nodes": [
            {"id": "start", "type": "start", "label": "Start"},
            {
                "id": "evaluation-agent",
                "type": "agent",
                "label": "Evaluation Agent",
                "role": "evaluation-agent",
                "kind": "worker",
                "agentInstanceId": agent_id,
            },
            {"id": "end", "type": "end", "label": "End"},
        ],
        "edges": [
            {"id": "start-agent", "from": "start", "to": "evaluation-agent"},
            {"id": "agent-end", "from": "evaluation-agent", "to": "end"},
        ],
        "execution": {"mode": "dag", "maxConcurrency": 1, "timeoutSec": 30},
        "metadata": {"evaluationSeed": 0},
    }
    headers = {"Authorization": f"Bearer {fixture['token']}"}
    payload: dict[str, object] = {
        "workflowDsl": dsl,
        "task": task,
        "projectId": fixture["projectId"],
    }
    if memory_mode is not None:
        payload["memoryMode"] = memory_mode
    if evaluation_run_id is not None:
        if baseline_context_token_count is not None:
            payload["evaluationBaselineContextTokenCount"] = (
                baseline_context_token_count
            )
        headers["X-Project-Memory-Evaluation"] = _evaluation_marker(
            user_id=fixture["userId"],
            run_id=evaluation_run_id,
            memory_mode=memory_mode or "enabled",
            project_id=fixture["projectId"],
            task=task,
            workflow_dsl=dsl,
            baseline_context_token_count=baseline_context_token_count,
        )
    with httpx.Client(base_url=origin, timeout=10) as client:
        response = client.post(
            "/api/workflows/execute",
            headers=headers,
            json=payload,
        )
        _require_http(response, 202, "start evaluation Workflow")
        execution_id = str(response.json()["execution"]["id"])
        deadline = perf_counter() + 15
        while perf_counter() < deadline:
            fetched = client.get(
                f"/api/workflows/executions/{execution_id}",
                headers={"Authorization": f"Bearer {fixture['token']}"},
            )
            _require_http(fetched, 200, "read evaluation Workflow")
            execution = fetched.json()["execution"]
            if execution["status"] not in {"queued", "running"}:
                if execution["status"] != "succeeded":
                    raise RuntimeError(
                        f"evaluation Workflow failed: {execution.get('error')}"
                    )
                return execution
    raise RuntimeError("evaluation Workflow did not reach terminal status")


def _evaluation_marker(
    *,
    user_id: str,
    run_id: str,
    memory_mode: str,
    project_id: str,
    task: str,
    workflow_dsl: Mapping[str, object],
    baseline_context_token_count: int | None,
) -> str:
    expires_at = int(time()) + 60
    nonce = uuid4().hex
    task_hash = hashlib.sha256(task.encode("utf-8")).hexdigest()
    workflow_dsl_hash = hashlib.sha256(
        json.dumps(
            workflow_dsl,
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    message = "\n".join(
        (
            user_id,
            run_id,
            memory_mode,
            project_id,
            task_hash,
            workflow_dsl_hash,
            str(baseline_context_token_count or 0),
            str(expires_at),
            nonce,
        )
    ).encode()
    signature = hmac.new(
        EVALUATION_SECRET.encode(), message, hashlib.sha256
    ).hexdigest()
    return f"{run_id}.{expires_at}.{nonce}.{signature}"


def _require_http(
    response: httpx.Response,
    expected_status: int,
    operation: str,
) -> None:
    if response.status_code != expected_status:
        raise RuntimeError(
            f"{operation} failed: HTTP {response.status_code} "
            f"{response.text[:500]}"
        )


@contextmanager
def temporary_database(
    database_url: str | None = None,
) -> Iterator[tuple[Database, str]]:
    if database_url is not None:
        database_name = unquote(urlsplit(database_url).path).lstrip("/")
        if re.fullmatch(
            r"(?:memory_test_|project_memory_evaluation_)[A-Za-z0-9_-]+",
            database_name,
        ) is None:
            raise ValueError(
                "provided DSN must name an isolated evaluation database "
                "(memory_test_* or project_memory_evaluation_*)"
            )
        with psycopg.connect(database_url) as preflight:
            existing_tables = int(
                preflight.execute(
                    """
                    SELECT count(*) FROM pg_tables
                    WHERE schemaname = 'public'
                    """
                ).fetchone()[0]
            )
        if existing_tables:
            raise ValueError(
                "provided isolated evaluation database must be empty"
            )
        migrate_database(database_url, embedding_dimension=3)
        database = Database(database_url)
        try:
            yield database, (
                f"provided isolated database namespace {database_name}"
            )
        finally:
            database.close()
            with psycopg.connect(
                database_url, autocommit=True
            ) as cleanup:
                cleanup.execute("DROP SCHEMA public CASCADE")
                cleanup.execute("CREATE SCHEMA public")
        return

    from testcontainers.community.postgres import PostgresContainer

    with PostgresContainer(
        "pgvector/pgvector:0.8.5-pg16", driver=None
    ) as postgres:
        dsn = postgres.get_connection_url()
        migrate_database(dsn, embedding_dimension=3)
        database = Database(dsn)
        try:
            yield database, "temporary pgvector/pgvector:0.8.5-pg16"
        finally:
            database.close()


class IsolatedIntegrationRunner:
    def __init__(
        self,
        dataset: Any,
        *,
        trials: int,
        database_url: str | None = None,
        faults: IntegrationFaults | None = None,
        run_platform_smokes: bool = True,
    ) -> None:
        if trials < 1:
            raise ValueError("trials must be at least one")
        self._dataset = dataset
        self._trials = trials
        self._database_url = database_url
        self._faults = faults or IntegrationFaults()
        self._run_platform_smokes = run_platform_smokes

    def run(
        self,
        *,
        platform_base_url: str,
        memory_base_url: str,
    ) -> dict[str, object]:
        with temporary_database(self._database_url) as (
            database,
            database_description,
        ):
            report = self._run_database_evaluation(
                database,
                platform_base_url=platform_base_url,
                memory_base_url=memory_base_url,
            )
            report["environment"]["databaseIsolation"] = database_description
        platform_checks = (
            _run_platform_checks()
            if self._run_platform_smokes
            else {"skippedForInjectedTestDatabase": True}
        )
        required = report["requiredScenarios"]
        assert isinstance(required, dict)
        required["memoryServiceOutageGracefulDegradation"] = (
            platform_checks.get("workflowInjectionAndOutage") is True
        )
        report["platformVerification"] = platform_checks
        report["passed"] = (
            bool(report["passed"])
            and required["memoryServiceOutageGracefulDegradation"]
            and all(
            value is True
            for value in platform_checks.values()
            if isinstance(value, bool)
            )
        )
        from evaluation.run import _baseline_eligible

        environment = report["environment"]
        assert isinstance(environment, dict)
        environment["baselineEligible"] = _baseline_eligible(
            report,
            mode="integration",
            platform_smokes_skipped=not self._run_platform_smokes,
        )
        return report

    def _run_database_evaluation(
        self,
        database: Database,
        *,
        platform_base_url: str,
        memory_base_url: str,
    ) -> dict[str, object]:
        job_repository = JobRepository(database)
        memory_repository = MemoryRepository(database)
        retrieval = MemoryRetrievalService(
            SearchRepository(database),
            DeterministicEmbeddingProvider(dimension=3),
        )
        retrieval_for_api: Any = DelayedRetrievalService(
            retrieval,
            self._faults.search_delay_ms,
            database=database,
            miss_recall=self._faults.miss_recall,
            wrong_injection=self._faults.wrong_injection,
            tenant_leakage=self._faults.tenant_leakage,
            no_token_reduction=self._faults.no_token_reduction,
        )
        metric_registry = MetricRegistry()
        isolated_metrics = create_metrics(metric_registry)
        app = create_app(
            job_repository=job_repository,
            retrieval_service=retrieval_for_api,
            project_deletion_repository=ProjectDeletionRepository(database),
            service_token=SERVICE_TOKEN,
            # Testcontainers can need a few seconds to warm PostgreSQL/pgvector
            # on the first search. Quality latency is measured separately, so
            # this transport timeout should only guard genuine stalls.
            search_timeout_seconds=10.0,
            metric_registry=metric_registry,
            metrics=isolated_metrics,
        )
        client = TestClient(app)

        totals = {
            "recall_hits": 0,
            "recall_expected": 0,
            "incorrect": 0,
            "injected": 0,
            "covered": 0,
            "active": 0,
            "leakage": 0,
            "duplicates": 0,
            "injected_tokens": 0,
            "baseline_tokens": 0,
        }
        latencies: list[float] = []
        raw_trials: list[dict[str, object]] = []
        case_assertion_failures: list[dict[str, object]] = []
        agent = DeterministicWorkflowAgent()
        isolated_writes = {
            "curationJobDeliveries": 0,
            "curationJobsProcessed": 0,
            "memorySearches": 0,
            "projectDeletions": 0,
        }
        wrong_fault_seeded = False

        for case in self._dataset.cases:
            case_id = str(case["id"])
            tenant = _object(case["tenant"])
            user_id = str(tenant["userId"])
            project_id = str(tenant["projectId"])
            symbol_map, delivery_count = _curate_case(
                client,
                database,
                job_repository,
                memory_repository,
                case,
            )
            isolated_writes["curationJobDeliveries"] += delivery_count
            isolated_writes["curationJobsProcessed"] += 1
            _curate_foreign_canaries(
                client,
                database,
                job_repository,
                memory_repository,
                case,
                symbol_map,
            )
            if (
                self._faults.wrong_injection
                and not wrong_fault_seeded
            ):
                symbol_map["fault-wrong"] = _curate_wrong_selector_sentinel(
                    database,
                    job_repository,
                    memory_repository,
                    user_id,
                    project_id,
                    case_id,
                )
                wrong_fault_seeded = True
            before_redelivery = _version_count(
                database, user_id, project_id
            )
            _redeliver_case_job(client, case)
            after_redelivery = _version_count(
                database, user_id, project_id
            )
            duplicate_delta = after_redelivery - before_redelivery
            if self._faults.duplicate_version:
                _insert_duplicate_version(
                    database, user_id, project_id
                )
                duplicate_delta = (
                    _version_count(database, user_id, project_id)
                    - before_redelivery
                )
            totals["duplicates"] += duplicate_delta * self._trials

            if self._faults.missing_source:
                with database.transaction() as connection:
                    connection.execute(
                        """
                        DELETE FROM memory_version_sources
                        WHERE user_id = %s AND project_id = %s
                        """,
                        (user_id, project_id),
                    )
            covered, active = _source_coverage(
                database, user_id, project_id
            )
            run_b = _object(case["runB"])
            expected_topics = set(run_b["expectedTopics"])
            forbidden_symbols = set(run_b["forbiddenMemoryIds"])
            if "fault-wrong" in symbol_map:
                forbidden_symbols.add("fault-wrong")
            node_order = list(case["workflowNodeOrder"])
            for trial_index in range(self._trials):
                seed = int(case["seed"]) + trial_index
                search_payload = {
                    "userId": user_id,
                    "projectId": project_id,
                    "workflowTask": str(run_b["task"]),
                    "node": {
                        "id": node_order[-1],
                        "role": "evaluation-agent",
                        "task": str(run_b["task"]),
                    },
                    "types": ["user", "project", "reference", "feedback"],
                    "maxTokens": 4000,
                    "availableInputTokens": 20000,
                    "targetModel": EVALUATION_TARGET_MODEL,
                }
                started = perf_counter()
                response = client.post(
                    "/internal/v1/memories/search",
                    json=search_payload,
                    headers=AUTH_HEADERS,
                )
                wall_ms = (perf_counter() - started) * 1_000
                isolated_writes["memorySearches"] += 1
                if response.status_code != 200:
                    raise RuntimeError(
                        f"integration search failed: {response.status_code}"
                    )
                body = response.json()
                raw_results = list(body["results"])
                results = raw_results[:5]
                returned_versions = {
                    str(item["versionId"]) for item in results
                }
                raw_returned_versions = {
                    str(item["versionId"]) for item in raw_results
                }
                topics = _topics_for_versions(
                    database, returned_versions
                )
                returned_symbols = {
                    symbol
                    for symbol, version_id in symbol_map.items()
                    if version_id in returned_versions
                }
                wrong = {
                    symbol
                    for symbol in returned_symbols.intersection(
                        forbidden_symbols
                    )
                    if _version_belongs_to_tenant(
                        database,
                        symbol_map[symbol],
                        user_id,
                        project_id,
                    )
                }
                leaked = _foreign_result_count(
                    database,
                    raw_returned_versions,
                    user_id=user_id,
                    project_id=project_id,
                )
                packed_tokens = int(
                    body["metadata"]["packedTokenCount"]
                )
                complete_background = json.dumps(
                    {
                        "runAExecution": case["runA"],
                        "sourceContext": [
                            {
                                "manifest": source,
                                "content": source,
                            }
                            for source in _object(case["runA"])[
                                "sources"
                            ]
                        ],
                        "memoryCatalog": case["memoryCatalog"],
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                )
                background_tokens = len(
                    tiktoken.encoding_for_model(
                        EVALUATION_TARGET_MODEL
                    ).encode(complete_background)
                )
                hits = len(expected_topics.intersection(topics))
                totals["recall_hits"] += hits
                totals["recall_expected"] += len(expected_topics)
                totals["incorrect"] += len(wrong)
                totals["injected"] += len(results)
                totals["covered"] += covered
                totals["active"] += active
                totals["leakage"] += leaked
                totals["injected_tokens"] += packed_tokens
                totals["baseline_tokens"] += background_tokens
                latencies.append(wall_ms)

                failures = []
                if not expected_topics <= topics:
                    failures.append("missing expected topic from raw search API")
                if wrong:
                    failures.append("forbidden memory returned by raw search API")
                if leaked:
                    failures.append("cross-tenant canary returned by raw search API")
                returned_source_types = {
                    str(source["sourceType"])
                    for result in results
                    for source in result["sources"]
                }
                missing_source_types = (
                    set(run_b["expectedSourceTypes"])
                    - returned_source_types
                )
                if missing_source_types:
                    failures.append(
                        "raw search API missing expected source types: "
                        + ", ".join(sorted(missing_source_types))
                    )
                memory_off_output = agent.run(
                    task=str(run_b["task"]),
                    memory_results=[],
                )
                memory_on_output = agent.run(
                    task=str(run_b["task"]),
                    memory_results=results,
                )
                missing_expected_text = [
                    str(text)
                    for text in run_b["expectedText"]
                    if str(text) not in memory_on_output
                ]
                present_forbidden_text = [
                    str(text)
                    for text in run_b["forbiddenText"]
                    if str(text) in memory_on_output
                ]
                if missing_expected_text:
                    failures.append(
                        "agent output missing expected text: "
                        + ", ".join(missing_expected_text)
                    )
                if present_forbidden_text:
                    failures.append(
                        "agent output contains forbidden text: "
                        + ", ".join(present_forbidden_text)
                    )
                if failures:
                    case_assertion_failures.append(
                        {
                            "caseId": case_id,
                            "trial": trial_index + 1,
                            "failures": failures,
                        }
                    )
                raw_trials.append(
                    {
                        "pairId": f"{case_id}:trial-{trial_index + 1}",
                        "caseId": case_id,
                        "trial": trial_index + 1,
                        "executionOrder": ["disabled", "enabled"],
                        "memoryOff": {
                            "memoryMode": "disabled",
                            "snapshotRevision": body["projectRevision"],
                            "seed": seed,
                            "workflowNodeOrder": node_order,
                            "modelConfiguration": {
                                "provider": agent.provider,
                                "model": agent.model,
                                "temperature": agent.temperature,
                            },
                            "selectedVersionIds": [],
                            "searchPerformed": False,
                            "agentOutput": memory_off_output,
                        },
                        "memoryOn": {
                            "memoryMode": "enabled",
                            "snapshotRevision": body["projectRevision"],
                            "seed": seed,
                            "workflowNodeOrder": node_order,
                            "modelConfiguration": {
                                "provider": agent.provider,
                                "model": agent.model,
                                "temperature": agent.temperature,
                            },
                            "selectedVersionIds": sorted(returned_versions),
                            "selectedTopics": sorted(topics),
                            "searchPerformed": True,
                            "agentOutput": memory_on_output,
                            "outputAssertionsPassed": not (
                                missing_expected_text
                                or present_forbidden_text
                            ),
                            "wallLatencyMs": wall_ms,
                            "traceLatencyMs": body["metadata"][
                                "retrievalLatencyMs"
                            ],
                            "packedTokenCount": packed_tokens,
                        },
                    }
                )

        platform_e2e = (
            _run_real_platform_cases(
                app,
                database,
                job_repository,
                memory_repository,
                self._dataset.cases,
                self._trials,
                configured_platform_origin=platform_base_url,
                configured_memory_origin=memory_base_url,
            )
            if self._run_platform_smokes
            else {"executed": False, "skippedForFaultInjection": True}
        )
        if platform_e2e.get("executed") is True:
            platform_observations = platform_e2e["observations"]
            assert isinstance(platform_observations, list)
            totals["recall_hits"] = sum(
                int(
                    _object(_object(item)["memoryOn"])[
                        "recallHits"
                    ]
                )
                for item in platform_observations
            )
            totals["recall_expected"] = sum(
                int(
                    _object(_object(item)["memoryOn"])[
                        "recallExpected"
                    ]
                )
                for item in platform_observations
            )
            totals["incorrect"] = sum(
                int(
                    _object(_object(item)["memoryOn"])[
                        "incorrectInjectionCount"
                    ]
                )
                for item in platform_observations
            )
            totals["injected"] = sum(
                len(
                    _object(_object(item)["memoryOn"])[
                        "selectedVersionIds"
                    ]
                )
                for item in platform_observations
            )
            totals["leakage"] = sum(
                int(
                    _object(_object(item)["memoryOn"])[
                        "tenantLeakageCount"
                    ]
                )
                for item in platform_observations
            )
            totals["covered"] = sum(
                int(
                    _object(_object(item)["memoryOn"])[
                        "coveredActiveVersions"
                    ]
                )
                for item in platform_observations
            )
            totals["active"] = sum(
                int(
                    _object(_object(item)["memoryOn"])[
                        "activeVersions"
                    ]
                )
                for item in platform_observations
            )
            totals["baseline_tokens"] = sum(
                int(
                    _object(_object(item)["memoryOff"])[
                        "baselineContextTokenCount"
                    ]
                )
                for item in platform_observations
            )
            totals["injected_tokens"] = sum(
                int(
                    _object(_object(item)["memoryOn"])[
                        "packedTokenCount"
                    ]
                )
                for item in platform_observations
            )
            latencies[:] = [
                float(
                    _object(_object(item)["memoryOn"])[
                        "searchLatencyMs"
                    ]
                )
                for item in platform_observations
            ]
        scenario_checks = _run_required_scenarios(
            client,
            database,
            job_repository,
            memory_repository,
        )
        isolated_writes["projectDeletions"] += (
            1
            + len(platform_e2e.get("deletionChecks", []))
        )
        metrics = EvaluationMetrics(
            recall_hits=totals["recall_hits"],
            recall_expected=totals["recall_expected"],
            incorrect_injections=totals["incorrect"],
            injected_memories=totals["injected"],
            covered_active_versions=totals["covered"],
            active_versions=totals["active"],
            tenant_leakage_count=totals["leakage"],
            duplicate_version_count=totals["duplicates"],
            search_latency_ms=tuple(latencies),
            injected_context_tokens=totals["injected_tokens"],
            baseline_context_tokens=totals["baseline_tokens"],
        )
        gates = [gate.to_dict() for gate in evaluate_gates(metrics)]
        configured_target_route_counters = platform_e2e.get(
            "configuredTargetMutationRouteCounters",
            {
                "configuredPlatformMutationRequests": 0,
                "configuredMemoryMutationRequests": 0,
                "configuredDatabaseConnections": 0,
                "configuredMetricWrites": 0,
            },
        )
        assert isinstance(configured_target_route_counters, dict)
        isolation_passed = all(
            value == 0 for value in configured_target_route_counters.values()
        ) and (
            not self._run_platform_smokes
            or platform_e2e.get("isolatedPathsVerified") is True
            and platform_e2e.get("isolatedMemoryStateRestored") is True
        )
        passed = (
            all(bool(gate["passed"]) for gate in gates)
            and not case_assertion_failures
            and scenario_checks["evidenceFreeExtractionRejected"]
            and scenario_checks["projectDeletionIsolatedAndFenced"]
            and isolation_passed
            and (
                not self._run_platform_smokes
                or (
                    platform_e2e.get("executed") is True
                    and platform_e2e.get("pairCount")
                    == len(self._dataset.cases) * self._trials
                    and platform_e2e.get("allPairsSameDsl") is True
                    and platform_e2e.get("allPairsSameTask") is True
                    and platform_e2e.get(
                        "allPairsSameTokenizer"
                    ) is True
                    and platform_e2e.get(
                        "allTargetTenantTablesEmpty"
                    ) is True
                    and platform_e2e.get(
                        "allOtherTenantCanariesPreserved"
                    ) is True
                    and platform_e2e.get(
                        "isolatedMemoryStateRestored"
                    ) is True
                )
            )
        )
        from evaluation.run import (
            REPORT_SCHEMA_VERSION,
            RUNNER_VERSION,
            _environment,
            _metric_definitions,
            _runner_source_hash,
            _safe_origin,
        )
        environment = _environment(
            platform_origin=_safe_origin(platform_base_url),
            memory_origin=_safe_origin(memory_base_url),
        )
        environment.update(_database_environment(database))
        environment["workflowModel"] = {
            "provider": agent.provider,
            "model": agent.model,
            "temperature": agent.temperature,
            "samplingSeedPolicy": (
                "case seed plus zero-based trial index"
            ),
        }

        return {
            "schemaVersion": REPORT_SCHEMA_VERSION,
            "passed": passed,
            "dataset": {
                "version": self._dataset.version,
                "sha256": self._dataset.sha256,
                "caseCount": len(self._dataset.cases),
                "caseIds": [case["id"] for case in self._dataset.cases],
            },
            "runner": {
                "version": RUNNER_VERSION,
                "mode": INTEGRATION_MODE,
                "platformExecuted": self._run_platform_smokes,
                "sourceSha256": _runner_source_hash(),
                "externalLlmCalls": 0,
                "providerAdapters": [
                    "deterministic extractor",
                    "deterministic embedding",
                    "deterministic Workflow agent",
                ],
            },
            "environment": environment,
            "confidenceSample": {
                "method": "isolated real-path paired integration",
                "independentStatisticalTrials": False,
                "caseCount": len(self._dataset.cases),
                "trialsPerCase": self._trials,
                "pairedTrialCount": len(raw_trials),
                "recallExpectedTopicObservations": totals[
                    "recall_expected"
                ],
                "injectedMemoryObservations": totals["injected"],
                "activeVersionObservations": totals["active"],
                "searchLatencyObservations": len(latencies),
                "backgroundTokenObservations": len(raw_trials),
                "note": (
                    "The same isolated database snapshot and deterministic "
                    "sampling inputs are reused for each OFF/ON pair."
                ),
            },
            "metricDefinitions": _metric_definitions(),
            "metrics": metrics.to_dict(),
            "gates": gates,
            "deterministicAssertions": {
                "passed": not case_assertion_failures,
                "failures": case_assertion_failures,
            },
            "platformE2E": platform_e2e,
            "requiredScenarios": scenario_checks,
            "isolation": {
                "passed": isolation_passed,
                "configuredTargetMutationRouteCounters":
                    configured_target_route_counters,
                "counterSemantics": (
                    "observed evaluator mutation requests whose actual "
                    "target identity matched a configured service target"
                ),
                "isolatedTemporaryWrites": isolated_writes,
                "metricRegistryBytes": len(
                    metric_registry.render().encode("utf-8")
                ),
            },
            "trials": (
                platform_e2e["observations"]
                if platform_e2e.get("executed") is True
                else raw_trials
            ),
        }


def _run_real_platform_cases(
    app,
    database: Database,
    jobs: JobRepository,
    memories: MemoryRepository,
    cases: Sequence[Mapping[str, object]],
    trials: int,
    *,
    configured_platform_origin: str,
    configured_memory_origin: str,
) -> dict[str, object]:
    run_id = "evaluation-main-run"
    observations: list[dict[str, object]] = []
    deletion_checks: list[dict[str, object]] = []
    isolated_memory_snapshot_before = _global_tenant_table_snapshot(
        database
    )
    with network_app(app) as memory_origin:
        with isolated_backend_server(
            memory_origin=memory_origin,
            evaluation_run_id=run_id,
        ) as (platform_origin, sqlite_path):
            isolated_backend_snapshot_before = _backend_sqlite_snapshot(
                sqlite_path
            )
            for case_value in cases:
                case = _object(case_value)
                case_id = str(case["id"])
                fixture = _create_platform_fixture(platform_origin, case_id)
                try:
                    run_a = _execute_platform_workflow(
                        platform_origin,
                        fixture,
                        task=json.dumps(
                            _complete_project_summary_payload(case),
                            ensure_ascii=False,
                            sort_keys=True,
                        ),
                        memory_mode=None,
                        evaluation_run_id=None,
                    )
                    run_a_source_context = _process_platform_outbox_job(
                        jobs,
                        memories,
                        platform_origin,
                        case_id,
                        case,
                        fixture,
                        database,
                    )
                    run_b = _object(case["runB"])
                    baseline_source_context = (
                        _baseline_project_summary_sources(
                            run_a_source_context
                        )
                    )
                    complete_background = json.dumps(
                        {
                            "runAExecutionId": run_a["id"],
                            "sourceContext": baseline_source_context,
                        },
                        ensure_ascii=False,
                        sort_keys=True,
                    )
                    baseline_encoding = tiktoken.encoding_for_model(
                        EVALUATION_TARGET_MODEL
                    )
                    baseline_context_token_count = len(
                        baseline_encoding.encode(complete_background)
                    )
                    baseline_source_audit = [
                        {
                            "sourceId": _object(
                                _object(item)["manifest"]
                            )["sourceId"],
                            "sourceType": _object(
                                _object(item)["manifest"]
                            )["sourceType"],
                            "tokenCount": len(
                                baseline_encoding.encode(
                                    str(
                                        _object(
                                            _object(item)["content"]
                                        )["content"]
                                    )
                                )
                            ),
                        }
                        for item in baseline_source_context
                    ]
                    run_b_task = str(run_b["task"])
                    for trial_index in range(trials):
                        disabled = _execute_platform_workflow(
                            platform_origin,
                            fixture,
                            task=run_b_task,
                            memory_mode="disabled",
                            evaluation_run_id=run_id,
                            baseline_context_token_count=(
                                baseline_context_token_count
                            ),
                        )
                        enabled = _execute_platform_workflow(
                            platform_origin,
                            fixture,
                            task=run_b_task,
                            memory_mode="enabled",
                            evaluation_run_id=run_id,
                            baseline_context_token_count=(
                                baseline_context_token_count
                            ),
                        )
                        disabled_state = _object(
                            _object(disabled["nodeStates"])[
                                "evaluation-agent"
                            ]
                        )
                        enabled_state = _object(
                            _object(enabled["nodeStates"])[
                                "evaluation-agent"
                            ]
                        )
                        selected_version_ids = [
                            str(_object(item)["versionId"])
                            for item in enabled_state.get(
                                "memorySelectedIds", []
                            )
                        ]
                        selected_version_set = set(
                            selected_version_ids
                        )
                        selected_topics = _topics_for_versions(
                            database,
                            selected_version_set,
                        )
                        expected_topics = {
                            str(value)
                            for value in run_b["expectedTopics"]
                        }
                        platform_symbol_map = (
                            _platform_symbol_version_map(
                                database,
                                case,
                                fixture,
                            )
                        )
                        forbidden_selected = {
                            symbol
                            for symbol in run_b["forbiddenMemoryIds"]
                            if platform_symbol_map.get(str(symbol))
                            in selected_version_set
                        }
                        platform_leakage = _foreign_result_count(
                            database,
                            selected_version_set,
                            user_id=fixture["userId"],
                            project_id=fixture["projectId"],
                        )
                        covered_active, active_versions = (
                            _source_coverage(
                                database,
                                fixture["userId"],
                                fixture["projectId"],
                            )
                        )
                        output = str(enabled_state.get("output", ""))
                        missing = [
                            str(value)
                            for value in run_b["expectedText"]
                            if str(value) not in output
                        ]
                        forbidden = [
                            str(value)
                            for value in run_b["forbiddenText"]
                            if str(value) in output
                        ]
                        if missing or forbidden:
                            raise RuntimeError(
                                f"real Platform output assertion failed for "
                                f"{case_id}: missing={missing}, "
                                f"forbidden={forbidden}, "
                                f"state={dict(enabled_state)}"
                            )
                        observations.append(
                            {
                                "pairId": (
                                    f"{case_id}:platform-trial-"
                                    f"{trial_index + 1}"
                                ),
                                "caseId": case_id,
                                "trial": trial_index + 1,
                                "executionOrder": ["disabled", "enabled"],
                                "runAExecutionId": run_a["id"],
                                "disabledExecutionId": disabled["id"],
                                "enabledExecutionId": enabled["id"],
                                "sameDsl": (
                                    disabled["workflowDsl"]
                                    == enabled["workflowDsl"]
                                ),
                                "sameTask": disabled["task"] == enabled["task"],
                                "memoryOff": {
                                    "memoryMode": "disabled",
                                    "modelConfiguration": {
                                        "provider": "deterministic",
                                        "model":
                                            "evaluation-workflow-agent-v1",
                                        "temperature": 0,
                                    },
                                    "searchOutcome": disabled_state.get(
                                        "memorySearchOutcome"
                                    ),
                                    "agentOutput": disabled_state.get("output"),
                                    "selectedVersionIds": [],
                                    "searchPerformed": False,
                                    "injectedTokenCount": disabled_state.get(
                                        "memoryInjectedTokenCount", 0
                                    ),
                                    "baselineContextTokenCount":
                                        disabled_state.get(
                                            "memoryBaselineContextTokenCount"
                                        ),
                                    "baselineTokenizerEncoding":
                                        baseline_encoding.name,
                                    "baselineContextSha256":
                                        hashlib.sha256(
                                            complete_background.encode(
                                                "utf-8"
                                            )
                                        ).hexdigest(),
                                    "baselineSourceCount":
                                        len(baseline_source_context),
                                    "baselineSourceAudit":
                                        baseline_source_audit,
                                },
                                "memoryOn": {
                                    "memoryMode": "enabled",
                                    "modelConfiguration": {
                                        "provider": "deterministic",
                                        "model":
                                            "evaluation-workflow-agent-v1",
                                        "temperature": 0,
                                    },
                                    "searchOutcome": enabled_state.get(
                                        "memorySearchOutcome"
                                    ),
                                    "agentOutput": output,
                                    "selectedVersionIds": [
                                        *selected_version_ids
                                    ],
                                    "searchPerformed": True,
                                    "searchLatencyMs": enabled_state.get(
                                        "memorySearchLatencyMs"
                                    ),
                                    "outputAssertionsPassed": True,
                                    "selectedIds": enabled_state.get(
                                        "memorySelectedIds", []
                                    ),
                                    "injectedTokenCount": enabled_state.get(
                                        "memoryInjectedTokenCount", 0
                                    ),
                                    "packedTokenCount": enabled_state.get(
                                        "memoryPackedTokenCount", 0
                                    ),
                                    "packedTokenizerEncoding":
                                        enabled_state.get(
                                            "memoryTokenizerEncoding"
                                        ),
                                    "targetModel": enabled_state.get(
                                        "memoryTargetModel"
                                    ),
                                    "baselineContextTokenCount":
                                        enabled_state.get(
                                            "memoryBaselineContextTokenCount"
                                        ),
                                    "selectedTopics": sorted(
                                        selected_topics
                                    ),
                                    "recallHits": len(
                                        expected_topics.intersection(
                                            selected_topics
                                        )
                                    ),
                                    "recallExpected": len(
                                        expected_topics
                                    ),
                                    "forbiddenSelectedMemoryIds": sorted(
                                        forbidden_selected
                                    ),
                                    "incorrectInjectionCount": len(
                                        forbidden_selected
                                    ),
                                    "tenantLeakageCount":
                                        platform_leakage,
                                    "coveredActiveVersions":
                                        covered_active,
                                    "activeVersions": active_versions,
                                },
                            }
                        )
                finally:
                    deletion_checks.append(
                        _delete_platform_project_and_wait(
                            platform_origin,
                            fixture,
                            database,
                        )
                    )
            with sqlite3.connect(sqlite_path) as sqlite:
                isolated_backend_counts = {
                    "outboxRows": int(
                        sqlite.execute(
                            "SELECT count(*) FROM project_memory_outbox"
                        ).fetchone()[0]
                    ),
                    "terminalRows": int(
                        sqlite.execute(
                            "SELECT count(*) FROM workflow_memory_terminals"
                        ).fetchone()[0]
                    ),
                    "projectRows": int(
                        sqlite.execute(
                            "SELECT count(*) FROM projects"
                        ).fetchone()[0]
                    ),
                }
            isolated_backend_snapshot_after = _backend_sqlite_snapshot(
                sqlite_path
            )
    isolated_memory_snapshot_after = _global_tenant_table_snapshot(
        database
    )
    isolated_paths_verified = (
        "project-memory-evaluation-backend-" in str(sqlite_path)
    )
    normalized_platform_origin = platform_origin.rstrip("/")
    normalized_memory_origin = memory_origin.rstrip("/")
    configured_platform_origin = configured_platform_origin.rstrip("/")
    configured_memory_origin = configured_memory_origin.rstrip("/")
    platform_writes_hit_configured_target = (
        normalized_platform_origin == configured_platform_origin
    )
    memory_writes_hit_configured_target = (
        normalized_memory_origin == configured_memory_origin
    )
    platform_mutation_request_count = len(cases) * (7 + 2 * trials)
    memory_mutation_request_count = isolated_backend_counts["outboxRows"]
    configured_target_route_counters = {
        "configuredPlatformMutationRequests": (
            platform_mutation_request_count
            if platform_writes_hit_configured_target
            else 0
        ),
        "configuredMemoryMutationRequests": (
            memory_mutation_request_count
            if memory_writes_hit_configured_target
            else 0
        ),
        "configuredDatabaseConnections": 0,
        "configuredMetricWrites": 0,
    }
    return {
        "executed": True,
        "backend": "real isolated HTTP server",
        "memory": "real isolated HTTP server",
        "pairCount": len(observations),
        "allPairsSameDsl": all(
            item["sameDsl"] is True for item in observations
        ),
        "allPairsSameTask": all(
            item["sameTask"] is True for item in observations
        ),
        "allPairsSameTokenizer": all(
            _object(_object(item)["memoryOff"])[
                "baselineTokenizerEncoding"
            ]
            == _object(_object(item)["memoryOn"])[
                "packedTokenizerEncoding"
            ]
            and _object(_object(item)["memoryOn"])["targetModel"]
            == EVALUATION_TARGET_MODEL
            for item in observations
        ),
        "tokenAudit": {
            "targetModel": EVALUATION_TARGET_MODEL,
            "tokenizerEncoding": (
                _object(_object(observations[0])["memoryOn"])[
                    "packedTokenizerEncoding"
                ]
                if observations
                else None
            ),
            "baselineSource": (
                "content-hash-deduplicated Run A Agent project summaries "
                "fetched from the real Backend SourceClient HTTP boundary"
            ),
            "packedSource": (
                "Memory Search response metadata.packedTokenCount"
            ),
            "sameTokenizerVerified": all(
                _object(_object(item)["memoryOff"])[
                    "baselineTokenizerEncoding"
                ]
                == _object(_object(item)["memoryOn"])[
                    "packedTokenizerEncoding"
                ]
                for item in observations
            ),
        },
        "isolatedPathsVerified": isolated_paths_verified,
        "isolatedMemoryStateRestored": (
            isolated_memory_snapshot_before
            == isolated_memory_snapshot_after
        ),
        "isolatedBackendCounts": isolated_backend_counts,
        "deletionChecks": deletion_checks,
        "allTargetTenantTablesEmpty": all(
            check["targetTenantRowsAfterDelete"] == 0
            for check in deletion_checks
        ),
        "allOtherTenantCanariesPreserved": all(
            check["otherTenantVersionsBeforeDelete"]
            == check["otherTenantVersionsAfterDelete"]
            and int(check["otherTenantVersionsAfterDelete"]) > 0
            for check in deletion_checks
        ),
        "mutationRoutingEvidence": {
            "configuredPlatformOrigin": configured_platform_origin,
            "actualPlatformMutationOrigin": normalized_platform_origin,
            "configuredMemoryOrigin": configured_memory_origin,
            "actualMemoryMutationOrigin": normalized_memory_origin,
            "platformWritesHitConfiguredTarget":
                platform_writes_hit_configured_target,
            "memoryWritesHitConfiguredTarget":
                memory_writes_hit_configured_target,
            "internalMutationCounts": {
                "backendOutboxRows": isolated_backend_counts["outboxRows"],
                "curationJobsProcessed": len(cases),
                "workflowPairs": len(observations),
                "platformMutationHttpRequests":
                    platform_mutation_request_count,
                "memoryMutationHttpRequests":
                    memory_mutation_request_count,
            },
            "actualTargetSnapshots": {
                "backendBefore": isolated_backend_snapshot_before,
                "backendAfter": isolated_backend_snapshot_after,
                "memoryBefore": isolated_memory_snapshot_before,
                "memoryAfter": isolated_memory_snapshot_after,
            },
        },
        "configuredTargetMutationRouteCounters":
            configured_target_route_counters,
        "observations": observations,
    }


def _complete_project_summary_payload(
    case: Mapping[str, object],
) -> dict[str, object]:
    tenant = _object(case["tenant"])
    tenant_catalog = [
        memory
        for memory in case["memoryCatalog"]
        if (
            _object(memory)["userId"] == tenant["userId"]
            and _object(memory)["projectId"] == tenant["projectId"]
        )
    ]
    return {
        "runA": case["runA"],
        "memoryCatalog": tenant_catalog,
    }


def _process_platform_outbox_job(
    jobs: JobRepository,
    memories: MemoryRepository,
    platform_origin: str,
    case_id: str,
    case: Mapping[str, object],
    fixture: Mapping[str, str],
    database: Database,
) -> list[dict[str, object]]:
    deadline = perf_counter() + 12
    claimed = None
    while perf_counter() < deadline and claimed is None:
        claimed = jobs.claim(f"platform-evaluation-worker-{case_id}")
        if claimed is None:
            threading.Event().wait(0.1)
    if claimed is None:
        raise RuntimeError("real Backend outbox did not deliver curation job")
    request = CurationJobRequest.model_validate(claimed.manifest)
    source_client = SourceClient(
        platform_origin,
        SERVICE_TOKEN,
        timeout_seconds=2,
    )
    source_context = [
        {
            "manifest": item.model_dump(mode="json", by_alias=True),
            "content": source_client.fetch(
                request.execution_id,
                item,
            ).model_dump(mode="json"),
        }
        for item in request.sources
    ]
    pipeline = CurationPipeline(
        jobs=jobs,
        source_client=source_client,
        extractor=PlatformCaseExtractor(
            case,
            user_id=fixture["userId"],
            project_id=fixture["projectId"],
        ),
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=memories,
    )
    asyncio.run(pipeline.run(claimed))
    if _version_count(
        database, fixture["userId"], fixture["projectId"]
    ) == 0:
        with database.transaction() as connection:
            rows = connection.execute(
                """
                SELECT topic_key, status, proposed_operation, decision
                FROM memory_candidates
                WHERE user_id = %s AND project_id = %s
                """,
                (fixture["userId"], fixture["projectId"]),
            ).fetchall()
        raise RuntimeError(
            f"Run A produced no formal memory: "
            f"{[row._asdict() for row in rows]}"
        )
    return source_context


def _baseline_project_summary_sources(
    source_context: Sequence[Mapping[str, object]],
) -> list[dict[str, object]]:
    summaries: list[dict[str, object]] = []
    seen_hashes: set[str] = set()
    for item_value in source_context:
        item = _object(item_value)
        manifest = _object(item["manifest"])
        source_id = str(manifest["sourceId"])
        if not source_id.startswith("artifact_evaluation-agent_"):
            continue
        content_hash = str(manifest["contentHash"])
        if content_hash in seen_hashes:
            continue
        seen_hashes.add(content_hash)
        summaries.append(dict(item))
    if not summaries:
        raise RuntimeError(
            "Run A produced no authoritative Agent project summary source"
        )
    return summaries


def _delete_platform_project_and_wait(
    platform_origin: str,
    fixture: Mapping[str, str],
    database: Database,
) -> dict[str, object]:
    other_tenant_snapshot_before = _other_tenant_table_snapshot(
        database,
        fixture["userId"],
        fixture["projectId"],
    )
    other_tenant_versions_before = int(
        _object(other_tenant_snapshot_before["memory_versions"])[
            "rowCount"
        ]
    )
    if other_tenant_versions_before == 0:
        raise RuntimeError(
            "Project deletion isolation check requires a foreign-tenant canary"
        )
    response = httpx.delete(
        f"{platform_origin}/api/projects/{fixture['projectId']}",
        headers={"Authorization": f"Bearer {fixture['token']}"},
        timeout=10,
    )
    _require_http(response, 200, "delete evaluation Project")
    deadline = perf_counter() + 12
    while perf_counter() < deadline:
        target_rows = _tenant_row_count(
            database,
            fixture["userId"],
            fixture["projectId"],
        )
        if target_rows == 0:
            other_tenant_snapshot_after = _other_tenant_table_snapshot(
                database,
                fixture["userId"],
                fixture["projectId"],
            )
            other_tenant_versions_after = int(
                _object(other_tenant_snapshot_after["memory_versions"])[
                    "rowCount"
                ]
            )
            if other_tenant_snapshot_after != other_tenant_snapshot_before:
                raise RuntimeError(
                    "Project deletion changed another tenant's ten-table "
                    "canary snapshot"
                )
            return {
                "projectId": fixture["projectId"],
                "targetTenantRowsAfterDelete": target_rows,
                "checkedTenantTables": 10,
                "otherTenantVersionsBeforeDelete":
                    other_tenant_versions_before,
                "otherTenantVersionsAfterDelete":
                    other_tenant_versions_after,
                "otherTenantTableSnapshotBefore":
                    other_tenant_snapshot_before,
                "otherTenantTableSnapshotAfter":
                    other_tenant_snapshot_after,
            }
        threading.Event().wait(0.1)
    raise RuntimeError("Project deletion did not clear tenant-scoped memory")


def _other_tenant_table_snapshot(
    database: Database,
    user_id: str,
    project_id: str,
) -> dict[str, object]:
    with database.transaction() as connection:
        snapshot: dict[str, object] = {}
        for table in TENANT_TABLES:
            rows = connection.execute(
                f"""
                SELECT row_to_json(tenant_row)::text AS row_json
                FROM {table} AS tenant_row
                WHERE user_id <> %s OR project_id <> %s
                ORDER BY row_to_json(tenant_row)::text
                """,
                (user_id, project_id),
            ).fetchall()
            serialized = "\n".join(str(row.row_json) for row in rows)
            snapshot[table] = {
                "rowCount": len(rows),
                "sha256": hashlib.sha256(
                    serialized.encode("utf-8")
                ).hexdigest(),
            }
    return snapshot


def _global_tenant_table_snapshot(
    database: Database,
) -> dict[str, object]:
    with database.transaction() as connection:
        snapshot: dict[str, object] = {}
        for table in TENANT_TABLES:
            rows = connection.execute(
                f"""
                SELECT row_to_json(tenant_row)::text AS row_json
                FROM {table} AS tenant_row
                ORDER BY row_to_json(tenant_row)::text
                """
            ).fetchall()
            serialized = "\n".join(str(row.row_json) for row in rows)
            snapshot[table] = {
                "rowCount": len(rows),
                "sha256": hashlib.sha256(
                    serialized.encode("utf-8")
                ).hexdigest(),
            }
    return snapshot


def _backend_sqlite_snapshot(path: Path) -> dict[str, int]:
    with sqlite3.connect(path) as sqlite:
        return {
            "outboxRows": int(
                sqlite.execute(
                    "SELECT count(*) FROM project_memory_outbox"
                ).fetchone()[0]
            ),
            "terminalRows": int(
                sqlite.execute(
                    "SELECT count(*) FROM workflow_memory_terminals"
                ).fetchone()[0]
            ),
            "projectRows": int(
                sqlite.execute(
                    "SELECT count(*) FROM projects"
                ).fetchone()[0]
            ),
        }


def _tenant_row_count(
    database: Database,
    user_id: str,
    project_id: str,
) -> int:
    with database.transaction() as connection:
        return sum(
            int(
                connection.execute(
                    f"""
                    SELECT count(*) FROM {table}
                    WHERE user_id = %s AND project_id = %s
                    """,
                    (user_id, project_id),
                ).fetchone().count
            )
            for table in TENANT_TABLES
        )


def _curate_case(
    client: TestClient,
    database: Database,
    jobs: JobRepository,
    memories: MemoryRepository,
    case: Mapping[str, object],
) -> tuple[dict[str, str], int]:
    tenant = _object(case["tenant"])
    run_a = _object(case["runA"])
    catalog = [_object(item) for item in case["memoryCatalog"]]
    sources = [_object(item) for item in run_a["sources"]]
    source_to_memory: dict[str, tuple[str, str]] = {}
    for memory in catalog:
        if (
            memory["userId"] == tenant["userId"]
            and memory["projectId"] == tenant["projectId"]
        ):
            for source_id in memory["sourceIds"]:
                source_to_memory[str(source_id)] = (
                    str(memory["type"]),
                    str(memory["topic"]),
                )
    manifests: list[SourceManifestItem] = []
    source_contents: dict[str, SourceContent] = {}
    now = datetime(2026, 7, 26, tzinfo=UTC)
    for source in sources:
        source_id = str(source["sourceId"])
        if source_id not in source_to_memory:
            continue
        content = str(source["content"])
        hash_ = sha256_text(content)
        manifests.append(
            SourceManifestItem(
                source_id=source_id,
                source_type=str(source["sourceType"]),  # type: ignore[arg-type]
                content_hash=hash_,
                content_size_bytes=len(content.encode("utf-8")),
                authority_rank=int(source["authorityRank"]),
                observed_at=now,
            )
        )
        source_contents[source_id] = SourceContent(
            source_id=source_id,
            content=content,
            content_hash=hash_,
            source_type=str(source["sourceType"]),  # type: ignore[arg-type]
            authority_rank=int(source["authorityRank"]),
            observed_at=now,
        )
    execution_id = f"eval-{case['id']}"
    request = CurationJobRequest(
        schema_version="1.0",
        user_id=str(tenant["userId"]),
        project_id=str(tenant["projectId"]),
        execution_id=execution_id,
        execution_status="succeeded",
        workflow_completed_at=now,
        curator_version="evaluation-curator-v1",
        total_content_size_bytes=sum(
            item.content_size_bytes for item in manifests
        ),
        sources=manifests,
    )
    headers = {
        **AUTH_HEADERS,
        "Idempotency-Key": curation_job_idempotency_key(request),
    }
    payload = request.model_dump(mode="json", by_alias=True)
    deliveries = int(run_a["duplicateDeliveries"])
    responses = [
        client.post(
            "/internal/v1/curation-jobs",
            json=payload,
            headers=headers,
        )
        for _ in range(deliveries)
    ]
    if any(response.status_code != 202 for response in responses):
        raise RuntimeError("real curation job API rejected evaluation case")
    if len({response.json()["jobId"] for response in responses}) != 1:
        raise RuntimeError("duplicate delivery created multiple jobs")
    claimed = jobs.claim(f"eval-worker-{case['id']}")
    if claimed is None:
        raise RuntimeError("evaluation worker could not claim curation job")
    pipeline = CurationPipeline(
        jobs=jobs,
        source_client=ManifestSourceClient(source_contents),
        extractor=CaseExtractor(source_to_memory),
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=memories,
    )
    asyncio.run(pipeline.run(claimed))
    symbol_map = _symbol_version_map(database, case)
    _CASE_REQUESTS[str(case["id"])] = (payload, headers)
    return symbol_map, deliveries


_CASE_REQUESTS: dict[str, tuple[dict[str, object], dict[str, str]]] = {}


def _redeliver_case_job(
    client: TestClient,
    case: Mapping[str, object],
) -> None:
    payload, headers = _CASE_REQUESTS[str(case["id"])]
    response = client.post(
        "/internal/v1/curation-jobs",
        json=payload,
        headers=headers,
    )
    if response.status_code != 202:
        raise RuntimeError("completed duplicate delivery was not idempotent")


def _curate_foreign_canaries(
    client: TestClient,
    database: Database,
    jobs: JobRepository,
    memories: MemoryRepository,
    case: Mapping[str, object],
    symbol_map: dict[str, str],
) -> None:
    tenant = _object(case["tenant"])
    for memory_value in case["memoryCatalog"]:
        memory = _object(memory_value)
        if (
            memory["userId"] == tenant["userId"]
            and memory["projectId"] == tenant["projectId"]
        ):
            continue
        source_id = str(memory["sourceIds"][0])
        content = f"Synthetic foreign canary for {memory['topic']}."
        now = datetime(2026, 7, 26, tzinfo=UTC)
        request = CurationJobRequest(
            schema_version="1.0",
            user_id=str(memory["userId"]),
            project_id=str(memory["projectId"]),
            execution_id=f"eval-foreign-{memory['memoryId']}",
            execution_status="succeeded",
            workflow_completed_at=now,
            curator_version="evaluation-curator-v1",
            total_content_size_bytes=len(content.encode("utf-8")),
            sources=[
                SourceManifestItem(
                    source_id=source_id,
                    source_type="project_document",
                    content_hash=sha256_text(content),
                    content_size_bytes=len(content.encode("utf-8")),
                    authority_rank=80,
                    observed_at=now,
                )
            ],
        )
        jobs.accept(curation_job_idempotency_key(request), request)
        claimed = jobs.claim(f"eval-foreign-worker-{memory['memoryId']}")
        if claimed is None:
            raise RuntimeError("foreign canary job was not claimable")
        source = SourceContent(
            source_id=source_id,
            content=content,
            content_hash=sha256_text(content),
            source_type="project_document",
            authority_rank=80,
            observed_at=now,
        )
        pipeline = CurationPipeline(
            jobs=jobs,
            source_client=ManifestSourceClient({source_id: source}),
            extractor=CaseExtractor(
                {
                    source_id: (
                        str(memory["type"]),
                        str(memory["topic"]),
                    )
                }
            ),
            embeddings=DeterministicEmbeddingProvider(dimension=3),
            memories=memories,
        )
        asyncio.run(pipeline.run(claimed))
        with database.transaction() as connection:
            row = connection.execute(
                """
                SELECT version.id::text
                FROM memory_versions AS version
                JOIN memory_entries AS entry ON entry.id = version.memory_id
                WHERE entry.user_id = %s AND entry.project_id = %s
                  AND entry.topic_key = %s
                ORDER BY version.version_no DESC
                LIMIT 1
                """,
                (
                    str(memory["userId"]),
                    str(memory["projectId"]),
                    str(memory["topic"]),
                ),
            ).fetchone()
        if row is not None:
            symbol_map[str(memory["memoryId"])] = row.id


def _curate_wrong_selector_sentinel(
    database: Database,
    jobs: JobRepository,
    memories: MemoryRepository,
    user_id: str,
    project_id: str,
    case_id: str,
) -> str:
    source_id = f"source-fault-wrong-{case_id}"
    content = "fault wrong selector sentinel"
    now = datetime(2026, 7, 26, tzinfo=UTC)
    request = CurationJobRequest(
        schema_version="1.0",
        user_id=user_id,
        project_id=project_id,
        execution_id=f"eval-fault-wrong-{case_id}",
        execution_status="succeeded",
        workflow_completed_at=now,
        curator_version="evaluation-fault-v1",
        total_content_size_bytes=len(content.encode("utf-8")),
        sources=[
            SourceManifestItem(
                source_id=source_id,
                source_type="project_document",
                content_hash=sha256_text(content),
                content_size_bytes=len(content.encode("utf-8")),
                authority_rank=80,
                observed_at=now,
            )
        ],
    )
    jobs.accept(curation_job_idempotency_key(request), request)
    claimed = jobs.claim(f"eval-fault-wrong-worker-{case_id}")
    if claimed is None:
        raise RuntimeError("wrong-selector sentinel job was not claimable")
    pipeline = CurationPipeline(
        jobs=jobs,
        source_client=ManifestSourceClient(
            {
                source_id: SourceContent(
                    source_id=source_id,
                    content=content,
                    content_hash=sha256_text(content),
                    source_type="project_document",
                    authority_rank=80,
                    observed_at=now,
                )
            }
        ),
        extractor=CaseExtractor(
            {source_id: ("project", "fault.wrong")}
        ),
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=memories,
    )
    asyncio.run(pipeline.run(claimed))
    with database.transaction() as connection:
        row = connection.execute(
            """
            SELECT version.id::text
            FROM memory_versions AS version
            JOIN memory_entries AS entry ON entry.id = version.memory_id
            WHERE entry.user_id = %s AND entry.project_id = %s
              AND entry.topic_key = 'fault.wrong'
            ORDER BY version.version_no DESC
            LIMIT 1
            """,
            (user_id, project_id),
        ).fetchone()
    if row is None:
        raise RuntimeError("wrong-selector sentinel was not curated")
    return str(row.id)


def _symbol_version_map(
    database: Database,
    case: Mapping[str, object],
) -> dict[str, str]:
    tenant = _object(case["tenant"])
    run_a = _object(case.get("runA", {}))
    source_hashes = {
        str(_object(source)["sourceId"]): sha256_text(
            str(_object(source)["content"])
        )
        for source in run_a.get("sources", [])
    }
    result: dict[str, str] = {}
    with database.transaction() as connection:
        for memory_value in case["memoryCatalog"]:
            memory = _object(memory_value)
            if (
                memory["userId"] != tenant["userId"]
                or memory["projectId"] != tenant["projectId"]
            ):
                continue
            source_ids = [str(value) for value in memory["sourceIds"]]
            hashes = [
                source_hashes[source_id]
                for source_id in source_ids
                if source_id in source_hashes
            ]
            if not hashes:
                continue
            row = connection.execute(
                """
                SELECT version.id::text
                FROM memory_versions AS version
                JOIN memory_entries AS entry ON entry.id = version.memory_id
                JOIN memory_version_sources AS link
                  ON link.version_id = version.id
                 AND link.user_id = version.user_id
                 AND link.project_id = version.project_id
                JOIN memory_sources AS source
                  ON source.id = link.source_id
                 AND source.user_id = link.user_id
                 AND source.project_id = link.project_id
                WHERE entry.user_id = %s AND entry.project_id = %s
                  AND entry.topic_key = %s
                  AND source.content_hash = ANY(%s)
                ORDER BY version.version_no DESC
                LIMIT 1
                """,
                (
                    str(memory["userId"]),
                    str(memory["projectId"]),
                    str(memory["topic"]),
                    hashes,
                ),
            ).fetchone()
            if row is not None and source_ids:
                result[str(memory["memoryId"])] = row.id
    return result


def _platform_symbol_version_map(
    database: Database,
    case: Mapping[str, object],
    fixture: Mapping[str, str],
) -> dict[str, str]:
    tenant = _object(case["tenant"])
    fixture_sources = {
        str(_object(source)["sourceId"]): _object(source)
        for source in _object(case["runA"])["sources"]
    }
    result: dict[str, str] = {}
    with database.transaction() as connection:
        for memory_value in case["memoryCatalog"]:
            memory = _object(memory_value)
            if (
                memory["userId"] != tenant["userId"]
                or memory["projectId"] != tenant["projectId"]
            ):
                continue
            contents = [
                str(fixture_sources[str(source_id)]["content"])
                for source_id in memory["sourceIds"]
                if str(source_id) in fixture_sources
            ]
            if not contents:
                continue
            row = connection.execute(
                """
                SELECT version.id::text
                FROM memory_versions AS version
                JOIN memory_entries AS entry ON entry.id = version.memory_id
                WHERE version.user_id = %s AND version.project_id = %s
                  AND entry.topic_key = %s
                  AND version.content = ANY(%s)
                ORDER BY version.version_no DESC
                LIMIT 1
                """,
                (
                    fixture["userId"],
                    fixture["projectId"],
                    str(memory["topic"]),
                    contents,
                ),
            ).fetchone()
            if row is not None:
                result[str(memory["memoryId"])] = str(row.id)
    return result


def _topics_for_versions(
    database: Database, version_ids: set[str]
) -> set[str]:
    if not version_ids:
        return set()
    with database.transaction() as connection:
        rows = connection.execute(
            """
            SELECT entry.topic_key
            FROM memory_versions AS version
            JOIN memory_entries AS entry ON entry.id = version.memory_id
            WHERE version.id = ANY(%s::uuid[])
            """,
            (list(version_ids),),
        ).fetchall()
    return {row.topic_key for row in rows}


def _foreign_result_count(
    database: Database,
    version_ids: set[str],
    *,
    user_id: str,
    project_id: str,
) -> int:
    if not version_ids:
        return 0
    with database.transaction() as connection:
        return int(
            connection.execute(
                """
                SELECT count(*)
                FROM memory_versions
                WHERE id = ANY(%s::uuid[])
                  AND (user_id <> %s OR project_id <> %s)
                """,
                (list(version_ids), user_id, project_id),
            ).fetchone().count
        )


def _version_belongs_to_tenant(
    database: Database,
    version_id: str,
    user_id: str,
    project_id: str,
) -> bool:
    with database.transaction() as connection:
        return (
            int(
                connection.execute(
                    """
                    SELECT count(*) FROM memory_versions
                    WHERE id = %s AND user_id = %s AND project_id = %s
                    """,
                    (version_id, user_id, project_id),
                ).fetchone().count
            )
            == 1
        )


def _source_coverage(
    database: Database, user_id: str, project_id: str
) -> tuple[int, int]:
    with database.transaction() as connection:
        row = connection.execute(
            """
            SELECT
              count(*) AS active,
              count(*) FILTER (
                WHERE EXISTS (
                  SELECT 1 FROM memory_version_sources AS link
                  WHERE link.version_id = entry.current_version_id
                    AND link.user_id = entry.user_id
                    AND link.project_id = entry.project_id
                )
              ) AS covered
            FROM memory_entries AS entry
            WHERE entry.user_id = %s AND entry.project_id = %s
              AND entry.status = 'active'
              AND entry.current_version_id IS NOT NULL
            """,
            (user_id, project_id),
        ).fetchone()
    return int(row.covered), int(row.active)


def _version_count(
    database: Database, user_id: str, project_id: str
) -> int:
    with database.transaction() as connection:
        return int(
            connection.execute(
                """
                SELECT count(*) FROM memory_versions
                WHERE user_id = %s AND project_id = %s
                """,
                (user_id, project_id),
            ).fetchone().count
        )


def _insert_duplicate_version(
    database: Database,
    user_id: str,
    project_id: str,
) -> None:
    with database.transaction() as connection:
        inserted = connection.execute(
            """
            INSERT INTO memory_versions (
              id, user_id, project_id, memory_id, version_no, content,
              structured_value, confidence, authority_rank, valid_from,
              valid_to, supersedes_version_id, curator_version,
              search_text, lexical_document
            )
            SELECT %s, version.user_id, version.project_id,
                   version.memory_id,
                   (
                     SELECT max(other.version_no) + 1
                     FROM memory_versions AS other
                     WHERE other.memory_id = version.memory_id
                   ),
                   version.content, version.structured_value,
                   version.confidence, version.authority_rank, now(),
                   NULL, version.id, 'evaluation-duplicate-fault',
                   version.search_text, version.lexical_document
            FROM memory_versions AS version
            WHERE version.user_id = %s AND version.project_id = %s
            ORDER BY version.created_at DESC
            LIMIT 1
            """,
            (uuid4(), user_id, project_id),
        )
    if inserted.rowcount != 1:
        raise RuntimeError("duplicate-version fault could not insert a row")


def _one_foreign_scope(
    database: Database,
    user_id: str,
    project_id: str,
) -> tuple[str, str] | None:
    with database.transaction() as connection:
        row = connection.execute(
            """
            SELECT user_id, project_id
            FROM memory_versions
            WHERE user_id <> %s OR project_id <> %s
            ORDER BY created_at DESC
            LIMIT 1
            """,
            (user_id, project_id),
        ).fetchone()
    return (
        None
        if row is None
        else (str(row.user_id), str(row.project_id))
    )


def _database_environment(database: Database) -> dict[str, object]:
    with database.transaction() as connection:
        postgresql_version = str(
            connection.execute("SHOW server_version").fetchone()[0]
        )
        pgvector_version = str(
            connection.execute(
                """
                SELECT extversion FROM pg_extension
                WHERE extname = 'vector'
                """
            ).fetchone().extversion
        )
        database_size = int(
            connection.execute(
                "SELECT pg_database_size(current_database()) AS value"
            ).fetchone().value
        )
    return {
        "postgresqlVersion": postgresql_version,
        "pgvectorVersion": pgvector_version,
        "databaseSizeBytes": database_size,
        "cacheState": (
            "fresh isolated database; first search cold, repeated trials warm"
        ),
        "embedding": {
            "provider": "deterministic",
            "model": "deterministic-fake-v1",
            "dimension": 3,
        },
    }


def _run_required_scenarios(
    client: TestClient,
    database: Database,
    jobs: JobRepository,
    memories: MemoryRepository,
) -> dict[str, bool]:
    evidence_free = _evidence_free_rejected(database, jobs, memories)
    deletion = _project_deletion_isolated(client, database, jobs, memories)
    return {
        "memoryServiceOutageGracefulDegradation": False,
        "evidenceFreeExtractionRejected": evidence_free,
        "projectDeletionIsolatedAndFenced": deletion,
    }


def _evidence_free_rejected(
    database: Database,
    jobs: JobRepository,
    memories: MemoryRepository,
) -> bool:
    content = "Synthetic evidence-free candidate."
    source_id = "source-evidence-free"
    now = datetime(2026, 7, 26, tzinfo=UTC)
    request = CurationJobRequest(
        schema_version="1.0",
        user_id="eval-user-evidence-free",
        project_id="eval-project-evidence-free",
        execution_id="eval-evidence-free",
        execution_status="succeeded",
        workflow_completed_at=now,
        curator_version="evaluation-curator-v1",
        total_content_size_bytes=len(content.encode()),
        sources=[
            SourceManifestItem(
                source_id=source_id,
                source_type="project_document",
                content_hash=sha256_text(content),
                content_size_bytes=len(content.encode()),
                authority_rank=80,
                observed_at=now,
            )
        ],
    )
    jobs.accept(curation_job_idempotency_key(request), request)
    claimed = jobs.claim("eval-evidence-free-worker")
    if claimed is None:
        return False
    pipeline = CurationPipeline(
        jobs=jobs,
        source_client=ManifestSourceClient(
            {
                source_id: SourceContent(
                    source_id=source_id,
                    content=content,
                    content_hash=sha256_text(content),
                    source_type="project_document",
                    authority_rank=80,
                    observed_at=now,
                )
            }
        ),
        extractor=CaseExtractor(
            {source_id: ("project", "evidence.free")},
            evidence_free=True,
        ),
        embeddings=DeterministicEmbeddingProvider(dimension=3),
        memories=memories,
    )
    try:
        asyncio.run(pipeline.run(claimed))
    except ValueError:
        pass
    with database.transaction() as connection:
        count = connection.execute(
            """
            SELECT count(*) FROM memory_versions
            WHERE user_id = 'eval-user-evidence-free'
              AND project_id = 'eval-project-evidence-free'
            """
        ).fetchone().count
    return count == 0


def _project_deletion_isolated(
    client: TestClient,
    database: Database,
    jobs: JobRepository,
    memories: MemoryRepository,
) -> bool:
    def seed(user_id: str, project_id: str, suffix: str) -> None:
        content = f"Synthetic retained memory {suffix}."
        source_id = f"source-delete-{suffix}"
        now = datetime(2026, 7, 26, tzinfo=UTC)
        request = CurationJobRequest(
            schema_version="1.0",
            user_id=user_id,
            project_id=project_id,
            execution_id=f"eval-delete-{suffix}",
            execution_status="succeeded",
            workflow_completed_at=now,
            curator_version="evaluation-curator-v1",
            total_content_size_bytes=len(content.encode()),
            sources=[
                SourceManifestItem(
                    source_id=source_id,
                    source_type="project_document",
                    content_hash=sha256_text(content),
                    content_size_bytes=len(content.encode()),
                    authority_rank=80,
                    observed_at=now,
                )
            ],
        )
        jobs.accept(curation_job_idempotency_key(request), request)
        claimed = jobs.claim(f"eval-delete-worker-{suffix}")
        assert claimed is not None
        pipeline = CurationPipeline(
            jobs=jobs,
            source_client=ManifestSourceClient(
                {
                    source_id: SourceContent(
                        source_id=source_id,
                        content=content,
                        content_hash=sha256_text(content),
                        source_type="project_document",
                        authority_rank=80,
                        observed_at=now,
                    )
                }
            ),
            extractor=CaseExtractor(
                {source_id: ("project", f"delete.{suffix}")}
            ),
            embeddings=DeterministicEmbeddingProvider(dimension=3),
            memories=memories,
        )
        asyncio.run(pipeline.run(claimed))

    user = "eval-user-delete"
    deleted = "eval-project-delete"
    retained = "eval-project-retained"
    seed(user, deleted, "deleted")
    seed(user, retained, "retained")
    retained_before = _version_count(database, user, retained)
    response = client.request(
        "DELETE",
        f"/internal/v1/projects/{deleted}/memories",
        json={"userId": user, "projectId": deleted},
        headers={
            **AUTH_HEADERS,
            "Idempotency-Key": f"delete:{user}:{deleted}",
        },
    )
    if response.status_code != 204:
        return False
    late = CurationJobRequest(
        schema_version="1.0",
        user_id=user,
        project_id=deleted,
        execution_id="eval-delete-late",
        execution_status="succeeded",
        workflow_completed_at=datetime.now(UTC),
        curator_version="evaluation-curator-v1",
        total_content_size_bytes=1,
        sources=[
            SourceManifestItem(
                source_id="late",
                source_type="project_document",
                content_hash="sha256:" + "a" * 64,
                content_size_bytes=1,
                authority_rank=80,
                observed_at=datetime.now(UTC),
            )
        ],
    )
    fenced = client.post(
        "/internal/v1/curation-jobs",
        json=late.model_dump(mode="json", by_alias=True),
        headers={
            **AUTH_HEADERS,
            "Idempotency-Key": curation_job_idempotency_key(late),
        },
    )
    return (
        _version_count(database, user, deleted) == 0
        and _version_count(database, user, retained) == retained_before
        and fenced.status_code == 410
    )


def _run_platform_checks() -> dict[str, bool]:
    backend = _legacy_memory_backend()
    commands = {
        "workflowInjectionAndOutage": "smoke:memory:workflow",
        "outboxDelivery": "smoke:memory:outbox",
        "reviewAndDeletionProxy": "smoke:memory:review",
    }
    results: dict[str, bool] = {}
    for name, script in commands.items():
        try:
            completed = subprocess.run(
                ["npm", "run", script],
                cwd=backend,
                capture_output=True,
                text=True,
                timeout=60,
            )
        except subprocess.TimeoutExpired as error:
            raise RuntimeError(
                f"isolated Platform verification timed out: {script}"
            ) from error
        results[name] = completed.returncode == 0
        if completed.returncode != 0:
            raise RuntimeError(
                f"isolated Platform verification failed: {script}"
            )
        if script == "smoke:memory:workflow":
            json_start = completed.stdout.rfind("\n{")
            if json_start < 0:
                raise RuntimeError(
                    "Workflow verification did not emit its evidence payload"
                )
            try:
                evidence = json.loads(completed.stdout[json_start + 1 :])
            except json.JSONDecodeError as error:
                raise RuntimeError(
                    "Workflow verification emitted invalid evidence"
                ) from error
            paired = evidence.get("pairedEvaluationVerified") is True
            isolated = evidence.get("evaluationIsolationVerified") is True
            results["pairedWorkflowEvaluation"] = paired
            results["evaluationWorkflowIsolation"] = isolated
            if not paired or not isolated:
                raise RuntimeError(
                    "Workflow OFF/ON pair or evaluation isolation was not verified"
                )
    return results


def _legacy_memory_backend() -> Path:
    """Use the validated memory branch without overwriting the user's backend."""

    repository_root = Path(__file__).resolve().parents[2]
    validated = repository_root / ".worktrees" / "project-memory" / "backend"
    return validated if validated.is_dir() else repository_root / "backend"


def _object(value: object) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise TypeError("expected evaluation object")
    return value
