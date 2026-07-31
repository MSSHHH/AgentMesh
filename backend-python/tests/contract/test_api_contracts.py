"""Canonical model, legacy authentication, transfer, and drift contracts."""

from __future__ import annotations

import json
import zipfile
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import httpx
import jwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import SecretStr, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.errors import (
    RequestBodyLimitMiddleware,
    install_error_handlers,
)
from shrimpcrab.api.models import LoginRequest, RegisterRequest
from shrimpcrab.api.schema_generation import (
    generate_contract_artifacts,
    verify_contract_artifacts,
)
from shrimpcrab.api.transfers import (
    TransferService,
    UploadLimitError,
    parse_range,
    safe_filename,
)
from shrimpcrab.api.workflow_models import ChatFrame, WorkflowDsl, WorkflowEventDelta
from shrimpcrab.auth import (
    AuthenticationError,
    AuthService,
    JwtCodec,
    verify_password,
)
from shrimpcrab.config import JwtSettings
from shrimpcrab.principal import Principal
from shrimpcrab.storage.local import LocalStore
from shrimpcrab.storage.paths import UnsafePathError
from shrimpcrab.testing.differential import (
    DifferentialCase,
    DifferentialRunner,
)

PROJECT_ROOT = Path(__file__).resolve().parents[3]
FIXTURES = PROJECT_ROOT / "migration/python-adk2/contracts"


@pytest.mark.contract
@pytest.mark.parametrize(
    "fixture",
    sorted((FIXTURES / "workflow-dsl/valid").glob("*.json")),
    ids=lambda path: path.stem,
)
def test_workflow_dsl_accepts_canonical_valid_fixtures(fixture: Path) -> None:
    model = WorkflowDsl.model_validate_json(fixture.read_text(encoding="utf-8"))

    assert model.schema_version == "1.0"
    assert model.model_dump(by_alias=True)["entryNodeId"]


@pytest.mark.contract
def test_workflow_models_reject_extra_fields_and_invalid_state_machine() -> None:
    fixture = json.loads(
        (FIXTURES / "workflow-dsl/valid/linear.json").read_text(encoding="utf-8")
    )
    fixture["unexpected"] = True
    with pytest.raises(ValidationError):
        WorkflowDsl.model_validate(fixture)
    fixture.pop("unexpected")
    fixture["execution"] = {
        "mode": "state-machine",
        "maxConcurrency": 1,
        "timeoutSec": 10,
    }
    with pytest.raises(ValidationError, match="maxIterations"):
        WorkflowDsl.model_validate(fixture)


@pytest.mark.contract
def test_websocket_contracts_cover_chat_and_workflow_delta() -> None:
    assert ChatFrame.model_validate({"type": "ping"}).type == "ping"
    delta = WorkflowEventDelta.model_validate(
        {
            "executionId": "execution",
            "userId": "owner",
            "workflowName": "Fixture",
            "status": "running",
            "currentNodeIds": ["agent"],
            "event": {
                "id": "event",
                "timestamp": "2026-07-31T00:00:00Z",
                "type": "node_started",
                "message": "started",
            },
            "nodeStates": [
                {
                    "nodeId": "agent",
                    "type": "agent",
                    "label": "Agent",
                    "status": "running",
                    "runCount": 1,
                }
            ],
        }
    )
    assert delta.model_dump(by_alias=True)["currentNodeIds"] == ["agent"]


@pytest.mark.contract
def test_legacy_jwt_and_bcryptjs_hash_are_accepted() -> None:
    settings = JwtSettings(secret=SecretStr("fallback-secret-change-in-production"))
    legacy_token = jwt.encode(
        {
            "userId": "legacy-user",
            "email": "legacy@example.com",
            "exp": int(datetime.now(UTC).timestamp()) + 60,
        },
        settings.secret.get_secret_value(),
        algorithm="HS256",
    )
    codec = JwtCodec(settings)

    assert codec.verify(legacy_token).user_id == "legacy-user"
    assert verify_password(
        SecretStr("legacy-password"),
        "$2a$10$5N0K0YNIhYxGTyr41DR.POWDLxYvm5Zb88ZuqyFL5Y8fq.u4QHUU.",
    )
    with pytest.raises(AuthenticationError):
        codec.verify(f"{legacy_token}broken")


@pytest.mark.contract
@pytest.mark.asyncio
async def test_auth_service_registration_login_and_current_user() -> None:
    session = AsyncMock(spec=AsyncSession)
    session.add = Mock()
    session.flush = AsyncMock()
    session.scalar.side_effect = [None]
    service = AuthService(session, jwt_settings=JwtSettings())

    registered = await service.register(
        RegisterRequest(
            email="owner@example.com",
            username="owner",
            password="password",
        )
    )
    user = session.add.call_args.args[0]
    session.scalar.side_effect = [user]
    logged_in = await service.login(
        LoginRequest(email="owner@example.com", password="password")
    )
    session.get.return_value = user
    current = await service.current_user(Principal(user.id))

    assert registered.user.email == "owner@example.com"
    assert logged_in.user.id == registered.user.id
    assert current.username == "owner"


@pytest.mark.contract
@pytest.mark.asyncio
async def test_streaming_transfer_range_preview_archive_and_filename(
    tmp_path: Path,
) -> None:
    owner = Principal("owner")
    store = LocalStore(tmp_path / "objects")
    service = TransferService(store, max_upload_bytes=16, max_preview_bytes=3)

    async def chunks() -> Any:
        yield b"abc"
        yield b"def"

    metadata = await service.upload(
        owner,
        chunks(),
        namespace="upload",
        filename="fixture.txt",
        content_type=None,
    )
    content, selected = await service.download(
        owner, metadata.identity, range_header="bytes=1-3"
    )
    assert content == b"bcd"
    assert selected == parse_range("bytes=1-3", 6)
    assert await service.preview(owner, metadata.identity) == b"abc"
    assert safe_filename("../../unsafe?.txt") == "unsafe_.txt"

    archive_bytes = BytesIO()
    with zipfile.ZipFile(archive_bytes, "w") as archive:
        archive.writestr("safe/file.txt", "fixture")
    assert service.inspect_zip(archive_bytes.getvalue()) == ("safe/file.txt",)
    unsafe_archive = BytesIO()
    with zipfile.ZipFile(unsafe_archive, "w") as archive:
        archive.writestr("../escape.txt", "fixture")
    with pytest.raises(UnsafePathError):
        service.inspect_zip(unsafe_archive.getvalue())

    async def oversized() -> Any:
        yield b"x" * 17

    with pytest.raises(UploadLimitError):
        await service.upload(
            owner,
            oversized(),
            namespace="upload",
            filename="large.bin",
            content_type=None,
        )


@pytest.mark.contract
def test_error_mapping_limits_and_internal_redaction() -> None:
    app = FastAPI()
    app.add_middleware(RequestBodyLimitMiddleware, max_bytes=4)
    install_error_handlers(app)

    @app.post("/echo")
    async def echo() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/explode")
    async def explode() -> None:
        raise RuntimeError("database password must not escape")

    with TestClient(app, raise_server_exceptions=False) as client:
        too_large = client.post("/echo", content=b"12345")
        internal = client.get("/explode")

    assert too_large.status_code == 413
    assert internal.status_code == 500
    assert "password" not in internal.text


@pytest.mark.contract
@pytest.mark.asyncio
async def test_differential_runner_compares_normalized_side_effects() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            201,
            headers={"content-type": "application/json"},
            json={"id": "different", "name": "same", "createdAt": "different"},
        )

    async def effects(_target: str, _case: DifferentialCase) -> Any:
        return {"id": "different", "count": 1}

    async with (
        httpx.AsyncClient(
            transport=httpx.MockTransport(handler), base_url="http://legacy"
        ) as legacy,
        httpx.AsyncClient(
            transport=httpx.MockTransport(handler), base_url="http://python"
        ) as python,
    ):
        result = await DifferentialRunner(
            legacy, python, read_side_effects=effects
        ).run(DifferentialCase("fixture", "POST", "/resource", json={"name": "same"}))

    assert result.matches is True


@pytest.mark.contract
def test_generated_contract_manifest_detects_unreviewed_drift(tmp_path: Path) -> None:
    project = tmp_path / "project"
    source = project / "next-lobster-platform/src/types"
    source.mkdir(parents=True)
    (source / "index.ts").write_text("export interface Fixture {}", encoding="utf-8")
    output = project / "generated"
    generate_contract_artifacts(project, output)
    verify_contract_artifacts(project, output)
    (source / "index.ts").write_text("export interface Changed {}", encoding="utf-8")
    with pytest.raises(RuntimeError, match="TypeScript contracts changed"):
        verify_contract_artifacts(project, output)
