"""Deterministic JSON Schema, OpenAPI, and frontend drift artifacts."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from shrimpcrab.api.models import (
    ApiError,
    AuthResponse,
    DownloadResponse,
    LoginRequest,
    Page,
    RegisterRequest,
    UploadRequest,
    UserView,
)
from shrimpcrab.api.workflow_models import (
    ChatFrame,
    SocketEnvelope,
    WorkflowDsl,
    WorkflowEventDelta,
)

MODELS = (
    ApiError,
    AuthResponse,
    DownloadResponse,
    LoginRequest,
    Page[UserView],
    RegisterRequest,
    UploadRequest,
    UserView,
    ChatFrame,
    SocketEnvelope,
    WorkflowDsl,
    WorkflowEventDelta,
)


def generate_contract_artifacts(project_root: Path, output_root: Path) -> None:
    output_root.mkdir(parents=True, exist_ok=True)
    schemas = {
        model.__name__: model.model_json_schema(by_alias=True)
        for model in MODELS
    }
    workflow_path = output_root / "workflow-dsl-1.0.pydantic.schema.json"
    websocket_path = output_root / "websocket.schema.json"
    openapi_path = output_root / "openapi.json"
    _write_json(workflow_path, WorkflowDsl.model_json_schema(by_alias=True))
    _write_json(
        websocket_path,
        {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "oneOf": [
                ChatFrame.model_json_schema(by_alias=True),
                SocketEnvelope.model_json_schema(by_alias=True),
                WorkflowEventDelta.model_json_schema(by_alias=True),
            ],
        },
    )
    _write_json(
        openapi_path,
        {
            "openapi": "3.1.0",
            "info": {"title": "ShrimpCrab API Contracts", "version": "1.0.0"},
            "paths": {},
            "components": {"schemas": schemas},
        },
    )
    frontend_source = project_root / "next-lobster-platform/src/types/index.ts"
    tracked = (workflow_path, websocket_path, openapi_path)
    _write_json(
        output_root / "contract-manifest.json",
        {
            "frontendTypeSource": str(frontend_source.relative_to(project_root)),
            "frontendTypeSha256": _sha256(frontend_source),
            "generated": {
                path.name: _sha256(path)
                for path in tracked
            },
        },
    )


def verify_contract_artifacts(project_root: Path, output_root: Path) -> None:
    manifest_path = output_root / "contract-manifest.json"
    manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))
    frontend_source = project_root / str(manifest["frontendTypeSource"])
    if _sha256(frontend_source) != manifest["frontendTypeSha256"]:
        raise RuntimeError(
            "frontend TypeScript contracts changed; regenerate and review API artifacts"
        )
    for name, expected in manifest["generated"].items():
        if _sha256(output_root / name) != expected:
            raise RuntimeError(f"generated contract drift detected: {name}")


def _write_json(path: Path, value: Any) -> None:
    path.write_text(
        json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()
