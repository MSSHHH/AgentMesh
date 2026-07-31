"""Safe JSON/base64 Agent folder and ZIP import compatibility routes."""

import base64
import binascii
import json
import re
import uuid
import zipfile
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from io import BytesIO
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import Field
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.api.transfers import TransferService
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import Agent
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore
from shrimpcrab.storage.paths import UnsafePathError, normalize_logical_path
from shrimpcrab.storage.snapshots import SnapshotStore

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]
_PLATFORM = re.compile(r"^(codex|claude-code|opencode|openclaw|hermes|coze|unknown)$")


class FolderFile(ApiModel):
    path: str
    content: str


class UploadRequest(ApiModel):
    name: str | None = Field(default=None, max_length=200)
    publish_to_market: bool = False
    defer_market_publish: bool = False
    upload_type: Literal["folder", "zip"] = "zip"
    agent_type: str = "unknown"
    description: str | None = None
    avatar: str | None = None
    file: str | None = None
    file_name: str | None = None
    files: list[FolderFile] = Field(default_factory=list)


def create_upload_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
    artifacts: ArtifactStore,
    max_upload_bytes: int,
) -> APIRouter:
    router = APIRouter(prefix="/api/upload", tags=["upload"])
    authenticate = BearerPrincipal(jwt_settings)
    snapshots = SnapshotStore(artifacts)
    transfers = TransferService(
        artifacts,
        max_upload_bytes=max_upload_bytes,
        max_archive_entries=1_000,
        max_archive_uncompressed_bytes=max_upload_bytes,
    )

    @router.get("/template")
    async def template(
        _principal: Annotated[Principal, Depends(authenticate)],
    ) -> dict[str, Any]:
        return {
            "template": {
                "schemaVersion": "1.0",
                "name": "my-agent",
                "version": "1.0.0",
                "description": "可选: 上传文件夹时不需要此文件",
            },
            "note": "manifest.json 为可选项; 文件会进入不可变 workspace snapshot",
        }

    @router.post("")
    async def upload(
        body: UploadRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        if body.name is None or not body.name.strip():
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "请提供 Agent 名称")
        if not _PLATFORM.fullmatch(body.agent_type):
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "不支持的 Agent 类型")
        try:
            entries = (
                _folder_entries(body.files, max_upload_bytes=max_upload_bytes)
                if body.upload_type == "folder"
                else _zip_entries(
                    body.file,
                    transfers=transfers,
                    max_upload_bytes=max_upload_bytes,
                )
            )
        except (ValueError, binascii.Error, zipfile.BadZipFile, UnsafePathError) as error:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, str(error)) from error
        manifest = _manifest(entries, body.name, body.agent_type, body.description)
        snapshot_id = await snapshots.create_snapshot(principal, entries)
        now = datetime.now(UTC)
        agent_id = uuid.uuid4().hex
        agent_key = _agent_key(body.name, agent_id)
        row = Agent(
            id=agent_id,
            user_id=principal.user_id,
            source_version=str(manifest.get("version", "1.0.0")),
            name=body.name.strip(),
            description=str(manifest.get("description", "")),
            avatar_object_key=_bounded_avatar(body.avatar),
            agent_key=agent_key,
            workspace_snapshot_id=snapshot_id,
            baseline_snapshot_id=snapshot_id,
            status="idle",
            manifest=manifest,
            tags=[
                str(item)
                for item in manifest.get("capabilities", [])
                if isinstance(item, str)
            ],
            conversation_count=0,
            total_messages=0,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        await session.flush()
        publish_deferred = body.publish_to_market or body.defer_market_publish
        return {
            "success": True,
            "uploadType": body.upload_type,
            "agentId": row.id,
            "agentKey": row.agent_key,
            "workspaceSnapshotId": snapshot_id,
            "fileCount": len(entries),
            "agentType": body.agent_type,
            "publishedToMarket": False,
            "publishDeferred": publish_deferred,
            "marketAgentId": None,
        }

    return router


def _folder_entries(
    files: list[FolderFile], *, max_upload_bytes: int
) -> dict[str, bytes]:
    if not files:
        raise ValueError("请选择要上传的文件夹")
    if len(files) > 1_000:
        raise ValueError("文件数量过多, 最多 1000 个文件")
    entries: dict[str, bytes] = {}
    total = 0
    for item in files:
        path = normalize_logical_path(item.path)
        try:
            content = base64.b64decode(item.content, validate=True)
        except (ValueError, binascii.Error) as error:
            raise ValueError(f"文件不是合法 base64: {path}") from error
        total += len(content)
        if total > max_upload_bytes:
            raise ValueError("上传内容超过配置限制")
        if path in entries:
            raise ValueError(f"重复文件路径: {path}")
        entries[path] = content
    return _strip_common_root(entries)


def _zip_entries(
    encoded: str | None,
    *,
    transfers: TransferService,
    max_upload_bytes: int,
) -> dict[str, bytes]:
    if not encoded:
        raise ValueError("请提供 zip 文件或选择文件夹上传")
    content = base64.b64decode(encoded, validate=True)
    if len(content) > max_upload_bytes:
        raise ValueError("压缩包超过配置限制")
    safe_names = transfers.inspect_zip(content)
    entries: dict[str, bytes] = {}
    with zipfile.ZipFile(BytesIO(content)) as archive:
        for info, safe_name in zip(archive.infolist(), safe_names, strict=True):
            if info.is_dir():
                continue
            entries[safe_name] = archive.read(info)
    if not entries:
        raise ValueError("压缩包不包含文件")
    return _strip_common_root(entries)


def _strip_common_root(entries: dict[str, bytes]) -> dict[str, bytes]:
    parts = [path.split("/") for path in entries]
    if parts and all(len(item) > 1 and item[0] == parts[0][0] for item in parts):
        prefix = f"{parts[0][0]}/"
        return {path.removeprefix(prefix): content for path, content in entries.items()}
    return entries


def _manifest(
    entries: dict[str, bytes],
    name: str,
    agent_type: str,
    description: str | None,
) -> dict[str, Any]:
    manifest: dict[str, Any] = {}
    for path, content in entries.items():
        if path.rsplit("/", 1)[-1].lower() not in {
            "manifest.json",
            "agent.manifest.json",
        }:
            continue
        try:
            value = json.loads(content)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ValueError(f"Agent manifest 无效: {path}") from error
        if not isinstance(value, dict):
            raise ValueError("Agent manifest 必须是 JSON 对象")
        manifest = value
        break
    result = {
        "schemaVersion": str(manifest.get("schemaVersion", "1.0")),
        "name": name.strip(),
        "version": str(manifest.get("version", "1.0.0")),
        "description": description
        if description is not None
        else str(manifest.get("description", f"用户上传的 Agent: {name.strip()}")),
        "entrypoint": {
            **(
                manifest.get("entrypoint", {})
                if isinstance(manifest.get("entrypoint"), dict)
                else {}
            ),
            "type": agent_type,
        },
        "capabilities": manifest.get("capabilities", ["chat"]),
        "import": {"validated": True, "fileCount": len(entries)},
    }
    return result


def _agent_key(name: str, agent_id: str) -> str:
    stem = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-") or "agent"
    return f"{stem[:180]}-{agent_id[:8]}"


def _bounded_avatar(value: str | None) -> str | None:
    if not value:
        return None
    return value if len(value) <= 750_000 else None
