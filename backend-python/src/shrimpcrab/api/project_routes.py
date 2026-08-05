"""Project CRUD and immutable workspace snapshot routes."""

import asyncio
import io
import uuid
import zipfile
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Annotated, Any, Literal
from urllib.parse import quote, urlparse

from fastapi import (
    APIRouter,
    Depends,
    File,
    Form,
    HTTPException,
    Query,
    Response,
    UploadFile,
    status,
)
from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.api.dependencies import BearerPrincipal
from shrimpcrab.api.models import ApiModel
from shrimpcrab.config import JwtSettings
from shrimpcrab.memory.gateway import MemoryGateway, curation_request_from_outcome
from shrimpcrab.persistence.control_plane import Deliverable, Project
from shrimpcrab.persistence.jobs import JobRepository
from shrimpcrab.principal import Principal
from shrimpcrab.projects.import_service import collect_uploaded_entries, import_public_git
from shrimpcrab.storage.contracts import ArtifactStore, ObjectIdentity
from shrimpcrab.storage.paths import normalize_logical_path
from shrimpcrab.storage.snapshots import SnapshotManifest, SnapshotStore

SessionDependency = Callable[[], AsyncIterator[AsyncSession]]

PROJECT_FILE_IGNORED_DIRS = frozenset(
    {".git", ".hg", ".svn", ".next", ".openclaw", "build", "dist", "node_modules"}
)


def _build_project_file_tree(
    entries: list[Any],
    *,
    project_id: str,
    prefix: str = "",
) -> dict[str, Any]:
    """Build the product-owned ProjectFileTree shape consumed by the frontend.

    The legacy TypeScript backend exposes:
      {"projectId", "root": {name, path, relativePath, isDirectory,
       size, modifiedAt, children[]}, "truncated", "totalEntries"}
    """

    def node(name: str, full_path: str, *, is_dir: bool, size: int = 0) -> dict[str, Any]:
        return {
            "name": name,
            "path": full_path,
            "relativePath": full_path,
            "isDirectory": is_dir,
            "size": size,
            "modifiedAt": "",
            "children": [] if is_dir else None,
        }

    nodes: dict[str, dict[str, Any]] = {}
    total = 0
    for entry in sorted(entries, key=lambda item: item.path):
        rel = entry.path
        if prefix and not (rel == prefix or rel.startswith(prefix + "/")):
            continue
        if rel == prefix:
            continue
        parts = rel.split("/")
        if any(part in PROJECT_FILE_IGNORED_DIRS for part in parts[:-1]):
            continue
        if ".openclaw-project.json" in parts:
            continue
        total += 1
        parent: dict[str, Any] | None = None
        current_path = ""
        for index, part in enumerate(parts):
            current_path = f"{current_path}/{part}" if current_path else part
            if current_path not in nodes:
                is_last = index == len(parts) - 1
                nodes[current_path] = node(
                    part,
                    current_path,
                    is_dir=not is_last,
                    size=entry.size if is_last else 0,
                )
            current_node = nodes[current_path]
            if parent is not None:
                siblings = parent.setdefault("children", [])
                if current_node not in siblings:
                    siblings.append(current_node)
            parent = current_node

    if prefix:
        root_node = nodes.get(prefix)
        if root_node is None:
            root_node = node(prefix.rsplit("/", 1)[-1], prefix, is_dir=True)
    else:
        root_node = node("", "", is_dir=True)
        root_node["children"] = [
            child
            for child in nodes.values()
            if "/" not in child["relativePath"]
        ]

    return {
        "projectId": project_id,
        "root": root_node,
        "truncated": False,
        "totalEntries": total,
    }


class ProjectRequest(ApiModel):
    name: str = Field(min_length=1, max_length=200)
    description: str = ""
    notes: str = ""
    icon: str = "/project-icons/folder-blue.svg"
    team_ids: list[str] = Field(default_factory=list)
    agent_ids: list[str] = Field(default_factory=list)
    gantt_enabled: bool = False
    gantt_plan: list[dict[str, Any]] = Field(default_factory=list)
    git_remote: str = ""
    git_branch: str = "main"
    mcp_servers: list[dict[str, Any]] = Field(default_factory=list)


class ProjectUpdate(ApiModel):
    name: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = None
    notes: str | None = None
    icon: str | None = None
    team_ids: list[str] | None = None
    agent_ids: list[str] | None = None
    gantt_enabled: bool | None = None
    gantt_plan: list[dict[str, Any]] | None = None
    git_remote: str | None = None
    git_branch: str | None = None
    mcp_servers: list[dict[str, Any]] | None = None


class GitProjectImportRequest(ApiModel):
    name: str = Field(default="", max_length=200)
    description: str = Field(default="", max_length=10_000)
    icon: str = "/project-icons/folder-blue.svg"
    git_remote: str = Field(min_length=1, max_length=2_000)
    git_branch: str = Field(default="main", max_length=255)
    team_ids: list[str] = Field(default_factory=list)
    agent_ids: list[str] = Field(default_factory=list)


class RenameFileRequest(ApiModel):
    path: str = Field(min_length=1)
    name: str = Field(min_length=1)


class DeleteFileRequest(ApiModel):
    path: str = Field(min_length=1)


class DeliverableReview(ApiModel):
    status: Literal["accepted", "revision"]


def create_project_router(
    session_dependency: SessionDependency,
    *,
    jwt_settings: JwtSettings,
    artifacts: ArtifactStore,
    memory_gateway: MemoryGateway | None = None,
    max_upload_bytes: int = 512 * 1024 * 1024,
    max_import_entries: int = 10_000,
    import_timeout_seconds: int = 180,
) -> APIRouter:
    router = APIRouter(prefix="/api/projects", tags=["projects"])
    authenticate = BearerPrincipal(jwt_settings)
    snapshots = SnapshotStore(artifacts)

    @router.get("")
    async def list_projects(
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        rows = list(
            (
                await session.scalars(
                    select(Project)
                    .where(
                        Project.user_id == principal.user_id,
                        Project.status != "archived",
                    )
                    .order_by(Project.last_opened_at.desc().nullslast(), Project.updated_at.desc())
                )
            ).all()
        )
        return {"projects": [_project_view(row) for row in rows]}

    @router.post("", status_code=status.HTTP_201_CREATED)
    async def create_project(
        request: ProjectRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        now = datetime.now(UTC)
        snapshot_id = await snapshots.create_snapshot(principal, {})
        row = Project(
            id=uuid.uuid4().hex,
            user_id=principal.user_id,
            name=request.name.strip(),
            description=request.description,
            notes=request.notes,
            icon=request.icon,
            workspace_snapshot_id=snapshot_id,
            team_ids=request.team_ids,
            agent_ids=request.agent_ids,
            gantt_enabled=request.gantt_enabled,
            gantt_plan=request.gantt_plan,
            git_remote=request.git_remote,
            git_branch=request.git_branch,
            git_commit="",
            mcp_servers=request.mcp_servers,
            status="active",
            last_opened_at=now,
            created_at=now,
            updated_at=now,
        )
        session.add(row)
        await session.flush()
        return {"project": _project_view(row)}

    @router.post("/import/folder", status_code=status.HTTP_201_CREATED)
    async def import_folder_project(
        name: Annotated[str, Form(min_length=1, max_length=200)],
        files: Annotated[list[UploadFile], File(...)],
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        description: Annotated[str, Form(max_length=10_000)] = "",
        icon: Annotated[str, Form(max_length=500)] = "/project-icons/folder-blue.svg",
    ) -> dict[str, Any]:
        uploaded: list[tuple[str, bytes]] = []
        total = 0
        for item in files:
            filename = item.filename or ""
            content = await item.read(max_upload_bytes + 1)
            total += len(content)
            if total > max_upload_bytes:
                raise HTTPException(
                    status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
                    f"项目大小不能超过 {max_upload_bytes} 字节",
                )
            uploaded.append((filename, content))
        try:
            entries = collect_uploaded_entries(
                uploaded,
                max_entries=max_import_entries,
                max_bytes=max_upload_bytes,
            )
        except ValueError as error:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, str(error)) from error
        row = await _create_imported_project(
            snapshots,
            session,
            principal,
            entries=entries,
            name=name,
            description=description,
            icon=icon,
            team_ids=[],
            agent_ids=[],
            git_remote="",
            git_branch="main",
            git_commit="",
        )
        await _enqueue_snapshot_memory(
            memory_gateway, principal, row, operation="import:folder"
        )
        return {"project": _project_view(row)}

    @router.post("/import/git", status_code=status.HTTP_201_CREATED)
    async def import_git_project(
        request: GitProjectImportRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        try:
            imported = await asyncio.wait_for(
                asyncio.to_thread(
                    import_public_git,
                    request.git_remote,
                    branch=request.git_branch,
                    max_entries=max_import_entries,
                    max_bytes=max_upload_bytes,
                    timeout_seconds=import_timeout_seconds,
                ),
                timeout=import_timeout_seconds + 5,
            )
        except (TimeoutError, ValueError) as error:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, str(error)) from error
        project_name = request.name.strip() or _git_project_name(imported.remote)
        if not project_name:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "无法从仓库地址推断项目名称")
        row = await _create_imported_project(
            snapshots,
            session,
            principal,
            entries=imported.entries,
            name=project_name,
            description=request.description,
            icon=request.icon,
            team_ids=request.team_ids,
            agent_ids=request.agent_ids,
            git_remote=imported.remote,
            git_branch=imported.branch,
            git_commit=imported.commit,
        )
        await _enqueue_snapshot_memory(
            memory_gateway, principal, row, operation="import:git"
        )
        return {"project": _project_view(row)}

    @router.get("/{project_id}/deliverables")
    async def deliverables(
        project_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        await _owned_project(session, principal, project_id)
        rows = list(
            (
                await session.scalars(
                    select(Deliverable)
                    .where(
                        Deliverable.user_id == principal.user_id,
                        Deliverable.project_id == project_id,
                    )
                    .order_by(Deliverable.created_at, Deliverable.id)
                )
            ).all()
        )
        return {"deliverables": [_deliverable_view(row) for row in rows]}

    @router.patch("/{project_id}/deliverables/{deliverable_id}")
    async def review_deliverable(
        project_id: str,
        deliverable_id: str,
        request: DeliverableReview,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        await _owned_project(session, principal, project_id)
        row = await session.scalar(
            select(Deliverable).where(
                Deliverable.id == deliverable_id,
                Deliverable.user_id == principal.user_id,
                Deliverable.project_id == project_id,
            )
        )
        if row is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "交付物不存在")
        row.status = request.status
        row.updated_at = datetime.now(UTC)
        await session.flush()
        if memory_gateway is not None:
            content = f"Deliverable {row.id} review status: {request.status}"
            await memory_gateway.enqueue(
                principal,
                curation_request_from_outcome(
                    principal,
                    project_id=project_id,
                    execution_id=f"review:{row.id}:{request.status}",
                    content=content,
                    source_type="user_confirmation",
                ),
            )
        return {"deliverable": _deliverable_view(row)}

    @router.get("/{project_id}/files")
    async def list_files(
        project_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        path: Annotated[str | None, Query()] = None,
    ) -> dict[str, Any]:
        project = await _owned_project(session, principal, project_id)
        manifest = await _manifest(snapshots, principal, project)
        prefix = normalize_logical_path(path) + "/" if path else ""
        tree = _build_project_file_tree(
            manifest.entries,
            project_id=project_id,
            prefix=prefix.rstrip("/"),
        )
        return {"tree": tree}

    @router.get("/{project_id}/files/content")
    async def file_content(
        project_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        path: Annotated[str, Query(min_length=1)],
    ) -> dict[str, Any]:
        project = await _owned_project(session, principal, project_id)
        normalized, content = await _file(
            snapshots, artifacts, principal, project, path
        )
        return {
            "file": {
                "path": normalized,
                "content": content.decode("utf-8"),
                "size": len(content),
            }
        }

    @router.get("/{project_id}/files/download")
    async def download_file(
        project_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
        path: Annotated[str, Query(min_length=1)],
    ) -> Response:
        project = await _owned_project(session, principal, project_id)
        normalized, content = await _file(
            snapshots, artifacts, principal, project, path
        )
        return Response(
            content=content,
            media_type="application/octet-stream",
            headers={
                "Content-Disposition": (
                    f'attachment; filename="{normalized.rsplit("/", 1)[-1]}"'
                )
            },
        )

    @router.get("/{project_id}/files/archive")
    async def archive_files(
        project_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> Response:
        project = await _owned_project(session, principal, project_id)
        manifest = await _manifest(snapshots, principal, project)
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            for entry in manifest.entries:
                stored = await artifacts.get(
                    principal,
                    ObjectIdentity(
                        principal.user_id,
                        "workspace-blob",
                        entry.object_id,
                        1,
                    ),
                )
                archive.writestr(entry.path, stored.content)
        # Non-ASCII project names must not break HTTP header encoding:
        # provide an ASCII fallback plus an RFC 5987 encoded filename.
        ascii_name = project.name.encode("ascii", "ignore").decode()
        safe_name = (
            "".join(c for c in ascii_name if c.isalnum() or c in "._-").strip("._-")
            or "project"
        )
        return Response(
            buffer.getvalue(),
            media_type="application/zip",
            headers={
                "Content-Disposition": (
                    f'attachment; filename="{safe_name}.zip"; '
                    f"filename*=UTF-8''{quote(project.name + '.zip')}"
                ),
                "X-OpenClaw-File-Count": str(len(manifest.entries)),
            },
        )

    @router.patch("/{project_id}/files")
    async def rename_file(
        project_id: str,
        request: RenameFileRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        project = await _owned_project(session, principal, project_id)
        entries = await _workspace_entries(
            snapshots, artifacts, principal, project
        )
        old = normalize_logical_path(request.path)
        parent = old.rsplit("/", 1)[0] if "/" in old else ""
        new = normalize_logical_path(
            f"{parent}/{request.name}" if parent else request.name
        )
        if old not in entries:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "文件不存在")
        if new in entries:
            raise HTTPException(status.HTTP_400_BAD_REQUEST, "目标文件已存在")
        entries[new] = entries.pop(old)
        project.workspace_snapshot_id = await snapshots.create_snapshot(
            principal,
            entries,
            parent_snapshot_id=project.workspace_snapshot_id,
        )
        project.updated_at = datetime.now(UTC)
        await _enqueue_snapshot_memory(
            memory_gateway, principal, project, operation=f"rename:{old}:{new}"
        )
        return {"file": {"path": new, "name": request.name}}

    @router.delete("/{project_id}/files")
    async def retain_deleted_file(
        project_id: str,
        request: DeleteFileRequest,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        project = await _owned_project(session, principal, project_id)
        entries = await _workspace_entries(
            snapshots, artifacts, principal, project
        )
        normalized = normalize_logical_path(request.path)
        if normalized not in entries:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "文件不存在")
        entries.pop(normalized)
        # Old snapshot remains recoverable; only the new project head changes.
        project.workspace_snapshot_id = await snapshots.create_snapshot(
            principal,
            entries,
            parent_snapshot_id=project.workspace_snapshot_id,
        )
        project.updated_at = datetime.now(UTC)
        await _enqueue_snapshot_memory(
            memory_gateway, principal, project, operation=f"delete:{normalized}"
        )
        return {"success": True}

    @router.get("/{project_id}")
    async def get_project(
        project_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        return {
            "project": _project_view(
                await _owned_project(session, principal, project_id)
            )
        }

    @router.patch("/{project_id}")
    async def update_project(
        project_id: str,
        request: ProjectUpdate,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_project(session, principal, project_id)
        for field in request.model_fields_set:
            value = getattr(request, field)
            if field == "name" and isinstance(value, str):
                value = value.strip()
            setattr(row, field, value)
        row.updated_at = datetime.now(UTC)
        await session.flush()
        return {"project": _project_view(row)}

    @router.post("/{project_id}/open")
    async def open_project(
        project_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, Any]:
        row = await _owned_project(session, principal, project_id)
        row.last_opened_at = datetime.now(UTC)
        row.updated_at = row.last_opened_at
        await session.flush()
        return {"project": _project_view(row)}

    @router.delete("/{project_id}")
    async def archive_project(
        project_id: str,
        principal: Annotated[Principal, Depends(authenticate)],
        session: Annotated[AsyncSession, Depends(session_dependency)],
    ) -> dict[str, bool]:
        row = await _owned_project(session, principal, project_id)
        row.status = "archived"
        row.updated_at = datetime.now(UTC)
        await JobRepository(session).enqueue(
            principal,
            queue="memory",
            kind="project-delete",
            payload={"projectId": row.id, "userId": principal.user_id},
            max_attempts=10,
        )
        return {"success": True}

    return router


async def _create_imported_project(
    snapshots: SnapshotStore,
    session: AsyncSession,
    principal: Principal,
    *,
    entries: dict[str, bytes],
    name: str,
    description: str,
    icon: str,
    team_ids: list[str],
    agent_ids: list[str],
    git_remote: str,
    git_branch: str,
    git_commit: str,
) -> Project:
    clean_name = name.strip()
    if not clean_name:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "项目名称不能为空")
    snapshot_id = await snapshots.create_snapshot(principal, entries)
    now = datetime.now(UTC)
    row = Project(
        id=uuid.uuid4().hex,
        user_id=principal.user_id,
        name=clean_name,
        description=description,
        notes="",
        icon=icon,
        workspace_snapshot_id=snapshot_id,
        team_ids=team_ids,
        agent_ids=agent_ids,
        gantt_enabled=False,
        gantt_plan=[],
        git_remote=git_remote,
        git_branch=git_branch,
        git_commit=git_commit,
        mcp_servers=[],
        status="active",
        last_opened_at=now,
        created_at=now,
        updated_at=now,
    )
    session.add(row)
    await session.flush()
    return row


def _git_project_name(remote: str) -> str:
    path = urlparse(remote).path.rstrip("/")
    name = path.rsplit("/", 1)[-1] if path else ""
    return name.removesuffix(".git").strip()


async def _owned_project(
    session: AsyncSession,
    principal: Principal,
    project_id: str,
) -> Project:
    row = await session.scalar(
        select(Project).where(
            Project.id == project_id,
            Project.user_id == principal.user_id,
            Project.status != "archived",
        )
    )
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "项目不存在")
    return row


async def _manifest(
    snapshots: SnapshotStore,
    principal: Principal,
    project: Project,
) -> SnapshotManifest:
    if project.workspace_snapshot_id is None:
        project.workspace_snapshot_id = await snapshots.create_snapshot(principal, {})
    return await snapshots.get_manifest(principal, project.workspace_snapshot_id)


async def _workspace_entries(
    snapshots: SnapshotStore,
    artifacts: ArtifactStore,
    principal: Principal,
    project: Project,
) -> dict[str, bytes]:
    manifest = await _manifest(snapshots, principal, project)
    entries: dict[str, bytes] = {}
    for entry in manifest.entries:
        stored = await artifacts.get(
            principal,
            ObjectIdentity(
                principal.user_id,
                "workspace-blob",
                entry.object_id,
                1,
            ),
        )
        entries[entry.path] = stored.content
    return entries


async def _file(
    snapshots: SnapshotStore,
    artifacts: ArtifactStore,
    principal: Principal,
    project: Project,
    path: str,
) -> tuple[str, bytes]:
    normalized = normalize_logical_path(path)
    entries = await _workspace_entries(snapshots, artifacts, principal, project)
    content = entries.get(normalized)
    if content is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "文件不存在")
    return normalized, content


def _project_view(row: Project) -> dict[str, Any]:
    return {
        "id": row.id,
        "userId": row.user_id,
        "name": row.name,
        "description": row.description,
        "notes": row.notes,
        "icon": row.icon,
        # Legacy clients require a displayable path. This is a logical object-store
        # namespace, never a host filesystem path.
        "workspacePath": f"projects/{row.id}",
        "workspaceSnapshotId": row.workspace_snapshot_id,
        "teamIds": row.team_ids,
        "agentIds": row.agent_ids,
        "ganttEnabled": row.gantt_enabled,
        "ganttPlan": row.gantt_plan,
        "gitRemote": row.git_remote,
        "gitBranch": row.git_branch,
        "gitCommit": row.git_commit or "",
        "mcpServers": row.mcp_servers,
        "status": row.status,
        "lastOpenedAt": row.last_opened_at.isoformat() if row.last_opened_at else None,
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


def _deliverable_view(row: Deliverable) -> dict[str, Any]:
    return {
        "id": row.id,
        "projectId": row.project_id,
        "executionId": row.execution_id,
        "nodeId": row.node_id,
        "agentName": row.agent_name,
        "objectKey": row.object_key,
        "kind": row.kind,
        "status": row.status,
        "createdAt": row.created_at.isoformat(),
        "updatedAt": row.updated_at.isoformat(),
    }


async def _enqueue_snapshot_memory(
    gateway: MemoryGateway | None,
    principal: Principal,
    project: Project,
    *,
    operation: str,
) -> None:
    snapshot_id = project.workspace_snapshot_id
    if gateway is None or snapshot_id is None:
        return
    content = f"Project workspace snapshot {snapshot_id}; operation={operation}"
    await gateway.enqueue(
        principal,
        curation_request_from_outcome(
            principal,
            project_id=project.id,
            execution_id=f"artifact:{project.id}:{snapshot_id}:{operation}",
            content=content,
            source_type="artifact",
        ),
    )
