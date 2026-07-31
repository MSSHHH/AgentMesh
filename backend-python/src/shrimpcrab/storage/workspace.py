"""Private workspace hydration, scanning, artifact upload, and retained cleanup."""

from __future__ import annotations

import fnmatch
import hashlib
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path

from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore, ObjectIdentity, ObjectMetadata
from shrimpcrab.storage.paths import (
    UnsafePathError,
    contained_destination,
    private_directory,
    validate_regular_file,
)
from shrimpcrab.storage.snapshots import SnapshotManifest, SnapshotStore

DEFAULT_IGNORES = (
    ".git",
    ".git/**",
    "node_modules",
    "node_modules/**",
    "__pycache__",
    "**/__pycache__/**",
    ".DS_Store",
)


@dataclass(frozen=True, slots=True)
class WorkspaceChange:
    path: str
    sha256: str
    size: int


@dataclass(frozen=True, slots=True)
class CollectedArtifact:
    path: str
    metadata: ObjectMetadata


class HydratedWorkspace:
    """A private directory whose cleanup is recoverable by design."""

    def __init__(self, path: Path, retained_root: Path) -> None:
        self.path = path
        self._retained_root = retained_root
        self._closed = False

    def retain(self) -> Path:
        if self._closed:
            raise RuntimeError("workspace is already retained")
        private_directory(self._retained_root)
        destination = self._retained_root / f"{self.path.name}-{uuid.uuid4().hex}"
        self.path.replace(destination)
        self._closed = True
        return destination

    def __enter__(self) -> HydratedWorkspace:
        return self

    def __exit__(self, *_: object) -> None:
        if not self._closed:
            self.retain()


class DurableWorkspaceStore:
    def __init__(
        self,
        artifacts: ArtifactStore,
        *,
        runtime_root: Path,
        ignored_paths: tuple[str, ...] = DEFAULT_IGNORES,
    ) -> None:
        self.artifacts = artifacts
        self.snapshots = SnapshotStore(artifacts)
        self.runtime_root = runtime_root.resolve()
        self.cache_root = self.runtime_root / "blob-cache"
        self.retained_root = self.runtime_root / "retained-workspaces"
        self.ignored_paths = ignored_paths
        private_directory(self.runtime_root)
        private_directory(self.cache_root)
        private_directory(self.retained_root)

    async def create_snapshot(
        self,
        principal: Principal,
        entries: dict[str, bytes],
        *,
        parent_snapshot_id: str | None = None,
    ) -> str:
        return await self.snapshots.create_snapshot(
            principal, entries, parent_snapshot_id=parent_snapshot_id
        )

    async def hydrate(
        self,
        principal: Principal,
        snapshot_id: str,
    ) -> HydratedWorkspace:
        manifest = await self.snapshots.get_manifest(principal, snapshot_id)
        workspace = self.runtime_root / f"workspace-{uuid.uuid4().hex}"
        private_directory(workspace)
        for entry in manifest.entries:
            blob_identity = ObjectIdentity(
                tenant_id=principal.user_id,
                namespace="workspace-blob",
                object_id=entry.object_id,
                version=1,
            )
            cache_path = self.cache_root / entry.sha256
            if not cache_path.is_file() or _sha256_file(cache_path) != entry.sha256:
                stored = await self.artifacts.get(principal, blob_identity)
                if hashlib.sha256(stored.content).hexdigest() != entry.sha256:
                    raise UnsafePathError("snapshot blob failed integrity validation")
                cache_path.write_bytes(stored.content)
                cache_path.chmod(0o600)
            destination = contained_destination(workspace, entry.path)
            private_directory(destination.parent)
            shutil.copyfile(cache_path, destination)
            destination.chmod(entry.mode & 0o700)
        return HydratedWorkspace(workspace, self.retained_root)

    def scan(
        self,
        workspace: Path,
        *,
        baseline: SnapshotManifest | None = None,
    ) -> tuple[WorkspaceChange, ...]:
        workspace = workspace.resolve()
        baseline_hashes = (
            {entry.path: entry.sha256 for entry in baseline.entries} if baseline else {}
        )
        changes: list[WorkspaceChange] = []
        for path in sorted(workspace.rglob("*")):
            relative = path.relative_to(workspace).as_posix()
            if self._ignored(relative):
                continue
            if path.is_dir():
                continue
            validate_regular_file(path, root=workspace)
            digest = _sha256_file(path)
            if baseline_hashes.get(relative) != digest:
                changes.append(
                    WorkspaceChange(path=relative, sha256=digest, size=path.stat().st_size)
                )
        return tuple(changes)

    async def collect_artifacts(
        self,
        principal: Principal,
        workspace: Path,
        changes: tuple[WorkspaceChange, ...],
    ) -> tuple[CollectedArtifact, ...]:
        collected: list[CollectedArtifact] = []
        for change in changes:
            path = contained_destination(workspace, change.path)
            validate_regular_file(path, root=workspace)
            content = path.read_bytes()
            if hashlib.sha256(content).hexdigest() != change.sha256:
                raise UnsafePathError("workspace changed during artifact collection")
            metadata = await self.artifacts.put(
                principal,
                namespace="workflow-artifact",
                content=content,
                content_type="application/octet-stream",
            )
            collected.append(CollectedArtifact(path=change.path, metadata=metadata))
        return tuple(collected)

    def _ignored(self, relative: str) -> bool:
        return any(fnmatch.fnmatch(relative, pattern) for pattern in self.ignored_paths)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
