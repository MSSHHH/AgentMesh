"""Import legacy workspaces and artifacts into immutable object snapshots."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from pathlib import Path

from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore
from shrimpcrab.storage.paths import normalize_logical_path
from shrimpcrab.storage.snapshots import SnapshotStore


class WorkspaceImportError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class WorkspaceImportResult:
    snapshot_id: str
    file_count: int
    byte_count: int
    manifest_sha256: str


async def import_workspace(
    principal: Principal,
    source: Path,
    artifacts: ArtifactStore,
    *,
    max_files: int = 10_000,
    max_bytes: int = 2 * 1024 * 1024 * 1024,
) -> WorkspaceImportResult:
    entries, total = await asyncio.to_thread(
        _read_entries,
        source,
        max_files,
        max_bytes,
    )
    snapshots = SnapshotStore(artifacts)
    snapshot_id = await snapshots.create_snapshot(principal, entries)
    manifest = await snapshots.get_manifest(principal, snapshot_id)
    digest = hashlib.sha256(manifest.canonical_bytes()).hexdigest()
    for entry in manifest.entries:
        if hashlib.sha256(entries[entry.path]).hexdigest() != entry.sha256:
            raise WorkspaceImportError("workspace content hash mismatch")
    return WorkspaceImportResult(snapshot_id, len(entries), total, digest)


def _read_entries(
    source: Path,
    max_files: int,
    max_bytes: int,
) -> tuple[dict[str, bytes], int]:
    root = source.resolve(strict=True)
    if not root.is_dir():
        raise WorkspaceImportError("workspace source must be a directory")
    entries: dict[str, bytes] = {}
    total = 0
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise WorkspaceImportError("workspace symlinks are not imported")
        if not path.is_file():
            continue
        if len(entries) >= max_files:
            raise WorkspaceImportError("workspace file limit exceeded")
        relative = normalize_logical_path(path.relative_to(root).as_posix())
        content = path.read_bytes()
        total += len(content)
        if total > max_bytes:
            raise WorkspaceImportError("workspace byte limit exceeded")
        entries[relative] = content
    return entries, total
