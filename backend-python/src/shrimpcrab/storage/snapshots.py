"""Immutable, content-addressed workspace snapshot manifests."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore, ObjectIdentity, ObjectNotFoundError
from shrimpcrab.storage.paths import normalize_logical_path


@dataclass(frozen=True, slots=True)
class SnapshotEntry:
    path: str
    object_id: str
    sha256: str
    size: int
    mode: int = 0o600


@dataclass(frozen=True, slots=True)
class SnapshotManifest:
    snapshot_id: str
    tenant_id: str
    parent_snapshot_id: str | None
    entries: tuple[SnapshotEntry, ...]
    created_at: datetime

    def canonical_bytes(self) -> bytes:
        payload = {
            "snapshotId": self.snapshot_id,
            "tenantId": self.tenant_id,
            "parentSnapshotId": self.parent_snapshot_id,
            "entries": [asdict(entry) for entry in self.entries],
            "createdAt": self.created_at.isoformat(),
        }
        return json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()


class SnapshotStore:
    def __init__(self, artifacts: ArtifactStore) -> None:
        self.artifacts = artifacts

    async def create_snapshot(
        self,
        principal: Principal,
        entries: dict[str, bytes],
        *,
        parent_snapshot_id: str | None = None,
    ) -> str:
        normalized: list[tuple[str, bytes]] = []
        for raw_path, content in entries.items():
            normalized.append((normalize_logical_path(raw_path), content))
        if len({path for path, _ in normalized}) != len(normalized):
            raise ValueError("snapshot contains duplicate normalized paths")
        snapshot_entries: list[SnapshotEntry] = []
        for path, content in sorted(normalized):
            digest = hashlib.sha256(content).hexdigest()
            await self.artifacts.put(
                principal,
                namespace="workspace-blob",
                object_id=digest,
                content=content,
                content_type="application/octet-stream",
            )
            snapshot_entries.append(
                SnapshotEntry(
                    path=path,
                    object_id=digest,
                    sha256=digest,
                    size=len(content),
                )
            )
        identity_material = json.dumps(
            {
                "tenantId": principal.user_id,
                "parentSnapshotId": parent_snapshot_id,
                "entries": [asdict(entry) for entry in snapshot_entries],
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        snapshot_id = hashlib.sha256(identity_material).hexdigest()
        manifest = SnapshotManifest(
            snapshot_id=snapshot_id,
            tenant_id=principal.user_id,
            parent_snapshot_id=parent_snapshot_id,
            entries=tuple(snapshot_entries),
            created_at=datetime.now(UTC),
        )
        await self.artifacts.put(
            principal,
            namespace="workspace-manifest",
            object_id=snapshot_id,
            content=manifest.canonical_bytes(),
            content_type="application/vnd.shrimpcrab.workspace-manifest+json",
        )
        return snapshot_id

    async def get_manifest(
        self, principal: Principal, snapshot_id: str
    ) -> SnapshotManifest:
        identity = ObjectIdentity(
            tenant_id=principal.user_id,
            namespace="workspace-manifest",
            object_id=snapshot_id,
            version=1,
        )
        try:
            stored = await self.artifacts.get(principal, identity)
        except ObjectNotFoundError:
            raise ObjectNotFoundError("workspace snapshot does not exist") from None
        raw = json.loads(stored.content)
        if raw["tenantId"] != principal.user_id or raw["snapshotId"] != snapshot_id:
            raise ObjectNotFoundError("workspace snapshot does not exist")
        return SnapshotManifest(
            snapshot_id=raw["snapshotId"],
            tenant_id=raw["tenantId"],
            parent_snapshot_id=raw.get("parentSnapshotId"),
            entries=tuple(SnapshotEntry(**entry) for entry in raw["entries"]),
            created_at=datetime.fromisoformat(raw["createdAt"]),
        )
