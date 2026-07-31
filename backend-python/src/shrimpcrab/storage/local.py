"""Filesystem object store for local development with recoverable tombstones."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import (
    ObjectIdentity,
    ObjectIntegrityError,
    ObjectMetadata,
    ObjectNotFoundError,
    StoredObject,
)
from shrimpcrab.storage.identity import authorize, issue_identity
from shrimpcrab.storage.paths import contained_destination, private_directory


class LocalStore:
    """Content store whose public contract exposes only opaque identities."""

    def __init__(self, root: Path) -> None:
        self.root = root.resolve()
        private_directory(self.root)
        private_directory(self.root / ".retained")

    def _content_path(self, identity: ObjectIdentity) -> Path:
        return contained_destination(self.root, f"objects/{identity.object_key}/content")

    def _metadata_path(self, identity: ObjectIdentity) -> Path:
        return contained_destination(self.root, f"objects/{identity.object_key}/metadata.json")

    async def put(
        self,
        principal: Principal,
        *,
        namespace: str,
        content: bytes,
        content_type: str,
        object_id: str | None = None,
        version: int = 1,
    ) -> ObjectMetadata:
        identity = issue_identity(
            principal, namespace=namespace, object_id=object_id, version=version
        )
        content_path = self._content_path(identity)
        metadata_path = self._metadata_path(identity)
        private_directory(content_path.parent)
        digest = hashlib.sha256(content).hexdigest()
        metadata = ObjectMetadata(
            identity=identity,
            size=len(content),
            sha256=digest,
            content_type=content_type,
            created_at=datetime.now(UTC),
        )
        content_path.write_bytes(content)
        metadata_path.write_text(
            json.dumps(_metadata_dict(metadata), sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )
        return metadata

    async def get(
        self, principal: Principal, identity: ObjectIdentity
    ) -> StoredObject:
        metadata = await self.stat(principal, identity)
        if metadata.tombstoned:
            raise ObjectNotFoundError("object is no longer available")
        content = self._content_path(identity).read_bytes()
        return StoredObject(metadata=metadata, content=content)

    async def stat(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata:
        authorize(principal, identity)
        path = self._metadata_path(identity)
        if not path.is_file():
            raise ObjectNotFoundError("object does not exist")
        raw = json.loads(path.read_text(encoding="utf-8"))
        return _metadata_from_dict(identity, raw)

    async def tombstone(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata:
        current = await self.stat(principal, identity)
        tombstoned = ObjectMetadata(
            identity=current.identity,
            size=current.size,
            sha256=current.sha256,
            content_type=current.content_type,
            created_at=current.created_at,
            tombstoned=True,
        )
        self._metadata_path(identity).write_text(
            json.dumps(_metadata_dict(tombstoned), sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )
        return tombstoned

    async def verify(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata:
        stored = await self.get(principal, identity)
        actual = hashlib.sha256(stored.content).hexdigest()
        if actual != stored.metadata.sha256 or len(stored.content) != stored.metadata.size:
            raise ObjectIntegrityError("stored content failed integrity verification")
        return stored.metadata

    async def signed_download(
        self,
        principal: Principal,
        identity: ObjectIdentity,
        *,
        expires_seconds: int,
    ) -> str:
        await self.stat(principal, identity)
        if expires_seconds < 1:
            raise ValueError("expiry must be positive")
        return (
            f"/api/objects/{quote(identity.object_key, safe='')}"
            f"?expires={expires_seconds}"
        )


def _metadata_dict(metadata: ObjectMetadata) -> dict[str, object]:
    return {
        "size": metadata.size,
        "sha256": metadata.sha256,
        "contentType": metadata.content_type,
        "createdAt": metadata.created_at.isoformat(),
        "tombstoned": metadata.tombstoned,
    }


def _metadata_from_dict(
    identity: ObjectIdentity, raw: dict[str, object]
) -> ObjectMetadata:
    return ObjectMetadata(
        identity=identity,
        size=int(str(raw["size"])),
        sha256=str(raw["sha256"]),
        content_type=str(raw["contentType"]),
        created_at=datetime.fromisoformat(str(raw["createdAt"])),
        tombstoned=bool(raw.get("tombstoned", False)),
    )
