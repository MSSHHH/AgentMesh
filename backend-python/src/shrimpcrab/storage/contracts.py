"""Provider-independent storage contracts and safe public value objects."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from shrimpcrab.principal import Principal


class ObjectNotFoundError(LookupError):
    """The object does not exist or is not visible to the caller."""


class ObjectIntegrityError(RuntimeError):
    """Stored content does not match its authoritative digest."""


class ObjectAuthorizationError(PermissionError):
    """A caller attempted to cross a tenant boundary."""


@dataclass(frozen=True, slots=True)
class ObjectIdentity:
    """Opaque server-issued identity; never a caller-controlled host path."""

    tenant_id: str
    namespace: str
    object_id: str
    version: int

    @property
    def object_key(self) -> str:
        return f"{self.tenant_id}/{self.namespace}/{self.object_id}/v{self.version}"


@dataclass(frozen=True, slots=True)
class ObjectMetadata:
    identity: ObjectIdentity
    size: int
    sha256: str
    content_type: str
    created_at: datetime
    tombstoned: bool = False


@dataclass(frozen=True, slots=True)
class StoredObject:
    metadata: ObjectMetadata
    content: bytes


class ArtifactStore(Protocol):
    async def put(
        self,
        principal: Principal,
        *,
        namespace: str,
        content: bytes,
        content_type: str,
        object_id: str | None = None,
        version: int = 1,
    ) -> ObjectMetadata: ...

    async def get(
        self, principal: Principal, identity: ObjectIdentity
    ) -> StoredObject: ...

    async def stat(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata: ...

    async def tombstone(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata: ...

    async def verify(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata: ...

    async def signed_download(
        self,
        principal: Principal,
        identity: ObjectIdentity,
        *,
        expires_seconds: int,
    ) -> str: ...


class WorkspaceStore(Protocol):
    async def create_snapshot(
        self,
        principal: Principal,
        entries: dict[str, bytes],
        *,
        parent_snapshot_id: str | None = None,
    ) -> str: ...

    async def hydrate(
        self,
        principal: Principal,
        snapshot_id: str,
    ) -> object: ...
