"""Durable artifact and workspace storage boundaries."""

from shrimpcrab.storage.contracts import (
    ArtifactStore,
    ObjectIdentity,
    ObjectMetadata,
    StoredObject,
    WorkspaceStore,
)
from shrimpcrab.storage.local import LocalStore
from shrimpcrab.storage.s3 import S3Store

__all__ = [
    "ArtifactStore",
    "LocalStore",
    "ObjectIdentity",
    "ObjectMetadata",
    "S3Store",
    "StoredObject",
    "WorkspaceStore",
]
