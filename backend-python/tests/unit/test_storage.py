"""Artifact and workspace storage contract tests."""

from __future__ import annotations

import io
import os
import stat
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.control_plane import Project
from shrimpcrab.persistence.durability_models import BackgroundJob, OutboxEvent
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import (
    ObjectAuthorizationError,
    ObjectIntegrityError,
    ObjectNotFoundError,
)
from shrimpcrab.storage.deletion import ProjectDeletionOrchestrator
from shrimpcrab.storage.identity import issue_identity
from shrimpcrab.storage.local import LocalStore
from shrimpcrab.storage.paths import (
    UnsafePathError,
    contained_destination,
    normalize_logical_path,
    validate_archive_member,
    validate_regular_file,
)
from shrimpcrab.storage.s3 import S3Store
from shrimpcrab.storage.workspace import DurableWorkspaceStore


class FakeS3:
    def __init__(self) -> None:
        self.objects: dict[str, dict[str, Any]] = {}
        self.uploads: dict[str, dict[str, Any]] = {}
        self.aborted: list[str] = []
        self.fail_puts = 0

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        if self.fail_puts:
            self.fail_puts -= 1
            raise ConnectionError("transient")
        self.objects[kwargs["Key"]] = {
            "Body": bytes(kwargs["Body"]),
            "ContentType": kwargs["ContentType"],
            "Metadata": dict(kwargs["Metadata"]),
        }
        return {}

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        return {"Body": io.BytesIO(self.objects[kwargs["Key"]]["Body"])}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        obj = self.objects[kwargs["Key"]]
        return {
            "ContentLength": len(obj["Body"]),
            "ContentType": obj["ContentType"],
            "Metadata": obj["Metadata"],
            "LastModified": datetime.now(UTC),
        }

    def create_multipart_upload(self, **kwargs: Any) -> dict[str, Any]:
        upload_id = f"upload-{len(self.uploads) + 1}"
        self.uploads[upload_id] = {**kwargs, "Parts": {}}
        return {"UploadId": upload_id}

    def upload_part(self, **kwargs: Any) -> dict[str, Any]:
        upload = self.uploads[kwargs["UploadId"]]
        upload["Parts"][kwargs["PartNumber"]] = bytes(kwargs["Body"])
        return {"ETag": f"etag-{kwargs['PartNumber']}"}

    def complete_multipart_upload(self, **kwargs: Any) -> dict[str, Any]:
        upload = self.uploads[kwargs["UploadId"]]
        body = b"".join(upload["Parts"][number] for number in sorted(upload["Parts"]))
        self.objects[kwargs["Key"]] = {
            "Body": body,
            "ContentType": upload["ContentType"],
            "Metadata": upload["Metadata"],
        }
        return {}

    def abort_multipart_upload(self, **kwargs: Any) -> dict[str, Any]:
        self.aborted.append(kwargs["UploadId"])
        return {}

    def list_multipart_uploads(self, **kwargs: Any) -> dict[str, Any]:
        return {
            "Uploads": [
                {"Key": upload["Key"], "UploadId": upload_id}
                for upload_id, upload in self.uploads.items()
                if upload_id not in self.aborted
            ]
        }

    def generate_presigned_url(self, operation: str, **kwargs: Any) -> str:
        return (
            f"https://objects.invalid/{kwargs['Params']['Key']}"
            f"?expires={kwargs['ExpiresIn']}"
        )

    def copy_object(self, **kwargs: Any) -> dict[str, Any]:
        obj = self.objects[kwargs["Key"]]
        obj["Metadata"] = dict(kwargs["Metadata"])
        obj["ContentType"] = kwargs["ContentType"]
        return {}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_local_store_enforces_tenant_integrity_and_recoverable_tombstone(
    tmp_path: Path,
) -> None:
    store = LocalStore(tmp_path / "objects")
    owner = Principal("owner")
    outsider = Principal("outsider")
    metadata = await store.put(
        owner,
        namespace="artifact",
        content=b"hello",
        content_type="text/plain",
    )

    assert (await store.get(owner, metadata.identity)).content == b"hello"
    assert await store.verify(owner, metadata.identity) == metadata
    assert "/api/objects/" in await store.signed_download(
        owner, metadata.identity, expires_seconds=30
    )
    with pytest.raises(ObjectAuthorizationError):
        await store.get(outsider, metadata.identity)

    tombstone = await store.tombstone(owner, metadata.identity)
    assert tombstone.tombstoned is True
    with pytest.raises(ObjectNotFoundError):
        await store.get(owner, metadata.identity)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_local_store_detects_content_tampering(tmp_path: Path) -> None:
    store = LocalStore(tmp_path / "objects")
    owner = Principal("owner")
    metadata = await store.put(
        owner,
        namespace="artifact",
        content=b"original",
        content_type="text/plain",
    )
    store._content_path(metadata.identity).write_bytes(b"tampered")

    with pytest.raises(ObjectIntegrityError):
        await store.verify(owner, metadata.identity)


@pytest.mark.unit
def test_server_identity_and_cross_platform_paths_are_bounded(tmp_path: Path) -> None:
    principal = Principal("owner")
    with pytest.raises(ValueError, match="unsafe"):
        issue_identity(principal, namespace="artifact", object_id="../escape")
    assert normalize_logical_path(r"folder\file.txt") == "folder/file.txt"
    for unsafe in (
        "../escape",
        "/etc/passwd",
        r"C:\Windows\system.ini",
        r"\\server\share\file",
        r"\\wsl$\Ubuntu\etc\passwd",
        "\x00bad",
    ):
        with pytest.raises(UnsafePathError):
            normalize_logical_path(unsafe)
    root = tmp_path / "workspace"
    root.mkdir()
    assert contained_destination(root, "nested/file.txt").is_relative_to(root)


@pytest.mark.unit
def test_links_special_files_and_archive_traversal_are_rejected(tmp_path: Path) -> None:
    root = tmp_path / "workspace"
    root.mkdir()
    regular = root / "regular.txt"
    regular.write_text("safe")
    validate_regular_file(regular, root=root)
    symbolic = root / "symbolic"
    symbolic.symlink_to(regular)
    with pytest.raises(UnsafePathError, match="symbolic"):
        validate_regular_file(symbolic, root=root)
    hard = root / "hard"
    os.link(regular, hard)
    with pytest.raises(UnsafePathError, match="hard-linked"):
        validate_regular_file(hard, root=root)
    with pytest.raises(UnsafePathError):
        validate_archive_member("../escape", mode=stat.S_IFREG)
    with pytest.raises(UnsafePathError, match="links"):
        validate_archive_member("safe/link", mode=stat.S_IFLNK, is_link=True)
    assert validate_archive_member("safe/file", mode=stat.S_IFREG) == "safe/file"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_s3_store_small_multipart_retry_signing_and_tombstone() -> None:
    fake = FakeS3()
    fake.fail_puts = 1
    store = S3Store(
        fake,
        bucket="fixture",
        multipart_threshold_bytes=5 * 1024 * 1024,
        max_attempts=2,
        retry_delay=lambda _: 0,
    )
    owner = Principal("owner")
    small = await store.put(
        owner,
        namespace="artifact",
        content=b"small",
        content_type="text/plain",
    )
    assert (await store.get(owner, small.identity)).content == b"small"
    assert await store.verify(owner, small.identity) == small
    assert "expires=60" in await store.signed_download(
        owner, small.identity, expires_seconds=60
    )

    large_content = b"x" * (5 * 1024 * 1024 + 1)
    large = await store.put(
        owner,
        namespace="artifact",
        content=large_content,
        content_type="application/octet-stream",
    )
    assert (await store.get(owner, large.identity)).content == large_content
    assert (await store.tombstone(owner, large.identity)).tombstoned is True
    with pytest.raises(ObjectNotFoundError):
        await store.get(owner, large.identity)
    assert await store.abort_incomplete_uploads() == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_workspace_snapshot_hydration_scanning_collection_and_retention(
    tmp_path: Path,
) -> None:
    principal = Principal("owner")
    artifacts = LocalStore(tmp_path / "objects")
    workspaces = DurableWorkspaceStore(artifacts, runtime_root=tmp_path / "runtime")
    snapshot_id = await workspaces.create_snapshot(
        principal,
        {"src/main.py": b"print('one')\n", "README.md": b"fixture\n"},
    )
    second_snapshot = await workspaces.create_snapshot(
        principal,
        {"src/main.py": b"print('one')\n", "README.md": b"fixture\n"},
        parent_snapshot_id=snapshot_id,
    )
    assert second_snapshot != snapshot_id

    hydrated = await workspaces.hydrate(principal, snapshot_id)
    assert (hydrated.path / "src/main.py").read_bytes() == b"print('one')\n"
    (hydrated.path / "src/main.py").write_bytes(b"print('two')\n")
    ignored = hydrated.path / ".git"
    ignored.mkdir()
    (ignored / "config").write_text("ignored")
    baseline = await workspaces.snapshots.get_manifest(principal, snapshot_id)
    changes = workspaces.scan(hydrated.path, baseline=baseline)
    assert [change.path for change in changes] == ["src/main.py"]
    collected = await workspaces.collect_artifacts(principal, hydrated.path, changes)
    assert collected[0].metadata.sha256 == changes[0].sha256
    retained = hydrated.retain()
    assert retained.is_dir()
    assert not hydrated.path.exists()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_project_deletion_revokes_access_and_schedules_retention() -> None:
    now = datetime.now(UTC)
    project = Project(
        id="project-one",
        user_id="owner",
        name="Project",
        status="active",
        created_at=now,
        updated_at=now,
    )
    session = AsyncMock(spec=AsyncSession)
    session.get.return_value = project

    result = await ProjectDeletionOrchestrator(session).revoke_and_schedule(
        Principal("owner"), project.id
    )

    assert result.status == "deletion-pending"
    staged = [call.args[0] for call in session.add.call_args_list]
    assert any(isinstance(item, BackgroundJob) for item in staged)
    assert any(isinstance(item, OutboxEvent) for item in staged)
    job = next(item for item in staged if isinstance(item, BackgroundJob))
    assert job.payload["exclude"] == ["marketplace-sources"]
