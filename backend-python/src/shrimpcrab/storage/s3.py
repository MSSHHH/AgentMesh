"""S3-compatible object storage with bounded multipart retries."""

from __future__ import annotations

import asyncio
import hashlib
import importlib
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Protocol, cast

from shrimpcrab.config import StorageSettings
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import (
    ObjectIdentity,
    ObjectIntegrityError,
    ObjectMetadata,
    ObjectNotFoundError,
    StoredObject,
)
from shrimpcrab.storage.identity import authorize, issue_identity


def _metadata(raw: dict[str, str], key: str) -> str | None:
    """Read S3 object metadata case-insensitively (MinIO may normalize keys)."""

    lowered = key.lower()
    for name, value in raw.items():
        if str(name).lower() == lowered:
            return value
    return None


class S3Client(Protocol):
    def put_object(self, **kwargs: Any) -> dict[str, Any]: ...
    def get_object(self, **kwargs: Any) -> dict[str, Any]: ...
    def head_object(self, **kwargs: Any) -> dict[str, Any]: ...
    def create_multipart_upload(self, **kwargs: Any) -> dict[str, Any]: ...
    def upload_part(self, **kwargs: Any) -> dict[str, Any]: ...
    def complete_multipart_upload(self, **kwargs: Any) -> dict[str, Any]: ...
    def abort_multipart_upload(self, **kwargs: Any) -> dict[str, Any]: ...
    def list_multipart_uploads(self, **kwargs: Any) -> dict[str, Any]: ...
    def generate_presigned_url(self, operation: str, **kwargs: Any) -> str: ...
    def copy_object(self, **kwargs: Any) -> dict[str, Any]: ...


class S3Store:
    """Boto-compatible store; the client is injected for deterministic tests."""

    def __init__(
        self,
        client: S3Client,
        *,
        bucket: str,
        multipart_threshold_bytes: int,
        max_attempts: int,
        retry_delay: Callable[[int], float] | None = None,
    ) -> None:
        if multipart_threshold_bytes < 5 * 1024 * 1024:
            raise ValueError("multipart threshold must be at least five MiB")
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        self.client = client
        self.bucket = bucket
        self.multipart_threshold_bytes = multipart_threshold_bytes
        self.max_attempts = max_attempts
        self.retry_delay = retry_delay or (lambda attempt: min(0.1 * (2**attempt), 2.0))

    @classmethod
    def from_settings(cls, settings: StorageSettings) -> S3Store:
        boto3 = importlib.import_module("boto3")
        client = cast(
            S3Client,
            boto3.client(
                "s3",
                endpoint_url=str(settings.endpoint_url) if settings.endpoint_url else None,
                region_name=settings.region,
                aws_access_key_id=(
                    settings.access_key_id.get_secret_value()
                    if settings.access_key_id
                    else None
                ),
                aws_secret_access_key=(
                    settings.secret_access_key.get_secret_value()
                    if settings.secret_access_key
                    else None
                ),
            ),
        )
        return cls(
            client,
            bucket=settings.bucket,
            multipart_threshold_bytes=settings.multipart_threshold_bytes,
            max_attempts=settings.max_attempts,
        )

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
        digest = hashlib.sha256(content).hexdigest()
        metadata = {
            "sha256": digest,
            "tenant-id": principal.user_id,
            "created-at": datetime.now(UTC).isoformat(),
            "tombstoned": "false",
        }
        if len(content) < self.multipart_threshold_bytes:
            await self._retry(
                self.client.put_object,
                Bucket=self.bucket,
                Key=identity.object_key,
                Body=content,
                ContentType=content_type,
                Metadata=metadata,
            )
        else:
            await self._multipart_put(
                identity.object_key,
                content,
                content_type=content_type,
                metadata=metadata,
            )
        return ObjectMetadata(
            identity=identity,
            size=len(content),
            sha256=digest,
            content_type=content_type,
            created_at=datetime.fromisoformat(metadata["created-at"]),
        )

    async def get(
        self, principal: Principal, identity: ObjectIdentity
    ) -> StoredObject:
        metadata = await self.stat(principal, identity)
        if metadata.tombstoned:
            raise ObjectNotFoundError("object is no longer available")
        response = await self._retry(
            self.client.get_object,
            Bucket=self.bucket,
            Key=identity.object_key,
        )
        body = await asyncio.to_thread(response["Body"].read)
        return StoredObject(metadata=metadata, content=bytes(body))

    async def stat(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata:
        authorize(principal, identity)
        try:
            response = await self._retry(
                self.client.head_object,
                Bucket=self.bucket,
                Key=identity.object_key,
            )
        except Exception as error:
            if _not_found(error):
                raise ObjectNotFoundError("object does not exist") from error
            raise
        raw = response.get("Metadata", {})
        if _metadata(raw, "tenant-id") != principal.user_id:
            raise ObjectNotFoundError("object does not exist")
        created_at = _metadata(raw, "created-at")
        if not created_at:
            modified = response.get("LastModified", datetime.now(UTC))
            created_at = modified.isoformat()
        return ObjectMetadata(
            identity=identity,
            size=int(response["ContentLength"]),
            sha256=str(_metadata(raw, "sha256") or ""),
            content_type=str(response.get("ContentType", "application/octet-stream")),
            created_at=datetime.fromisoformat(created_at),
            tombstoned=_metadata(raw, "tombstoned") == "true",
        )

    async def tombstone(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata:
        current = await self.stat(principal, identity)
        await self._retry(
            self.client.copy_object,
            Bucket=self.bucket,
            Key=identity.object_key,
            CopySource={"Bucket": self.bucket, "Key": identity.object_key},
            ContentType=current.content_type,
            MetadataDirective="REPLACE",
            Metadata={
                "sha256": current.sha256,
                "tenant-id": principal.user_id,
                "created-at": current.created_at.isoformat(),
                "tombstoned": "true",
            },
        )
        return ObjectMetadata(
            identity=identity,
            size=current.size,
            sha256=current.sha256,
            content_type=current.content_type,
            created_at=current.created_at,
            tombstoned=True,
        )

    async def verify(
        self, principal: Principal, identity: ObjectIdentity
    ) -> ObjectMetadata:
        stored = await self.get(principal, identity)
        if (
            len(stored.content) != stored.metadata.size
            or hashlib.sha256(stored.content).hexdigest() != stored.metadata.sha256
        ):
            raise ObjectIntegrityError("stored content failed integrity verification")
        return stored.metadata

    async def signed_download(
        self,
        principal: Principal,
        identity: ObjectIdentity,
        *,
        expires_seconds: int,
    ) -> str:
        metadata = await self.stat(principal, identity)
        if metadata.tombstoned:
            raise ObjectNotFoundError("object is no longer available")
        if not 1 <= expires_seconds <= 3600:
            raise ValueError("expiry must be between one second and one hour")
        return await asyncio.to_thread(
            self.client.generate_presigned_url,
            "get_object",
            Params={"Bucket": self.bucket, "Key": identity.object_key},
            ExpiresIn=expires_seconds,
        )

    async def abort_incomplete_uploads(self) -> int:
        """Abort multipart uploads; call only from an authorized retention worker."""

        response = await self._retry(
            self.client.list_multipart_uploads,
            Bucket=self.bucket,
        )
        uploads = response.get("Uploads", [])
        for upload in uploads:
            await self._retry(
                self.client.abort_multipart_upload,
                Bucket=self.bucket,
                Key=upload["Key"],
                UploadId=upload["UploadId"],
            )
        return len(uploads)

    async def _multipart_put(
        self,
        key: str,
        content: bytes,
        *,
        content_type: str,
        metadata: dict[str, str],
    ) -> None:
        created = await self._retry(
            self.client.create_multipart_upload,
            Bucket=self.bucket,
            Key=key,
            ContentType=content_type,
            Metadata=metadata,
        )
        upload_id = str(created["UploadId"])
        parts: list[dict[str, object]] = []
        try:
            for offset in range(0, len(content), self.multipart_threshold_bytes):
                part_number = len(parts) + 1
                response = await self._retry(
                    self.client.upload_part,
                    Bucket=self.bucket,
                    Key=key,
                    UploadId=upload_id,
                    PartNumber=part_number,
                    Body=content[offset : offset + self.multipart_threshold_bytes],
                )
                parts.append({"ETag": response["ETag"], "PartNumber": part_number})
            await self._retry(
                self.client.complete_multipart_upload,
                Bucket=self.bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )
        except Exception:
            await asyncio.to_thread(
                self.client.abort_multipart_upload,
                Bucket=self.bucket,
                Key=key,
                UploadId=upload_id,
            )
            raise

    async def _retry(
        self,
        operation: Callable[..., dict[str, Any]],
        **kwargs: Any,
    ) -> dict[str, Any]:
        for attempt in range(self.max_attempts):
            try:
                return await asyncio.to_thread(operation, **kwargs)
            except Exception:
                if attempt + 1 == self.max_attempts:
                    raise
                await asyncio.sleep(self.retry_delay(attempt))
        raise AssertionError("bounded retry loop did not return")


def _not_found(error: Exception) -> bool:
    response = getattr(error, "response", {})
    code = response.get("Error", {}).get("Code") if isinstance(response, dict) else None
    return code in {"404", "NoSuchKey", "NotFound"}
