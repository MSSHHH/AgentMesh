"""Bounded streaming uploads, downloads, previews, and archive inspection."""

from __future__ import annotations

import mimetypes
import re
import stat
import zipfile
from collections.abc import AsyncIterator
from dataclasses import dataclass
from io import BytesIO
from pathlib import PurePath

from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore, ObjectIdentity, ObjectMetadata
from shrimpcrab.storage.paths import UnsafePathError, validate_archive_member

_SAFE_FILENAME = re.compile(r"[^A-Za-z0-9._ -]+")


class UploadLimitError(ValueError):
    """Streaming upload exceeded the configured limit."""


@dataclass(frozen=True, slots=True)
class ByteRange:
    start: int
    end: int
    total: int

    @property
    def content_length(self) -> int:
        return self.end - self.start + 1


class TransferService:
    def __init__(
        self,
        artifacts: ArtifactStore,
        *,
        max_upload_bytes: int,
        max_preview_bytes: int = 1024 * 1024,
        max_archive_entries: int = 10_000,
        max_archive_uncompressed_bytes: int = 2 * 1024 * 1024 * 1024,
    ) -> None:
        self.artifacts = artifacts
        self.max_upload_bytes = max_upload_bytes
        self.max_preview_bytes = max_preview_bytes
        self.max_archive_entries = max_archive_entries
        self.max_archive_uncompressed_bytes = max_archive_uncompressed_bytes

    async def upload(
        self,
        principal: Principal,
        chunks: AsyncIterator[bytes],
        *,
        namespace: str,
        filename: str,
        content_type: str | None,
    ) -> ObjectMetadata:
        content = bytearray()
        async for chunk in chunks:
            content.extend(chunk)
            if len(content) > self.max_upload_bytes:
                raise UploadLimitError("upload exceeds configured byte limit")
        media_type = content_type or mimetypes.guess_type(filename)[0]
        return await self.artifacts.put(
            principal,
            namespace=namespace,
            content=bytes(content),
            content_type=media_type or "application/octet-stream",
        )

    async def download(
        self,
        principal: Principal,
        identity: ObjectIdentity,
        *,
        range_header: str | None = None,
    ) -> tuple[bytes, ByteRange | None]:
        stored = await self.artifacts.get(principal, identity)
        if range_header is None:
            return stored.content, None
        selected = parse_range(range_header, len(stored.content))
        return stored.content[selected.start : selected.end + 1], selected

    async def preview(
        self, principal: Principal, identity: ObjectIdentity
    ) -> bytes:
        stored = await self.artifacts.get(principal, identity)
        return stored.content[: self.max_preview_bytes]

    def inspect_zip(self, content: bytes) -> tuple[str, ...]:
        names: list[str] = []
        total = 0
        with zipfile.ZipFile(BytesIO(content)) as archive:
            if len(archive.infolist()) > self.max_archive_entries:
                raise UnsafePathError("archive contains too many entries")
            for entry in archive.infolist():
                total += entry.file_size
                if total > self.max_archive_uncompressed_bytes:
                    raise UnsafePathError("archive expands beyond configured limit")
                mode = (entry.external_attr >> 16) or (
                    stat.S_IFDIR if entry.is_dir() else stat.S_IFREG
                )
                if stat.S_IFMT(mode) == 0:
                    mode |= stat.S_IFDIR if entry.is_dir() else stat.S_IFREG
                names.append(
                    validate_archive_member(
                        entry.filename,
                        mode=mode,
                        is_link=stat.S_ISLNK(mode),
                    )
                )
        return tuple(names)


def safe_filename(value: str) -> str:
    name = PurePath(value.replace("\\", "/")).name
    cleaned = _SAFE_FILENAME.sub("_", name).strip(" .")
    return cleaned[:255] or "download"


def parse_range(value: str, total: int) -> ByteRange:
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", value.strip())
    if match is None or total < 1:
        raise ValueError("invalid byte range")
    raw_start, raw_end = match.groups()
    if not raw_start:
        suffix = int(raw_end)
        if suffix < 1:
            raise ValueError("invalid byte range")
        start = max(0, total - suffix)
        end = total - 1
    else:
        start = int(raw_start)
        end = int(raw_end) if raw_end else total - 1
    if start >= total or end < start:
        raise ValueError("range is not satisfiable")
    return ByteRange(start=start, end=min(end, total - 1), total=total)
