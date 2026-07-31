"""Non-overwriting backup and migration acceptance evidence."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


@dataclass(frozen=True, slots=True)
class BackupEvidence:
    source: str
    backup: str
    sha256: str
    byte_count: int
    created_at: str
    high_water_mark: str


def immutable_backup(
    source: Path,
    destination: Path,
    *,
    high_water_mark: str,
) -> BackupEvidence:
    resolved = source.resolve(strict=True)
    if not resolved.is_file():
        raise ValueError("backup source must be a file")
    destination.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    count = 0
    descriptor = os.open(
        destination,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL,
        0o440,
    )
    try:
        with resolved.open("rb") as reader, os.fdopen(descriptor, "wb") as writer:
            while chunk := reader.read(1024 * 1024):
                writer.write(chunk)
                digest.update(chunk)
                count += len(chunk)
            writer.flush()
            os.fsync(writer.fileno())
    except Exception:
        raise
    return BackupEvidence(
        str(resolved),
        str(destination.resolve()),
        digest.hexdigest(),
        count,
        datetime.now(UTC).isoformat(),
        high_water_mark,
    )


def write_report(path: Path, report: dict[str, Any] | BackupEvidence) -> Path:
    payload = asdict(report) if isinstance(report, BackupEvidence) else report
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        indent=2,
        default=str,
    ).encode()
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o440)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(encoded)
        stream.flush()
        os.fsync(stream.fileno())
    return path
