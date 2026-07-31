"""Cross-platform logical-path normalization and containment."""

from __future__ import annotations

import re
import stat
from pathlib import Path, PurePosixPath

_WINDOWS_DRIVE = re.compile(r"^[A-Za-z]:")


class UnsafePathError(ValueError):
    """A logical path can escape or alias the authorized workspace."""


def normalize_logical_path(value: str) -> str:
    if not value or "\x00" in value:
        raise UnsafePathError("path is empty or contains NUL")
    portable = value.replace("\\", "/")
    if (
        portable.startswith("/")
        or _WINDOWS_DRIVE.match(portable)
        or portable.lower().startswith(("wsl$/", "wsl.localhost/"))
    ):
        raise UnsafePathError("absolute, drive, UNC, and WSL paths are forbidden")
    parts = PurePosixPath(portable).parts
    if any(part in {"", ".", ".."} for part in parts):
        raise UnsafePathError("path traversal and ambiguous segments are forbidden")
    return "/".join(parts)


def contained_destination(root: Path, logical_path: str) -> Path:
    normalized = normalize_logical_path(logical_path)
    root_resolved = root.resolve()
    destination = root_resolved.joinpath(*normalized.split("/"))
    if not destination.is_relative_to(root_resolved):
        raise UnsafePathError("path escapes workspace root")
    return destination


def validate_regular_file(path: Path, *, root: Path) -> None:
    destination = contained_destination(root, path.relative_to(root).as_posix())
    info = destination.lstat()
    if stat.S_ISLNK(info.st_mode):
        raise UnsafePathError("symbolic links are forbidden")
    if not stat.S_ISREG(info.st_mode):
        raise UnsafePathError("only regular files are supported")
    if info.st_nlink > 1:
        raise UnsafePathError("hard-linked files are forbidden")


def validate_archive_member(name: str, *, mode: int, is_link: bool = False) -> str:
    """Validate a ZIP/TAR entry before any extraction occurs."""

    normalized = normalize_logical_path(name.rstrip("/"))
    if is_link or stat.S_ISLNK(mode):
        raise UnsafePathError("archive links are forbidden")
    if not (stat.S_ISREG(mode) or stat.S_ISDIR(mode)):
        raise UnsafePathError("archive special files are forbidden")
    return normalized


def private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.chmod(0o700)
