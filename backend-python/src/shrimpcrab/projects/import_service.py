"""Bounded, tenant-neutral project source import helpers.

The API layer is responsible for authentication and snapshot persistence.  This
module only turns a local upload or a public Git repository into a bounded map
of logical workspace paths to bytes.
"""

from __future__ import annotations

import ipaddress
import os
import re
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from shrimpcrab.storage.paths import UnsafePathError, normalize_logical_path

IGNORED_DIRECTORIES = frozenset(
    {
        ".git",
        ".hg",
        ".svn",
        ".next",
        ".openclaw",
        ".venv",
        "__pycache__",
        "build",
        "dist",
        "node_modules",
    }
)


@dataclass(frozen=True, slots=True)
class GitImportResult:
    entries: dict[str, bytes]
    remote: str
    branch: str
    commit: str


def validate_public_git_remote(remote: str) -> str:
    """Allow public HTTP(S) remotes while rejecting common SSRF vectors."""

    value = remote.strip()
    parsed = urlparse(value)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("Git 导入目前仅支持公开的 HTTP(S) 仓库地址")
    if parsed.username or parsed.password:
        raise ValueError("Git 地址不能包含用户名、密码或访问令牌")
    hostname = parsed.hostname.rstrip(".").lower()
    if hostname in {"localhost", "metadata.google.internal", "metadata"}:
        raise ValueError("Git 地址不允许指向本机或云元数据服务")
    try:
        address = ipaddress.ip_address(hostname)
    except ValueError:
        address = None
    if address is not None and (
        address.is_private
        or address.is_loopback
        or address.is_link_local
        or address.is_reserved
        or address.is_unspecified
    ):
        raise ValueError("Git 地址不允许指向内网或保留 IP")
    if hostname.endswith((".local", ".internal")):
        raise ValueError("Git 地址不允许指向内部域名")
    return value


def collect_uploaded_entries(
    files: list[tuple[str, bytes]],
    *,
    max_entries: int,
    max_bytes: int,
) -> dict[str, bytes]:
    """Normalize uploaded paths and enforce file/count/size limits."""

    if not files:
        raise ValueError("请选择一个非空项目文件夹")
    normalized_files: list[tuple[str, bytes]] = []
    for raw_path, content in files:
        try:
            path = normalize_logical_path(raw_path)
        except UnsafePathError as error:
            raise ValueError(f"文件路径不安全: {raw_path}") from error
        normalized_files.append((path, content))
    top_levels = {path.split("/", 1)[0] for path, _ in normalized_files}
    if len(top_levels) == 1 and all("/" in path for path, _ in normalized_files):
        root = next(iter(top_levels)) + "/"
        normalized_files = [
            (path.removeprefix(root), content) for path, content in normalized_files
        ]

    entries: dict[str, bytes] = {}
    total = 0
    for path, content in normalized_files:
        if any(part in IGNORED_DIRECTORIES for part in path.split("/")[:-1]):
            continue
        if path in entries:
            raise ValueError(f"项目中存在重复文件: {path}")
        if len(entries) >= max_entries:
            raise ValueError(f"项目文件数不能超过 {max_entries} 个")
        total += len(content)
        if total > max_bytes:
            raise ValueError(f"项目大小不能超过 {max_bytes} 字节")
        entries[path] = content
    if not entries:
        raise ValueError("项目文件夹中没有可导入的文件")
    return entries


def import_public_git(
    remote: str,
    *,
    branch: str,
    max_entries: int,
    max_bytes: int,
    timeout_seconds: int = 180,
) -> GitImportResult:
    """Shallow-clone a public repository into an isolated temporary directory."""

    normalized_remote = validate_public_git_remote(remote)
    selected_branch = branch.strip() or "main"
    if (
        len(selected_branch) > 255
        or not re.fullmatch(r"[A-Za-z0-9._/-]+", selected_branch)
        or selected_branch.startswith("-")
        or ".." in selected_branch
    ):
        raise ValueError("Git 分支名无效")
    git = shutil.which("git")
    if git is None:
        raise ValueError("服务器未安装 Git, 暂时无法导入仓库")
    with tempfile.TemporaryDirectory(prefix="shrimpcrab-project-import-") as directory:
        target = Path(directory) / "repo"
        command = [
            git,
            "clone",
            "--depth",
            "1",
            "--no-tags",
            "--single-branch",
        ]
        if branch.strip():
            command.extend(["--branch", selected_branch])
        command.extend([normalized_remote, str(target)])
        environment = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
        try:
            subprocess.run(  # noqa: S603 - executable is resolved from PATH and argv is not shell-evaluated
                command,
                check=True,
                cwd=directory,
                env=environment,
                capture_output=True,
                timeout=timeout_seconds,
                text=True,
            )
        except FileNotFoundError as error:
            raise ValueError("服务器未安装 Git, 暂时无法导入仓库") from error
        except subprocess.TimeoutExpired as error:
            raise ValueError("Git 仓库导入超时") from error
        except subprocess.CalledProcessError as error:
            detail = (error.stderr or "").strip().splitlines()[-1:] or ["仓库不可访问"]
            raise ValueError(f"Git 仓库导入失败: {detail[0][:240]}") from error
        entries = _collect_directory(
            target,
            max_entries=max_entries,
            max_bytes=max_bytes,
        )
        try:
            commit = subprocess.run(  # noqa: S603 - executable is resolved from PATH and argv is not shell-evaluated
                [git, "rev-parse", "HEAD"],
                cwd=target,
                check=True,
                capture_output=True,
                timeout=10,
                text=True,
            ).stdout.strip()
        except (OSError, subprocess.SubprocessError) as error:
            raise ValueError("无法读取 Git 提交版本") from error
    return GitImportResult(
        entries=entries,
        remote=normalized_remote,
        branch=selected_branch,
        commit=commit,
    )


def _collect_directory(
    root: Path,
    *,
    max_entries: int,
    max_bytes: int,
) -> dict[str, bytes]:
    files: list[tuple[str, bytes]] = []
    for current, directories, names in os.walk(root, topdown=True, followlinks=False):
        directories[:] = sorted(
            directory
            for directory in directories
            if directory not in IGNORED_DIRECTORIES
        )
        for name in sorted(names):
            path = Path(current) / name
            if path.is_symlink() or not path.is_file():
                continue
            relative = path.relative_to(root).as_posix()
            files.append((relative, _read_bounded(path, max_bytes=max_bytes)))
            if len(files) > max_entries:
                raise ValueError(f"项目文件数不能超过 {max_entries} 个")
            if sum(len(content) for _, content in files) > max_bytes:
                raise ValueError(f"项目大小不能超过 {max_bytes} 字节")
    return collect_uploaded_entries(
        files,
        max_entries=max_entries,
        max_bytes=max_bytes,
    )


def _read_bounded(path: Path, *, max_bytes: int) -> bytes:
    size = path.stat().st_size
    if size > max_bytes:
        raise ValueError(f"文件过大, 不能超过 {max_bytes} 字节: {path.name}")
    return path.read_bytes()
