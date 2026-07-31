"""Safe asynchronous subprocess harness shared by every CLI Agent adapter."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import signal
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.workflow_models import WorkflowIdempotencyRecord
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore, ObjectMetadata


class InvocationExitClass(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed-out"
    CANCELLED = "cancelled"
    SPAWN_FAILED = "spawn-failed"
    ORPHANED = "orphaned"


class InvocationValidationError(ValueError):
    """An invocation attempted to exceed its authorization boundary."""


@dataclass(frozen=True, slots=True)
class InvocationLimits:
    timeout_seconds: float = 300
    terminate_grace_seconds: float = 5
    max_inline_output_bytes: int = 256 * 1024
    max_stream_chunk_bytes: int = 16 * 1024

    def __post_init__(self) -> None:
        if (
            self.timeout_seconds <= 0
            or self.terminate_grace_seconds <= 0
            or self.max_inline_output_bytes < 1024
            or self.max_stream_chunk_bytes < 256
        ):
            raise ValueError("invocation limits must be positive and bounded")


@dataclass(frozen=True, slots=True)
class InvocationSpec:
    invocation_id: str
    executable: str
    argv: tuple[str, ...]
    cwd: Path
    authorized_cwd_root: Path
    environment: Mapping[str, str] = field(default_factory=dict)
    allowed_environment_keys: frozenset[str] = frozenset()
    redaction_values: tuple[str, ...] = ()
    limits: InvocationLimits = InvocationLimits()

    def validate(self) -> None:
        if not self.invocation_id or not self.executable or "\x00" in self.executable:
            raise InvocationValidationError("invocation identity and executable are required")
        cwd = self.cwd.resolve()
        root = self.authorized_cwd_root.resolve()
        if not cwd.is_dir() or not cwd.is_relative_to(root):
            raise InvocationValidationError("cwd is outside the authorized workspace")
        denied = set(self.environment) - set(self.allowed_environment_keys)
        if denied:
            raise InvocationValidationError(
                f"environment contains non-allowlisted keys: {sorted(denied)}"
            )
        if any("\x00" in item for item in self.argv):
            raise InvocationValidationError("argv contains a null byte")


@dataclass(frozen=True, slots=True)
class StreamChunk:
    sequence: int
    stream: str
    text: str


@dataclass(frozen=True, slots=True)
class InvocationResult:
    invocation_id: str
    classification: InvocationExitClass
    exit_code: int | None
    signal_name: str | None
    stdout: str
    stderr: str
    output_artifact: ObjectMetadata | None
    started_at: datetime
    completed_at: datetime
    orphaned: bool = False


StreamSink = Callable[[StreamChunk], Awaitable[None]]


class _StreamingRedactor:
    def __init__(self, values: Sequence[str]) -> None:
        self.values = tuple(sorted({value for value in values if value}, key=len, reverse=True))
        self.tail = ""
        self.retain = max((len(value) - 1 for value in self.values), default=0)

    def feed(self, text: str, *, final: bool = False) -> str:
        combined = self.tail + text
        if not final and self.retain:
            split = max(0, len(combined) - self.retain)
            for secret in self.values:
                start = combined.rfind(secret, 0, split + len(secret))
                if start < split and start + len(secret) > split:
                    split = start
            visible = combined[:split]
            self.tail = combined[split:]
        else:
            visible = combined
            self.tail = ""
        for secret in self.values:
            visible = visible.replace(secret, "[redacted]")
        return visible


class AgentProcessHarness:
    def __init__(self, *, artifact_store: ArtifactStore | None = None) -> None:
        self.artifact_store = artifact_store

    async def invoke(
        self,
        principal: Principal,
        spec: InvocationSpec,
        *,
        stream_sink: StreamSink | None = None,
        cancellation: asyncio.Event | None = None,
    ) -> InvocationResult:
        spec.validate()
        started_at = datetime.now(UTC)
        process: asyncio.subprocess.Process
        try:
            process = await asyncio.create_subprocess_exec(
                spec.executable,
                *spec.argv,
                cwd=spec.cwd,
                env=_environment(spec),
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=os.name != "nt",
                creationflags=_windows_creation_flags(),
            )
        except OSError as exc:
            safe_error = _redact(str(exc), spec.redaction_values)
            return InvocationResult(
                invocation_id=spec.invocation_id,
                classification=InvocationExitClass.SPAWN_FAILED,
                exit_code=None,
                signal_name=None,
                stdout="",
                stderr=safe_error,
                output_artifact=None,
                started_at=started_at,
                completed_at=datetime.now(UTC),
            )
        sequence = 0
        sequence_lock = asyncio.Lock()

        async def emit(stream: str, text: str) -> None:
            nonlocal sequence
            if not text or stream_sink is None:
                return
            for offset in range(0, len(text), spec.limits.max_stream_chunk_bytes):
                async with sequence_lock:
                    sequence += 1
                    chunk = StreamChunk(
                        sequence,
                        stream,
                        text[offset : offset + spec.limits.max_stream_chunk_bytes],
                    )
                await stream_sink(chunk)

        stdout_task = asyncio.create_task(
            _drain(process.stdout, "stdout", spec.redaction_values, emit)
        )
        stderr_task = asyncio.create_task(
            _drain(process.stderr, "stderr", spec.redaction_values, emit)
        )
        wait_task = asyncio.create_task(process.wait())
        cancel_task = asyncio.create_task(cancellation.wait()) if cancellation is not None else None
        classification = InvocationExitClass.FAILED
        orphaned = False
        try:
            watched = {wait_task}
            if cancel_task is not None:
                watched.add(cancel_task)
            done, _ = await asyncio.wait(
                watched,
                timeout=spec.limits.timeout_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if wait_task in done:
                classification = (
                    InvocationExitClass.SUCCEEDED
                    if wait_task.result() == 0
                    else InvocationExitClass.FAILED
                )
            else:
                classification = (
                    InvocationExitClass.CANCELLED
                    if cancel_task is not None and cancel_task in done
                    else InvocationExitClass.TIMED_OUT
                )
                orphaned = not await _terminate_tree(
                    process,
                    grace_seconds=spec.limits.terminate_grace_seconds,
                )
                if orphaned:
                    classification = InvocationExitClass.ORPHANED
        except asyncio.CancelledError:
            orphaned = not await _terminate_tree(
                process,
                grace_seconds=spec.limits.terminate_grace_seconds,
            )
            raise
        finally:
            if cancel_task is not None:
                cancel_task.cancel()
            if not wait_task.done() and not orphaned:
                await wait_task
        stdout, stderr = await asyncio.gather(stdout_task, stderr_task)
        combined = (stdout + ("\n" if stdout and stderr else "") + stderr).encode()
        artifact: ObjectMetadata | None = None
        inline_stdout = stdout
        inline_stderr = stderr
        if len(combined) > spec.limits.max_inline_output_bytes:
            if self.artifact_store is not None:
                artifact = await self.artifact_store.put(
                    principal,
                    namespace="agent-output",
                    content=combined,
                    content_type="text/plain; charset=utf-8",
                    object_id=spec.invocation_id,
                )
            inline_stdout = stdout[: spec.limits.max_inline_output_bytes // 2]
            inline_stderr = stderr[: spec.limits.max_inline_output_bytes // 2]
        return InvocationResult(
            invocation_id=spec.invocation_id,
            classification=classification,
            exit_code=process.returncode,
            signal_name=_signal_name(process.returncode),
            stdout=inline_stdout,
            stderr=inline_stderr,
            output_artifact=artifact,
            started_at=started_at,
            completed_at=datetime.now(UTC),
            orphaned=orphaned,
        )


class InvocationIdempotencyRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def claim(
        self,
        principal: Principal,
        *,
        idempotency_key: str,
        spec: InvocationSpec,
    ) -> tuple[WorkflowIdempotencyRecord, bool]:
        digest = hashlib.sha256(
            json.dumps(
                {
                    "executable": spec.executable,
                    "argv": spec.argv,
                    "cwd": str(spec.cwd),
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        ).hexdigest()
        existing = await self.session.scalar(
            select(WorkflowIdempotencyRecord).where(
                WorkflowIdempotencyRecord.tenant_id == principal.user_id,
                WorkflowIdempotencyRecord.scope == "agent-invocation",
                WorkflowIdempotencyRecord.idempotency_key == idempotency_key,
            )
        )
        if existing is not None:
            if existing.request_sha256 != digest:
                raise InvocationValidationError("idempotency key was reused for another invocation")
            return existing, False
        record = WorkflowIdempotencyRecord(
            id=uuid.uuid4().hex,
            tenant_id=principal.user_id,
            scope="agent-invocation",
            idempotency_key=idempotency_key,
            request_sha256=digest,
        )
        self.session.add(record)
        await self.session.flush()
        return record, True

    async def complete(
        self,
        record: WorkflowIdempotencyRecord,
        result: InvocationResult,
    ) -> None:
        record.response = {
            "invocationId": result.invocation_id,
            "classification": result.classification,
            "exitCode": result.exit_code,
            "orphaned": result.orphaned,
            "artifactObjectId": (
                result.output_artifact.identity.object_id
                if result.output_artifact is not None
                else None
            ),
        }
        await self.session.flush()


async def _drain(
    reader: asyncio.StreamReader | None,
    stream: str,
    secrets: Sequence[str],
    emit: Callable[[str, str], Awaitable[None]],
) -> str:
    if reader is None:
        return ""
    redactor = _StreamingRedactor(secrets)
    parts: list[str] = []
    while chunk := await reader.read(16 * 1024):
        text = redactor.feed(chunk.decode(errors="replace"))
        parts.append(text)
        await emit(stream, text)
    final = redactor.feed("", final=True)
    parts.append(final)
    await emit(stream, final)
    return "".join(parts)


async def _terminate_tree(
    process: asyncio.subprocess.Process,
    *,
    grace_seconds: float,
) -> bool:
    if process.returncode is not None:
        return True
    if os.name == "nt":
        with suppress(ProcessLookupError, ValueError):
            process.send_signal(getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM))
    else:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return True
    try:
        await asyncio.wait_for(process.wait(), timeout=grace_seconds)
        return True
    except TimeoutError:
        pass
    if os.name == "nt":
        killer = await asyncio.create_subprocess_exec(
            *_windows_force_kill_argv(process.pid),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await killer.wait()
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            return True
    try:
        await asyncio.wait_for(process.wait(), timeout=grace_seconds)
        return True
    except TimeoutError:
        return False


def _environment(spec: InvocationSpec) -> dict[str, str]:
    baseline = {
        key: value
        for key, value in os.environ.items()
        if key in {"PATH", "SystemRoot", "WINDIR", "TMP", "TEMP", "LANG", "LC_ALL"}
    }
    baseline.update(spec.environment)
    return baseline


def _windows_creation_flags() -> int:
    return 0x00000200 if os.name == "nt" else 0


def _windows_force_kill_argv(pid: int) -> tuple[str, ...]:
    if pid < 1:
        raise ValueError("pid must be positive")
    return ("taskkill", "/PID", str(pid), "/T", "/F")


def _signal_name(return_code: int | None) -> str | None:
    if return_code is None or return_code >= 0:
        return None
    try:
        return signal.Signals(-return_code).name
    except ValueError:
        return "UNKNOWN"


def _redact(value: str, secrets: Sequence[str]) -> str:
    for secret in secrets:
        if secret:
            value = value.replace(secret, "[redacted]")
    return value
