"""Transactional durable workflow state machine owned by the product."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.jobs import (
    FailureClass,
    JobLease,
    JobRepository,
)
from shrimpcrab.persistence.workflow_models import (
    WorkflowActivation,
    WorkflowArtifactReference,
    WorkflowAttempt,
    WorkflowCheckpoint,
    WorkflowDefinitionSnapshot,
    WorkflowEvent,
    WorkflowExecution,
    WorkflowInterrupt,
    WorkflowPendingMessage,
)
from shrimpcrab.principal import Principal

WORKFLOW_QUEUE = "workflow"
TERMINAL_STATUSES = frozenset({"succeeded", "failed", "cancelled", "timed-out"})


class ExecutionStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    INTERRUPTED = "interrupted"
    PAUSED = "paused"
    CANCELLING = "cancelling"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed-out"


class ActivationStatus(StrEnum):
    READY = "ready"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class WorkflowStateError(RuntimeError):
    """Requested transition is invalid for the current durable state."""


class WorkflowAccessError(LookupError):
    """The workflow does not exist in the authenticated tenant."""


class DuplicateInterruptResponseError(WorkflowStateError):
    """An interrupt response has already been durably accepted."""


FaultHook = Callable[[str], None]


@dataclass(frozen=True, slots=True)
class ExecutionCreation:
    execution: WorkflowExecution
    created: bool


@dataclass(frozen=True, slots=True)
class PackedRuntimeState:
    context: dict[str, Any]
    dropped_keys: tuple[str, ...]
    encoded_bytes: int


@dataclass(frozen=True, slots=True)
class ReconstructedRuntimeState:
    checkpoint_sequence: int
    state: dict[str, Any]
    adk_events: tuple[dict[str, Any], ...]
    tail_events: tuple[WorkflowEvent, ...]


class RuntimeStatePacker:
    """Pack bounded inline state; large values remain referenced by object identity."""

    def __init__(self, *, max_bytes: int = 64 * 1024, max_upstream_results: int = 20) -> None:
        if max_bytes < 1024 or max_upstream_results < 1:
            raise ValueError("runtime packing limits are invalid")
        self.max_bytes = max_bytes
        self.max_upstream_results = max_upstream_results

    def pack(
        self,
        *,
        task: Mapping[str, Any],
        upstream_results: Sequence[Mapping[str, Any]],
        memory_context: Sequence[Mapping[str, Any]],
        artifact_references: Sequence[Mapping[str, Any]],
    ) -> PackedRuntimeState:
        context: dict[str, Any] = {
            "task": dict(task),
            "upstreamResults": [
                dict(item) for item in upstream_results[-self.max_upstream_results :]
            ],
            "memoryContext": [dict(item) for item in memory_context],
            "artifactReferences": [dict(item) for item in artifact_references],
        }
        dropped: list[str] = []
        for key in ("memoryContext", "upstreamResults"):
            while context[key] and _encoded_size(context) > self.max_bytes:
                context[key].pop(0)
                if key not in dropped:
                    dropped.append(key)
        if _encoded_size(context) > self.max_bytes:
            raise ValueError("task and artifact references exceed runtime context budget")
        return PackedRuntimeState(context, tuple(dropped), _encoded_size(context))


class WorkflowRuntimeRepository:
    """Own durable transitions; the caller owns the surrounding transaction."""

    def __init__(self, session: AsyncSession, *, fault_hook: FaultHook | None = None) -> None:
        self.session = session
        self.fault_hook = fault_hook

    async def create_execution(
        self,
        principal: Principal,
        *,
        dsl: Mapping[str, Any],
        normalized_ir: Mapping[str, Any],
        input_value: Mapping[str, Any],
        idempotency_key: str,
        timeout_seconds: int,
        project_id: str | None = None,
    ) -> ExecutionCreation:
        if not idempotency_key or timeout_seconds < 1:
            raise ValueError("idempotency_key and positive timeout are required")
        existing = await self.session.scalar(
            select(WorkflowExecution).where(
                WorkflowExecution.tenant_id == principal.user_id,
                WorkflowExecution.idempotency_key == idempotency_key,
            )
        )
        if existing is not None:
            return ExecutionCreation(existing, False)
        canonical = _canonical_json({"dsl": dsl, "ir": normalized_ir})
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        snapshot = await self.session.scalar(
            select(WorkflowDefinitionSnapshot).where(
                WorkflowDefinitionSnapshot.tenant_id == principal.user_id,
                WorkflowDefinitionSnapshot.content_sha256 == digest,
            )
        )
        if snapshot is None:
            snapshot = WorkflowDefinitionSnapshot(
                id=uuid.uuid4().hex,
                tenant_id=principal.user_id,
                name=str(dsl.get("name", "workflow")),
                schema_version=str(dsl.get("schemaVersion", "1.0")),
                dsl=dict(dsl),
                normalized_ir=dict(normalized_ir),
                content_sha256=digest,
            )
            self.session.add(snapshot)
            await self.session.flush()
        now = datetime.now(UTC)
        execution = WorkflowExecution(
            id=uuid.uuid4().hex,
            tenant_id=principal.user_id,
            project_id=project_id,
            definition_snapshot_id=snapshot.id,
            idempotency_key=idempotency_key,
            status=ExecutionStatus.QUEUED,
            input=dict(input_value),
            state={},
            next_event_sequence=1,
            timeout_at=now + timedelta(seconds=timeout_seconds),
        )
        self.session.add(execution)
        await self.session.flush()
        self._fault("execution.persisted")
        await JobRepository(self.session).enqueue(
            principal,
            queue=WORKFLOW_QUEUE,
            kind="workflow.execute",
            payload={"executionId": execution.id},
        )
        self._fault("execution.job-published")
        await self._append_locked_event(
            execution,
            event_key="execution.created",
            event_type="execution.queued",
            payload={"status": ExecutionStatus.QUEUED},
        )
        return ExecutionCreation(execution, True)

    async def get_execution(
        self, principal: Principal, execution_id: str, *, for_update: bool = False
    ) -> WorkflowExecution:
        statement = select(WorkflowExecution).where(
            WorkflowExecution.id == execution_id,
            WorkflowExecution.tenant_id == principal.user_id,
        )
        if for_update:
            statement = statement.with_for_update()
        execution = await self.session.scalar(statement)
        if execution is None:
            raise WorkflowAccessError("workflow execution not found")
        return execution

    async def create_activation(
        self,
        principal: Principal,
        execution_id: str,
        *,
        node_id: str,
        input_value: Mapping[str, Any] | None,
    ) -> WorkflowActivation:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        self._require_can_activate(execution)
        ordinal = (
            await self.session.scalar(
                select(func.max(WorkflowActivation.ordinal)).where(
                    WorkflowActivation.execution_id == execution.id,
                    WorkflowActivation.node_id == node_id,
                )
            )
            or 0
        ) + 1
        activation = WorkflowActivation(
            id=uuid.uuid4().hex,
            execution_id=execution.id,
            node_id=node_id,
            ordinal=ordinal,
            status=ActivationStatus.READY,
            input=dict(input_value) if input_value is not None else None,
        )
        self.session.add(activation)
        await self.session.flush()
        await self._append_locked_event(
            execution,
            event_key=f"activation:{activation.id}:ready",
            event_type="activation.ready",
            node_id=node_id,
            payload={"activationId": activation.id, "ordinal": ordinal},
        )
        self._fault("activation.created")
        return activation

    async def start_attempt(
        self,
        principal: Principal,
        activation_id: str,
        *,
        worker_id: str,
        lease_token: str,
    ) -> WorkflowAttempt:
        activation, execution = await self._locked_activation(principal, activation_id)
        self._require_can_activate(execution)
        attempt_number = (
            await self.session.scalar(
                select(func.max(WorkflowAttempt.attempt_number)).where(
                    WorkflowAttempt.activation_id == activation.id
                )
            )
            or 0
        ) + 1
        now = datetime.now(UTC)
        attempt = WorkflowAttempt(
            id=uuid.uuid4().hex,
            activation_id=activation.id,
            attempt_number=attempt_number,
            status=ActivationStatus.RUNNING,
            worker_id=worker_id,
            lease_token=lease_token,
            started_at=now,
            heartbeat_at=now,
            orphaned=False,
        )
        activation.status = ActivationStatus.RUNNING
        activation.started_at = activation.started_at or now
        execution.status = ExecutionStatus.RUNNING
        execution.started_at = execution.started_at or now
        self.session.add(attempt)
        await self.session.flush()
        await self._append_locked_event(
            execution,
            event_key=f"attempt:{attempt.id}:started",
            event_type="activation.started",
            node_id=activation.node_id,
            payload={"activationId": activation.id, "attempt": attempt_number},
        )
        self._fault("attempt.started")
        return attempt

    async def complete_attempt(
        self,
        principal: Principal,
        attempt_id: str,
        *,
        output: Mapping[str, Any],
        state_delta: Mapping[str, Any],
        artifact_references: Sequence[Mapping[str, Any]] = (),
    ) -> WorkflowActivation:
        attempt, activation, execution = await self._locked_attempt(principal, attempt_id)
        if attempt.status != ActivationStatus.RUNNING:
            raise WorkflowStateError("attempt is not running")
        now = datetime.now(UTC)
        attempt.status = ActivationStatus.SUCCEEDED
        attempt.completed_at = now
        activation.status = ActivationStatus.SUCCEEDED
        activation.output = dict(output)
        activation.completed_at = now
        for reference in artifact_references:
            self.session.add(
                WorkflowArtifactReference(
                    id=uuid.uuid4().hex,
                    execution_id=execution.id,
                    activation_id=activation.id,
                    object_id=str(reference["objectId"]),
                    role=str(reference.get("role", "output")),
                    metadata_json=dict(reference),
                )
            )
        await self._append_locked_event(
            execution,
            event_key=f"attempt:{attempt.id}:completed",
            event_type="activation.succeeded",
            node_id=activation.node_id,
            payload={"activationId": activation.id, "output": dict(output)},
            state_delta=state_delta,
        )
        self._fault("attempt.completed")
        return activation

    async def append_event(
        self,
        principal: Principal,
        execution_id: str,
        *,
        event_key: str,
        event_type: str,
        payload: Mapping[str, Any],
        node_id: str | None = None,
        state_delta: Mapping[str, Any] | None = None,
    ) -> WorkflowEvent:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        return await self._append_locked_event(
            execution,
            event_key=event_key,
            event_type=event_type,
            payload=payload,
            node_id=node_id,
            state_delta=state_delta,
        )

    async def checkpoint(
        self,
        principal: Principal,
        execution_id: str,
        *,
        adk_events: Sequence[Mapping[str, Any]],
    ) -> WorkflowCheckpoint:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        sequence = max(0, execution.next_event_sequence - 1)
        existing = await self.session.scalar(
            select(WorkflowCheckpoint).where(
                WorkflowCheckpoint.execution_id == execution.id,
                WorkflowCheckpoint.sequence == sequence,
            )
        )
        if existing is not None:
            return existing
        checkpoint = WorkflowCheckpoint(
            id=uuid.uuid4().hex,
            execution_id=execution.id,
            sequence=sequence,
            state=dict(execution.state),
            adk_events=[dict(event) for event in adk_events],
        )
        self.session.add(checkpoint)
        await self.session.flush()
        self._fault("checkpoint.persisted")
        return checkpoint

    async def latest_checkpoint(
        self, principal: Principal, execution_id: str
    ) -> WorkflowCheckpoint | None:
        execution = await self.get_execution(principal, execution_id)
        checkpoint: WorkflowCheckpoint | None = await self.session.scalar(
            select(WorkflowCheckpoint)
            .where(WorkflowCheckpoint.execution_id == execution.id)
            .order_by(WorkflowCheckpoint.sequence.desc())
            .limit(1)
        )
        return checkpoint

    async def reconstruct(
        self, principal: Principal, execution_id: str
    ) -> ReconstructedRuntimeState:
        execution = await self.get_execution(principal, execution_id)
        checkpoint = await self.latest_checkpoint(principal, execution_id)
        sequence = checkpoint.sequence if checkpoint is not None else 0
        tail = tuple(
            (
                await self.session.scalars(
                    select(WorkflowEvent)
                    .where(
                        WorkflowEvent.execution_id == execution.id,
                        WorkflowEvent.sequence > sequence,
                    )
                    .order_by(WorkflowEvent.sequence)
                )
            ).all()
        )
        return ReconstructedRuntimeState(
            checkpoint_sequence=sequence,
            state=dict(checkpoint.state if checkpoint is not None else execution.state),
            adk_events=tuple(
                dict(event) for event in (checkpoint.adk_events if checkpoint is not None else [])
            ),
            tail_events=tail,
        )

    async def create_interrupt(
        self,
        principal: Principal,
        execution_id: str,
        *,
        interrupt_key: str,
        node_id: str,
        prompt: str,
        response_schema: Mapping[str, Any] | None = None,
    ) -> WorkflowInterrupt:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        existing = await self.session.scalar(
            select(WorkflowInterrupt).where(
                WorkflowInterrupt.execution_id == execution.id,
                WorkflowInterrupt.interrupt_key == interrupt_key,
            )
        )
        if existing is not None:
            return existing
        interrupt = WorkflowInterrupt(
            id=uuid.uuid4().hex,
            execution_id=execution.id,
            interrupt_key=interrupt_key,
            node_id=node_id,
            status="pending",
            prompt=prompt,
            response_schema=dict(response_schema) if response_schema else None,
        )
        pending = WorkflowPendingMessage(
            id=uuid.uuid4().hex,
            execution_id=execution.id,
            message_key=f"interrupt:{interrupt_key}",
            payload={"interruptId": interrupt.id, "prompt": prompt},
        )
        execution.status = ExecutionStatus.INTERRUPTED
        self.session.add_all([interrupt, pending])
        await self.session.flush()
        await self._append_locked_event(
            execution,
            event_key=f"interrupt:{interrupt.id}:created",
            event_type="execution.interrupted",
            node_id=node_id,
            payload={"interruptId": interrupt.id, "prompt": prompt},
        )
        self._fault("interrupt.created")
        return interrupt

    async def latest_responded_interrupt(
        self,
        principal: Principal,
        execution_id: str,
    ) -> WorkflowInterrupt | None:
        """Return the most recent responded interrupt awaiting resume."""

        execution = await self.get_execution(principal, execution_id)
        return await self.session.scalar(
            select(WorkflowInterrupt)
            .where(
                WorkflowInterrupt.execution_id == execution.id,
                WorkflowInterrupt.status == "responded",
            )
            .order_by(WorkflowInterrupt.responded_at.desc(), WorkflowInterrupt.created_at.desc())
            .limit(1)
        )

    async def respond_interrupt(
        self,
        principal: Principal,
        interrupt_id: str,
        *,
        response: Mapping[str, Any],
    ) -> WorkflowInterrupt:
        interrupt = await self.session.scalar(
            select(WorkflowInterrupt)
            .join(WorkflowExecution)
            .where(
                WorkflowInterrupt.id == interrupt_id,
                WorkflowExecution.tenant_id == principal.user_id,
            )
            .with_for_update()
        )
        if interrupt is None:
            raise WorkflowAccessError("workflow interrupt not found")
        if interrupt.status != "pending":
            raise DuplicateInterruptResponseError("interrupt response was already accepted")
        _validate_response(interrupt.response_schema, response)
        execution = await self.get_execution(principal, interrupt.execution_id, for_update=True)
        interrupt.status = "responded"
        interrupt.response = dict(response)
        interrupt.responded_at = datetime.now(UTC)
        execution.status = ExecutionStatus.QUEUED
        await JobRepository(self.session).enqueue(
            principal,
            queue=WORKFLOW_QUEUE,
            kind="workflow.resume",
            payload={"executionId": execution.id, "interruptId": interrupt.id},
        )
        await self._append_locked_event(
            execution,
            event_key=f"interrupt:{interrupt.id}:responded",
            event_type="interrupt.responded",
            node_id=interrupt.node_id,
            payload={"interruptId": interrupt.id},
        )
        self._fault("interrupt.responded")
        return interrupt

    async def consume_pending_messages(
        self,
        principal: Principal,
        execution_id: str,
        *,
        limit: int = 100,
    ) -> list[WorkflowPendingMessage]:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        messages = list(
            (
                await self.session.scalars(
                    select(WorkflowPendingMessage)
                    .where(
                        WorkflowPendingMessage.execution_id == execution.id,
                        WorkflowPendingMessage.consumed_at.is_(None),
                    )
                    .order_by(WorkflowPendingMessage.created_at)
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
            ).all()
        )
        now = datetime.now(UTC)
        for message in messages:
            message.consumed_at = now
        await self.session.flush()
        return messages

    async def heartbeat_attempt(
        self,
        principal: Principal,
        attempt_id: str,
    ) -> WorkflowAttempt:
        attempt, _activation, _execution = await self._locked_attempt(principal, attempt_id)
        if attempt.status != ActivationStatus.RUNNING:
            raise WorkflowStateError("attempt is not running")
        attempt.heartbeat_at = datetime.now(UTC)
        await self.session.flush()
        return attempt

    async def mark_attempt_orphaned(
        self,
        principal: Principal,
        attempt_id: str,
        *,
        detail: str,
    ) -> WorkflowAttempt:
        attempt, activation, execution = await self._locked_attempt(principal, attempt_id)
        now = datetime.now(UTC)
        attempt.orphaned = True
        attempt.status = ActivationStatus.FAILED
        attempt.error_code = "process-orphaned"
        attempt.error_detail = detail
        attempt.completed_at = now
        activation.status = ActivationStatus.FAILED
        activation.error_code = "process-orphaned"
        activation.completed_at = now
        await self._append_locked_event(
            execution,
            event_key=f"attempt:{attempt.id}:orphaned",
            event_type="activation.orphaned",
            node_id=activation.node_id,
            payload={"activationId": activation.id, "detail": detail},
        )
        return attempt

    async def request_cancel(self, principal: Principal, execution_id: str) -> WorkflowExecution:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        if execution.status in TERMINAL_STATUSES:
            return execution
        execution.status = ExecutionStatus.CANCELLING
        execution.cancel_requested_at = execution.cancel_requested_at or datetime.now(UTC)
        await self._append_locked_event(
            execution,
            event_key="execution.cancel-requested",
            event_type="execution.cancelling",
            payload={"status": ExecutionStatus.CANCELLING},
        )
        return execution

    async def request_pause(self, principal: Principal, execution_id: str) -> WorkflowExecution:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        if execution.status in TERMINAL_STATUSES or execution.status == ExecutionStatus.PAUSED:
            return execution
        execution.pause_requested_at = datetime.now(UTC)
        await self._append_locked_event(
            execution,
            event_key="execution.pause-requested",
            event_type="execution.pause-requested",
            payload={"requested": True},
        )
        return execution

    async def finish_paused(self, principal: Principal, execution_id: str) -> WorkflowExecution:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        execution.status = ExecutionStatus.PAUSED
        execution.pause_requested_at = None
        await self._append_locked_event(
            execution,
            event_key="execution.paused",
            event_type="execution.paused",
            payload={"status": ExecutionStatus.PAUSED},
        )
        return execution

    async def request_resume(self, principal: Principal, execution_id: str) -> WorkflowExecution:
        execution = await self.get_execution(principal, execution_id, for_update=True)
        if execution.status != ExecutionStatus.PAUSED:
            return execution
        execution.status = ExecutionStatus.QUEUED
        execution.pause_requested_at = None
        await JobRepository(self.session).enqueue(
            principal,
            queue=WORKFLOW_QUEUE,
            kind="workflow.resume",
            payload={"executionId": execution.id, "interruptId": None},
        )
        await self._append_locked_event(
            execution,
            event_key="execution.resumed",
            event_type="execution.resumed",
            payload={"status": ExecutionStatus.QUEUED},
        )
        return execution

    async def has_runtime_events(self, principal: Principal, execution_id: str) -> bool:
        """True when the execution already produced ADK runtime events."""

        execution = await self.get_execution(principal, execution_id)
        row = await self.session.scalar(
            select(func.count())
            .select_from(WorkflowEvent)
            .where(
                WorkflowEvent.execution_id == execution.id,
                WorkflowEvent.type == "runtime.event",
            )
            .limit(1)
        )
        return bool(row)

    async def finish_execution(
        self,
        principal: Principal,
        execution_id: str,
        *,
        status: ExecutionStatus,
        result: Mapping[str, Any] | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
    ) -> WorkflowExecution:
        if status.value not in TERMINAL_STATUSES:
            raise ValueError("finish status must be terminal")
        execution = await self.get_execution(principal, execution_id, for_update=True)
        if execution.status in TERMINAL_STATUSES:
            return execution
        now = datetime.now(UTC)
        execution.status = status
        execution.final_result = dict(result) if result is not None else None
        execution.error_code = error_code
        execution.error_detail = error_detail
        execution.completed_at = now
        await self._append_locked_event(
            execution,
            event_key="execution.finished",
            event_type=f"execution.{status.value}",
            payload={"status": status, "result": dict(result) if result else None},
        )
        self._fault("execution.finished")
        return execution

    async def replay_events(
        self,
        principal: Principal,
        execution_id: str,
        *,
        after_sequence: int,
        limit: int = 200,
    ) -> list[WorkflowEvent]:
        execution = await self.get_execution(principal, execution_id)
        if limit < 1 or limit > 1000:
            raise ValueError("replay limit must be between 1 and 1000")
        return list(
            (
                await self.session.scalars(
                    select(WorkflowEvent)
                    .where(
                        WorkflowEvent.execution_id == execution.id,
                        WorkflowEvent.sequence > after_sequence,
                    )
                    .order_by(WorkflowEvent.sequence)
                    .limit(limit)
                )
            ).all()
        )

    async def _append_locked_event(
        self,
        execution: WorkflowExecution,
        *,
        event_key: str,
        event_type: str,
        payload: Mapping[str, Any],
        node_id: str | None = None,
        state_delta: Mapping[str, Any] | None = None,
    ) -> WorkflowEvent:
        existing = await self.session.scalar(
            select(WorkflowEvent).where(
                WorkflowEvent.execution_id == execution.id,
                WorkflowEvent.event_key == event_key,
            )
        )
        if existing is not None:
            return existing
        sequence = execution.next_event_sequence
        if state_delta:
            execution.state = {**execution.state, **dict(state_delta)}
        event = WorkflowEvent(
            id=uuid.uuid4().hex,
            tenant_id=execution.tenant_id,
            execution_id=execution.id,
            sequence=sequence,
            event_key=event_key,
            type=event_type,
            node_id=node_id,
            payload=dict(payload),
        )
        execution.next_event_sequence = sequence + 1
        self.session.add(event)
        await self.session.flush()
        self._fault("event.persisted")
        return event

    async def _locked_activation(
        self, principal: Principal, activation_id: str
    ) -> tuple[WorkflowActivation, WorkflowExecution]:
        activation = await self.session.scalar(
            select(WorkflowActivation)
            .join(WorkflowExecution)
            .where(
                WorkflowActivation.id == activation_id,
                WorkflowExecution.tenant_id == principal.user_id,
            )
            .with_for_update()
        )
        if activation is None:
            raise WorkflowAccessError("workflow activation not found")
        execution = await self.get_execution(principal, activation.execution_id, for_update=True)
        return activation, execution

    async def _locked_attempt(
        self, principal: Principal, attempt_id: str
    ) -> tuple[WorkflowAttempt, WorkflowActivation, WorkflowExecution]:
        attempt = await self.session.scalar(
            select(WorkflowAttempt)
            .join(WorkflowActivation)
            .join(WorkflowExecution)
            .where(
                WorkflowAttempt.id == attempt_id,
                WorkflowExecution.tenant_id == principal.user_id,
            )
            .with_for_update()
        )
        if attempt is None:
            raise WorkflowAccessError("workflow attempt not found")
        activation, execution = await self._locked_activation(principal, attempt.activation_id)
        return attempt, activation, execution

    @staticmethod
    def _require_can_activate(execution: WorkflowExecution) -> None:
        if execution.cancel_requested_at is not None or execution.status in TERMINAL_STATUSES:
            raise WorkflowStateError("execution does not accept new activations")
        if execution.timeout_at <= datetime.now(UTC):
            raise WorkflowStateError("execution timeout has elapsed")

    def _fault(self, stage: str) -> None:
        if self.fault_hook is not None:
            self.fault_hook(stage)


@dataclass(frozen=True, slots=True)
class WorkflowWorkerResult:
    lease: JobLease
    completed: bool


class WorkflowWorker:
    """One bounded leased-job iteration with explicit failure classification."""

    def __init__(
        self,
        session: AsyncSession,
        *,
        worker_id: str,
        lease_seconds: int = 30,
    ) -> None:
        self.jobs = JobRepository(session)
        self.worker_id = worker_id
        self.lease_seconds = lease_seconds

    async def run_one(
        self,
        handler: Callable[[JobLease], Awaitable[Mapping[str, Any]]],
    ) -> WorkflowWorkerResult | None:
        leases = await self.jobs.acquire(
            queue=WORKFLOW_QUEUE,
            worker_id=self.worker_id,
            limit=1,
            lease_seconds=self.lease_seconds,
        )
        if not leases:
            return None
        lease = leases[0]
        try:
            renewed = await self.jobs.heartbeat(lease, lease_seconds=self.lease_seconds)
            result = await handler(renewed)
            await self.jobs.complete(renewed, result=dict(result))
            return WorkflowWorkerResult(renewed, True)
        except Exception as exc:
            await self.jobs.fail(
                lease,
                classification=FailureClass.RETRYABLE,
                error_code=type(exc).__name__,
                error_detail=str(exc)[:2000],
            )
            return WorkflowWorkerResult(lease, False)


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _encoded_size(value: Any) -> int:
    return len(_canonical_json(value).encode())


def _validate_response(schema: Mapping[str, Any] | None, response: Mapping[str, Any]) -> None:
    if not schema:
        return
    required = schema.get("required", [])
    if isinstance(required, list):
        missing = [key for key in required if isinstance(key, str) and key not in response]
        if missing:
            raise ValueError(f"interrupt response is missing required fields: {missing}")
