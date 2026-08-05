"""Authoritative durable workflow runtime models."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from shrimpcrab.persistence.control_plane import ID_LENGTH
from shrimpcrab.persistence.models import Base

SCHEMA = "workflow_runtime"
EXECUTION_FK = f"{SCHEMA}.workflow_executions.id"
ACTIVATION_FK = f"{SCHEMA}.workflow_activations.id"


class WorkflowDefinitionSnapshot(Base):
    __tablename__ = "workflow_definition_snapshots"
    __table_args__ = (
        UniqueConstraint("tenant_id", "content_sha256"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(32), nullable=False)
    dsl: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    normalized_ir: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    content_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class WorkflowExecution(Base):
    __tablename__ = "workflow_executions"
    __table_args__ = (
        UniqueConstraint("tenant_id", "idempotency_key"),
        Index("ix_workflow_execution_tenant_created", "tenant_id", "created_at", "id"),
        Index("ix_workflow_execution_project_created", "tenant_id", "project_id", "created_at"),
        Index(
            "ix_workflow_execution_active",
            "status",
            "updated_at",
            postgresql_where=text(
                "status IN ('queued', 'running', 'interrupted', 'paused', 'cancelling')"
            ),
        ),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    project_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    definition_snapshot_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.workflow_definition_snapshots.id"), nullable=False
    )
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    input: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    state: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    final_result: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    error_code: Mapped[str | None] = mapped_column(String(128))
    error_detail: Mapped[str | None] = mapped_column(Text)
    next_event_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1)
    timeout_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    cancel_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    pause_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class WorkflowActivation(Base):
    __tablename__ = "workflow_activations"
    __table_args__ = (
        UniqueConstraint("execution_id", "node_id", "ordinal"),
        Index("ix_workflow_activation_execution_status", "execution_id", "status", "ordinal"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    execution_id: Mapped[str] = mapped_column(ForeignKey(EXECUTION_FK), nullable=False)
    node_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    input: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    output: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    error_code: Mapped[str | None] = mapped_column(String(128))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class WorkflowAttempt(Base):
    __tablename__ = "workflow_attempts"
    __table_args__ = (
        UniqueConstraint("activation_id", "attempt_number"),
        Index("ix_workflow_attempt_activation", "activation_id", "attempt_number"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    activation_id: Mapped[str] = mapped_column(ForeignKey(ACTIVATION_FK), nullable=False)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    worker_id: Mapped[str] = mapped_column(String(255), nullable=False)
    lease_token: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    heartbeat_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_code: Mapped[str | None] = mapped_column(String(128))
    error_detail: Mapped[str | None] = mapped_column(Text)
    orphaned: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class WorkflowCheckpoint(Base):
    __tablename__ = "workflow_checkpoints"
    __table_args__ = (
        UniqueConstraint("execution_id", "sequence"),
        Index("ix_workflow_checkpoint_execution", "execution_id", "sequence"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    execution_id: Mapped[str] = mapped_column(ForeignKey(EXECUTION_FK), nullable=False)
    sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    state: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    adk_events: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class WorkflowInterrupt(Base):
    __tablename__ = "workflow_interrupts"
    __table_args__ = (
        UniqueConstraint("execution_id", "interrupt_key"),
        Index("ix_workflow_interrupt_pending", "execution_id", "status", "created_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    execution_id: Mapped[str] = mapped_column(ForeignKey(EXECUTION_FK), nullable=False)
    interrupt_key: Mapped[str] = mapped_column(String(255), nullable=False)
    node_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    prompt: Mapped[str] = mapped_column(Text, nullable=False)
    response_schema: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    response: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    responded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class WorkflowPendingMessage(Base):
    __tablename__ = "workflow_pending_messages"
    __table_args__ = (
        UniqueConstraint("execution_id", "message_key"),
        Index("ix_workflow_pending_message", "execution_id", "consumed_at", "created_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    execution_id: Mapped[str] = mapped_column(ForeignKey(EXECUTION_FK), nullable=False)
    message_key: Mapped[str] = mapped_column(String(255), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    consumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class WorkflowEvent(Base):
    __tablename__ = "workflow_events"
    __table_args__ = (
        UniqueConstraint(
            "execution_id",
            "sequence",
            name="uq_workflow_events_execution_sequence",
        ),
        UniqueConstraint(
            "execution_id",
            "event_key",
            name="uq_workflow_events_execution_event_key",
        ),
        Index("ix_workflow_event_replay", "execution_id", "sequence"),
        Index("ix_workflow_event_tenant_created", "tenant_id", "created_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    execution_id: Mapped[str] = mapped_column(ForeignKey(EXECUTION_FK), nullable=False)
    sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_key: Mapped[str] = mapped_column(String(255), nullable=False)
    type: Mapped[str] = mapped_column(String(128), nullable=False)
    node_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ChatEvent(Base):
    """Durable ordered chat event used for reconnect and reconciliation."""

    __tablename__ = "chat_events"
    __table_args__ = (
        UniqueConstraint(
            "conversation_id",
            "sequence",
            name="uq_chat_events_conversation_sequence",
        ),
        UniqueConstraint(
            "conversation_id",
            "event_key",
            name="uq_chat_events_conversation_event_key",
        ),
        Index("ix_chat_event_replay", "conversation_id", "sequence"),
        Index("ix_chat_event_tenant_created", "tenant_id", "created_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    project_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    conversation_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_key: Mapped[str] = mapped_column(String(255), nullable=False)
    type: Mapped[str] = mapped_column(String(128), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ChatSession(Base):
    __tablename__ = "chat_sessions"
    __table_args__ = (
        UniqueConstraint("tenant_id", "conversation_id"),
        Index("ix_chat_session_active", "tenant_id", "status", "updated_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    project_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    conversation_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    agent_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    next_event_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
    stopped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class TeaPartySession(Base):
    """Durable collaborative-session state; web processes never own its lifecycle."""

    __tablename__ = "tea_party_sessions"
    __table_args__ = (
        UniqueConstraint("tenant_id", "external_session_id"),
        Index("ix_tea_party_active", "tenant_id", "active", "updated_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    external_session_id: Mapped[str] = mapped_column(String(255), nullable=False)
    name: Mapped[str] = mapped_column(String(500), nullable=False)
    topic: Mapped[str] = mapped_column(Text, nullable=False, default="")
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    stop_requested: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    round: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    members: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    messages: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    whiteboard_notes: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, default=list
    )
    running_agents: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    run_logs: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class EventReplayCursor(Base):
    """Leased replay floor that retention must not cross."""

    __tablename__ = "event_replay_cursors"
    __table_args__ = (
        UniqueConstraint("tenant_id", "channel", "stream_id", "subscriber_id"),
        Index("ix_event_cursor_active", "channel", "stream_id", "expires_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    channel: Mapped[str] = mapped_column(String(32), nullable=False)
    stream_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    subscriber_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    project_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    conversation_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    after_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class WorkflowArtifactReference(Base):
    __tablename__ = "workflow_artifact_references"
    __table_args__ = (
        UniqueConstraint("execution_id", "object_id", "role"),
        Index("ix_workflow_artifact_execution", "execution_id", "created_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    execution_id: Mapped[str] = mapped_column(ForeignKey(EXECUTION_FK), nullable=False)
    activation_id: Mapped[str | None] = mapped_column(ForeignKey(ACTIVATION_FK))
    object_id: Mapped[str] = mapped_column(String(255), nullable=False)
    role: Mapped[str] = mapped_column(String(64), nullable=False)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class WorkflowIdempotencyRecord(Base):
    __tablename__ = "workflow_idempotency_records"
    __table_args__ = (
        UniqueConstraint("tenant_id", "scope", "idempotency_key"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    tenant_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    scope: Mapped[str] = mapped_column(String(128), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False)
    request_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    response: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    encrypted_recovery_data: Mapped[bytes | None] = mapped_column(LargeBinary)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
