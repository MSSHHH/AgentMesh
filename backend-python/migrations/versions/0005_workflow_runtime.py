"""add authoritative durable workflow runtime

Revision ID: 0005_workflow_runtime
Revises: 0004_query_indexes
Create Date: 2026-07-31 15:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0005_workflow_runtime"
down_revision: str | None = "0004_query_indexes"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None
SCHEMA = "workflow_runtime"
JSONB = postgresql.JSONB(astext_type=sa.Text())


def _timestamps() -> list[sa.Column[object]]:
    return [
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        )
    ]


def upgrade() -> None:
    op.create_table(
        "workflow_definition_snapshots",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(64), nullable=False),
        sa.Column("name", sa.String(255), nullable=False),
        sa.Column("schema_version", sa.String(32), nullable=False),
        sa.Column("dsl", JSONB, nullable=False),
        sa.Column("normalized_ir", JSONB, nullable=False),
        sa.Column("content_sha256", sa.String(64), nullable=False),
        *_timestamps(),
        sa.UniqueConstraint("tenant_id", "content_sha256"),
        schema=SCHEMA,
    )
    op.create_table(
        "workflow_executions",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(64), nullable=False),
        sa.Column("project_id", sa.String(64)),
        sa.Column(
            "definition_snapshot_id",
            sa.String(64),
            sa.ForeignKey(f"{SCHEMA}.workflow_definition_snapshots.id"),
            nullable=False,
        ),
        sa.Column("idempotency_key", sa.String(255), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("input", JSONB, nullable=False),
        sa.Column("state", JSONB, nullable=False),
        sa.Column("final_result", JSONB),
        sa.Column("error_code", sa.String(128)),
        sa.Column("error_detail", sa.Text()),
        sa.Column("next_event_sequence", sa.BigInteger(), nullable=False),
        sa.Column("timeout_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("cancel_requested_at", sa.DateTime(timezone=True)),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("tenant_id", "idempotency_key"),
        schema=SCHEMA,
    )
    _execution_indexes()
    op.create_table(
        "workflow_activations",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column(
            "execution_id",
            sa.String(64),
            sa.ForeignKey(f"{SCHEMA}.workflow_executions.id"),
            nullable=False,
        ),
        sa.Column("node_id", sa.String(64), nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("input", JSONB),
        sa.Column("output", JSONB),
        sa.Column("error_code", sa.String(128)),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("execution_id", "node_id", "ordinal"),
        schema=SCHEMA,
    )
    op.create_index(
        "ix_workflow_activation_execution_status",
        "workflow_activations",
        ["execution_id", "status", "ordinal"],
        schema=SCHEMA,
    )
    op.create_table(
        "workflow_attempts",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column(
            "activation_id",
            sa.String(64),
            sa.ForeignKey(f"{SCHEMA}.workflow_activations.id"),
            nullable=False,
        ),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("worker_id", sa.String(255), nullable=False),
        sa.Column("lease_token", sa.String(64)),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("heartbeat_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.Column("error_code", sa.String(128)),
        sa.Column("error_detail", sa.Text()),
        sa.Column("orphaned", sa.Boolean(), nullable=False),
        sa.UniqueConstraint("activation_id", "attempt_number"),
        schema=SCHEMA,
    )
    op.create_index(
        "ix_workflow_attempt_activation",
        "workflow_attempts",
        ["activation_id", "attempt_number"],
        schema=SCHEMA,
    )
    _create_support_tables()


def _execution_indexes() -> None:
    op.create_index(
        "ix_workflow_execution_tenant_created",
        "workflow_executions",
        ["tenant_id", "created_at", "id"],
        schema=SCHEMA,
    )
    op.create_index(
        "ix_workflow_execution_project_created",
        "workflow_executions",
        ["tenant_id", "project_id", "created_at"],
        schema=SCHEMA,
    )
    op.create_index(
        "ix_workflow_execution_active",
        "workflow_executions",
        ["status", "updated_at"],
        schema=SCHEMA,
        postgresql_where="status IN ('queued', 'running', 'interrupted', 'cancelling')",
    )


def _create_support_tables() -> None:
    tables = (
        (
            "workflow_checkpoints",
            [
                sa.Column("id", sa.String(64), primary_key=True),
                sa.Column(
                    "execution_id",
                    sa.String(64),
                    sa.ForeignKey(f"{SCHEMA}.workflow_executions.id"),
                    nullable=False,
                ),
                sa.Column("sequence", sa.BigInteger(), nullable=False),
                sa.Column("state", JSONB, nullable=False),
                sa.Column("adk_events", JSONB, nullable=False),
                *_timestamps(),
                sa.UniqueConstraint("execution_id", "sequence"),
            ],
        ),
        (
            "workflow_interrupts",
            [
                sa.Column("id", sa.String(64), primary_key=True),
                sa.Column(
                    "execution_id",
                    sa.String(64),
                    sa.ForeignKey(f"{SCHEMA}.workflow_executions.id"),
                    nullable=False,
                ),
                sa.Column("interrupt_key", sa.String(255), nullable=False),
                sa.Column("node_id", sa.String(64), nullable=False),
                sa.Column("status", sa.String(32), nullable=False),
                sa.Column("prompt", sa.Text(), nullable=False),
                sa.Column("response_schema", JSONB),
                sa.Column("response", JSONB),
                *_timestamps(),
                sa.Column("responded_at", sa.DateTime(timezone=True)),
                sa.UniqueConstraint("execution_id", "interrupt_key"),
            ],
        ),
        (
            "workflow_pending_messages",
            [
                sa.Column("id", sa.String(64), primary_key=True),
                sa.Column(
                    "execution_id",
                    sa.String(64),
                    sa.ForeignKey(f"{SCHEMA}.workflow_executions.id"),
                    nullable=False,
                ),
                sa.Column("message_key", sa.String(255), nullable=False),
                sa.Column("payload", JSONB, nullable=False),
                *_timestamps(),
                sa.Column("consumed_at", sa.DateTime(timezone=True)),
                sa.UniqueConstraint("execution_id", "message_key"),
            ],
        ),
        (
            "workflow_events",
            [
                sa.Column("id", sa.String(64), primary_key=True),
                sa.Column("tenant_id", sa.String(64), nullable=False),
                sa.Column(
                    "execution_id",
                    sa.String(64),
                    sa.ForeignKey(f"{SCHEMA}.workflow_executions.id"),
                    nullable=False,
                ),
                sa.Column("sequence", sa.BigInteger(), nullable=False),
                sa.Column("event_key", sa.String(255), nullable=False),
                sa.Column("type", sa.String(128), nullable=False),
                sa.Column("node_id", sa.String(64)),
                sa.Column("payload", JSONB, nullable=False),
                *_timestamps(),
                sa.UniqueConstraint(
                    "execution_id",
                    "sequence",
                    name="uq_workflow_events_execution_sequence",
                ),
                sa.UniqueConstraint(
                    "execution_id",
                    "event_key",
                    name="uq_workflow_events_execution_event_key",
                ),
            ],
        ),
        (
            "workflow_artifact_references",
            [
                sa.Column("id", sa.String(64), primary_key=True),
                sa.Column(
                    "execution_id",
                    sa.String(64),
                    sa.ForeignKey(f"{SCHEMA}.workflow_executions.id"),
                    nullable=False,
                ),
                sa.Column(
                    "activation_id",
                    sa.String(64),
                    sa.ForeignKey(f"{SCHEMA}.workflow_activations.id"),
                ),
                sa.Column("object_id", sa.String(255), nullable=False),
                sa.Column("role", sa.String(64), nullable=False),
                sa.Column("metadata_json", JSONB, nullable=False),
                *_timestamps(),
                sa.UniqueConstraint("execution_id", "object_id", "role"),
            ],
        ),
        (
            "workflow_idempotency_records",
            [
                sa.Column("id", sa.String(64), primary_key=True),
                sa.Column("tenant_id", sa.String(64), nullable=False),
                sa.Column("scope", sa.String(128), nullable=False),
                sa.Column("idempotency_key", sa.String(255), nullable=False),
                sa.Column("request_sha256", sa.String(64), nullable=False),
                sa.Column("response", JSONB),
                sa.Column("encrypted_recovery_data", sa.LargeBinary()),
                *_timestamps(),
                sa.UniqueConstraint("tenant_id", "scope", "idempotency_key"),
            ],
        ),
    )
    for name, columns in tables:
        op.create_table(name, *columns, schema=SCHEMA)
    op.create_index(
        "ix_workflow_checkpoint_execution",
        "workflow_checkpoints",
        ["execution_id", "sequence"],
        schema=SCHEMA,
    )
    op.create_index(
        "ix_workflow_interrupt_pending",
        "workflow_interrupts",
        ["execution_id", "status", "created_at"],
        schema=SCHEMA,
    )
    op.create_index(
        "ix_workflow_pending_message",
        "workflow_pending_messages",
        ["execution_id", "consumed_at", "created_at"],
        schema=SCHEMA,
    )
    op.create_index(
        "ix_workflow_event_replay", "workflow_events", ["execution_id", "sequence"], schema=SCHEMA
    )
    op.create_index(
        "ix_workflow_event_tenant_created",
        "workflow_events",
        ["tenant_id", "created_at"],
        schema=SCHEMA,
    )
    op.create_index(
        "ix_workflow_artifact_execution",
        "workflow_artifact_references",
        ["execution_id", "created_at"],
        schema=SCHEMA,
    )


def downgrade() -> None:
    for table in (
        "workflow_idempotency_records",
        "workflow_artifact_references",
        "workflow_events",
        "workflow_pending_messages",
        "workflow_interrupts",
        "workflow_checkpoints",
        "workflow_attempts",
        "workflow_activations",
        "workflow_executions",
        "workflow_definition_snapshots",
    ):
        op.drop_table(table, schema=SCHEMA)
