"""add chat events and leased replay cursors

Revision ID: 0006_event_replay_retention
Revises: 0005_workflow_runtime
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0006_event_replay_retention"
down_revision: str | None = "0005_workflow_runtime"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SCHEMA = "workflow_runtime"


def upgrade() -> None:
    op.add_column(
        "providers",
        sa.Column(
            "is_archived",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
        schema="control_plane",
    )
    op.add_column(
        "conversations",
        sa.Column("project_id", sa.String(64)),
        schema="control_plane",
    )
    op.create_foreign_key(
        "fk_conversations_project_id_projects",
        "conversations",
        "projects",
        ["project_id"],
        ["id"],
        source_schema="control_plane",
        referent_schema="control_plane",
        ondelete="SET NULL",
    )
    op.create_table(
        "chat_events",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(64), nullable=False),
        sa.Column("project_id", sa.String(64)),
        sa.Column("conversation_id", sa.String(64), nullable=False),
        sa.Column("sequence", sa.BigInteger(), nullable=False),
        sa.Column("event_key", sa.String(255), nullable=False),
        sa.Column("type", sa.String(128), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.UniqueConstraint(
            "conversation_id",
            "sequence",
            name="uq_chat_events_conversation_sequence",
        ),
        sa.UniqueConstraint(
            "conversation_id",
            "event_key",
            name="uq_chat_events_conversation_event_key",
        ),
        schema=SCHEMA,
    )
    op.create_index(
        "ix_chat_event_replay",
        "chat_events",
        ["conversation_id", "sequence"],
        schema=SCHEMA,
    )
    op.create_index(
        "ix_chat_event_tenant_created",
        "chat_events",
        ["tenant_id", "created_at"],
        schema=SCHEMA,
    )
    op.create_table(
        "chat_sessions",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(64), nullable=False),
        sa.Column("project_id", sa.String(64)),
        sa.Column("conversation_id", sa.String(64), nullable=False),
        sa.Column("agent_id", sa.String(64), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column(
            "next_event_sequence",
            sa.BigInteger(),
            nullable=False,
            server_default="1",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column("stopped_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("tenant_id", "conversation_id"),
        schema=SCHEMA,
    )
    op.create_index(
        "ix_chat_session_active",
        "chat_sessions",
        ["tenant_id", "status", "updated_at"],
        schema=SCHEMA,
    )
    op.create_table(
        "event_replay_cursors",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("tenant_id", sa.String(64), nullable=False),
        sa.Column("channel", sa.String(32), nullable=False),
        sa.Column("stream_id", sa.String(64), nullable=False),
        sa.Column("subscriber_id", sa.String(64), nullable=False),
        sa.Column("project_id", sa.String(64)),
        sa.Column("conversation_id", sa.String(64)),
        sa.Column("after_sequence", sa.BigInteger(), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.UniqueConstraint(
            "tenant_id",
            "channel",
            "stream_id",
            "subscriber_id",
        ),
        schema=SCHEMA,
    )
    op.create_index(
        "ix_event_cursor_active",
        "event_replay_cursors",
        ["channel", "stream_id", "expires_at"],
        schema=SCHEMA,
    )


def downgrade() -> None:
    """Reverse only when an operator explicitly invokes Alembic downgrade."""

    op.drop_table("event_replay_cursors", schema=SCHEMA)
    op.drop_table("chat_sessions", schema=SCHEMA)
    op.drop_table("chat_events", schema=SCHEMA)
    op.drop_constraint(
        "fk_conversations_project_id_projects",
        "conversations",
        schema="control_plane",
        type_="foreignkey",
    )
    op.drop_column("conversations", "project_id", schema="control_plane")
    op.drop_column("providers", "is_archived", schema="control_plane")
