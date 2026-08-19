"""Persist AgentMesh-to-provider session bindings."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0013_agent_session_bindings"
down_revision: str | None = "0012_project_mcp_servers"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "agent_session_bindings",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("context_id", sa.String(length=64), nullable=False),
        sa.Column(
            "user_id",
            sa.String(length=64),
            sa.ForeignKey(
                "control_plane.users.id",
                ondelete="CASCADE",
                name="fk_agent_session_bindings_user_id_users",
            ),
            nullable=False,
        ),
        sa.Column(
            "agent_id",
            sa.String(length=64),
            sa.ForeignKey(
                "control_plane.agents.id",
                ondelete="CASCADE",
                name="fk_agent_session_bindings_agent_id_agents",
            ),
            nullable=False,
        ),
        sa.Column("project_id", sa.String(length=64)),
        sa.Column("conversation_id", sa.Text()),
        sa.Column("workflow_execution_id", sa.String(length=64)),
        sa.Column("node_id", sa.String(length=255)),
        sa.Column("scope_key", sa.String(length=512), nullable=False),
        sa.Column("strategy", sa.String(length=32), nullable=False),
        sa.Column("provider_session_id", sa.String(length=255)),
        sa.Column("external_context_id", sa.String(length=255)),
        sa.Column("provider_state_path", sa.Text()),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="active"),
        sa.Column("reset_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_error", sa.Text()),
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
            "user_id",
            "agent_id",
            "scope_key",
            name="uq_agent_session_bindings_user_id",
        ),
        sa.UniqueConstraint("context_id", name="uq_agent_session_bindings_context_id"),
        schema="control_plane",
    )
    op.create_index(
        "ix_agent_session_bindings_owner_status",
        "agent_session_bindings",
        ["user_id", "status"],
        schema="control_plane",
    )
    op.create_index(
        "ix_agent_session_bindings_agent_updated",
        "agent_session_bindings",
        ["agent_id", "updated_at"],
        schema="control_plane",
    )


def downgrade() -> None:
    op.drop_index(
        "ix_agent_session_bindings_agent_updated",
        table_name="agent_session_bindings",
        schema="control_plane",
    )
    op.drop_index(
        "ix_agent_session_bindings_owner_status",
        table_name="agent_session_bindings",
        schema="control_plane",
    )
    op.drop_table("agent_session_bindings", schema="control_plane")
