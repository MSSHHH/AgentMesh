"""add control-plane and durable queue query indexes

Revision ID: 0004_query_indexes
Revises: 0003_durability
Create Date: 2026-07-31 09:00:00.000000
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0004_query_indexes"
down_revision: str | None = "0003_durability"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "ix_market_agents_owner_status",
        "market_agents",
        ["owner_user_id", "status"],
        schema="control_plane",
    )
    op.create_index(
        "ix_providers_owner_default",
        "providers",
        ["user_id", "is_default"],
        schema="control_plane",
    )
    op.create_index(
        "ix_agents_owner_status",
        "agents",
        ["user_id", "status"],
        schema="control_plane",
    )
    op.create_index(
        "ix_conversations_owner_updated",
        "conversations",
        ["user_id", "updated_at"],
        schema="control_plane",
    )
    op.create_index(
        "ix_conversations_agent_updated",
        "conversations",
        ["agent_id", "updated_at"],
        schema="control_plane",
    )
    op.create_index(
        "ix_messages_conversation_order",
        "messages",
        ["conversation_id", "created_at", "id"],
        schema="control_plane",
    )
    op.create_index(
        "ix_team_runs_owner_created",
        "team_runs",
        ["user_id", "created_at"],
        schema="control_plane",
    )
    op.create_index(
        "ix_team_runs_team_created",
        "team_runs",
        ["team_id", "created_at"],
        schema="control_plane",
    )
    op.create_index(
        "ix_projects_owner_recent",
        "projects",
        ["user_id", "last_opened_at", "updated_at"],
        schema="control_plane",
    )
    op.create_index(
        "ix_deliverables_owner_project_status",
        "deliverables",
        ["user_id", "project_id", "status"],
        schema="control_plane",
    )
    op.create_index(
        "ix_deliverables_execution",
        "deliverables",
        ["execution_id", "created_at"],
        schema="control_plane",
    )
    op.create_index(
        "ix_deliverables_object_key",
        "deliverables",
        ["object_key"],
        schema="control_plane",
    )
    op.create_index(
        "ix_outbox_available_unpublished",
        "outbox_events",
        ["available_at", "id"],
        schema="control_plane",
        postgresql_where="published_at IS NULL",
    )
    op.create_index(
        "ix_background_jobs_available",
        "background_jobs",
        ["queue", "status", "priority", "available_at", "id"],
        schema="workflow_runtime",
        postgresql_where="status IN ('queued', 'retry')",
    )
    op.create_index(
        "ix_background_jobs_lease_expiry",
        "background_jobs",
        ["queue", "lease_expires_at", "id"],
        schema="workflow_runtime",
        postgresql_where="status = 'leased'",
    )
    op.create_index(
        "ix_background_jobs_tenant_created",
        "background_jobs",
        ["tenant_id", "created_at"],
        schema="workflow_runtime",
    )


def downgrade() -> None:
    """Downgrade intentionally retained for Alembic reversibility.

    Production execution requires the documented manual rollback gate.
    """

    op.drop_index(
        "ix_background_jobs_tenant_created",
        table_name="background_jobs",
        schema="workflow_runtime",
    )
    op.drop_index(
        "ix_background_jobs_lease_expiry",
        table_name="background_jobs",
        schema="workflow_runtime",
    )
    op.drop_index(
        "ix_background_jobs_available",
        table_name="background_jobs",
        schema="workflow_runtime",
    )
    op.drop_index(
        "ix_outbox_available_unpublished",
        table_name="outbox_events",
        schema="control_plane",
    )
    for name, table in (
        ("ix_deliverables_object_key", "deliverables"),
        ("ix_deliverables_execution", "deliverables"),
        ("ix_deliverables_owner_project_status", "deliverables"),
        ("ix_projects_owner_recent", "projects"),
        ("ix_team_runs_team_created", "team_runs"),
        ("ix_team_runs_owner_created", "team_runs"),
        ("ix_messages_conversation_order", "messages"),
        ("ix_conversations_agent_updated", "conversations"),
        ("ix_conversations_owner_updated", "conversations"),
        ("ix_agents_owner_status", "agents"),
        ("ix_providers_owner_default", "providers"),
        ("ix_market_agents_owner_status", "market_agents"),
    ):
        op.drop_index(name, table_name=table, schema="control_plane")
