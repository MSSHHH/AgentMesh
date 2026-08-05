"""Add durable user pause/resume for running workflow executions."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0009_workflow_pause"
down_revision: str | None = "0008_official_market_seed"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "workflow_executions",
        sa.Column("pause_requested_at", sa.DateTime(timezone=True), nullable=True),
        schema="workflow_runtime",
    )
    op.drop_index(
        "ix_workflow_execution_active",
        table_name="workflow_executions",
        schema="workflow_runtime",
    )
    op.create_index(
        "ix_workflow_execution_active",
        "workflow_executions",
        ["status", "updated_at"],
        schema="workflow_runtime",
        postgresql_where=sa.text(
            "status IN ('queued', 'running', 'interrupted', 'paused', 'cancelling')"
        ),
    )


def downgrade() -> None:
    op.drop_index(
        "ix_workflow_execution_active",
        table_name="workflow_executions",
        schema="workflow_runtime",
    )
    op.create_index(
        "ix_workflow_execution_active",
        "workflow_executions",
        ["status", "updated_at"],
        schema="workflow_runtime",
        postgresql_where=sa.text(
            "status IN ('queued', 'running', 'interrupted', 'cancelling')"
        ),
    )
    op.drop_column(
        "workflow_executions",
        "pause_requested_at",
        schema="workflow_runtime",
    )
