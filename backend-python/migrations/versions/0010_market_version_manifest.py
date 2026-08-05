"""Store the published market agent manifest inline for A2A adoption."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0010_market_version_manifest"
down_revision: str | None = "0009_workflow_pause"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "market_agent_versions",
        sa.Column(
            "manifest",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        schema="control_plane",
    )


def downgrade() -> None:
    op.drop_column(
        "market_agent_versions",
        "manifest",
        schema="control_plane",
    )
