"""Create platform schemas and required extensions.

Revision ID: 0001_platform_schemas
Revises:
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0001_platform_schemas"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SCHEMAS = ("control_plane", "workflow_runtime", "project_memory")


def upgrade() -> None:
    """Create extensions and logical ownership schemas idempotently."""

    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.execute("CREATE EXTENSION IF NOT EXISTS pgcrypto")
    for schema in SCHEMAS:
        op.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')


def downgrade() -> None:
    """Remove empty logical schemas; shared extensions intentionally remain."""

    for schema in reversed(SCHEMAS):
        op.execute(f'DROP SCHEMA IF EXISTS "{schema}"')
