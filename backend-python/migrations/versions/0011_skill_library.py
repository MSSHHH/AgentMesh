"""User-scoped skill library: reusable SKILL.md / zip assets."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0011_skill_library"
down_revision: str | None = "0010_market_version_manifest"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "skills",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "user_id",
            sa.String(length=64),
            sa.ForeignKey(
                "control_plane.users.id", ondelete="CASCADE", name="fk_skills_user_id_users"
            ),
            nullable=False,
        ),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("description", sa.Text(), nullable=False, server_default=""),
        sa.Column("filename", sa.String(length=255), nullable=False),
        sa.Column("object_key", sa.String(length=512), nullable=False),
        sa.Column("size", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("archive", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("version", sa.Integer(), nullable=False, server_default="1"),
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
        schema="control_plane",
    )
    op.create_index(
        "ix_skills_owner",
        "skills",
        ["user_id"],
        schema="control_plane",
    )


def downgrade() -> None:
    op.drop_index("ix_skills_owner", table_name="skills", schema="control_plane")
    op.drop_table("skills", schema="control_plane")
