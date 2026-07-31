"""Seed the immutable official marketplace Agent used by existing clients."""

from collections.abc import Sequence

from alembic import op

revision: str = "0008_official_market_seed"
down_revision: str | None = "0007_tea_party_sessions"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

def upgrade() -> None:
    op.execute(
        """
        INSERT INTO control_plane.users
          (id, email, username, password_hash, created_at, updated_at)
        VALUES
          ('openclaw-official', 'official@openclaw.invalid',
           'OpenClaw Official', 'login-disabled',
           '2025-01-01T00:00:00Z', '2025-01-01T00:00:00Z')
        ON CONFLICT (id) DO NOTHING
        """
    )
    op.execute(
        """
        INSERT INTO control_plane.market_agents
          (id, name, description, owner_user_id, latest_version, visibility,
           status, tags, icon, cover_image, download_count, rating,
           created_at, updated_at)
        VALUES
          ('official-openclaw-agent', '官方agent',
           'Official OpenClaw workspace agent template.',
           'openclaw-official', '1.0.0', 'public', 'active',
           '["official-agent","official-lobster","quick-adopt",'
           '"openclaw-workspace","platform:openclaw"]'::jsonb,
           '/claw_profile/03.png', '', 0, 0,
           '2025-01-01T00:00:00Z', '2025-01-01T00:00:00Z')
        ON CONFLICT (id) DO NOTHING
        """
    )
    op.execute(
        """
        INSERT INTO control_plane.market_agent_versions
          (id, market_agent_id, version, manifest_object_key,
           source_snapshot_id, checksum, changelog, file_size, created_at)
        VALUES
          ('official-openclaw-agent-v1', 'official-openclaw-agent', '1.0.0',
           'builtin://official-openclaw-agent/1.0.0', NULL,
           'b4bb1d7f72c73394ae88354450e32b572d9b11f89eec8cf074efbbd463c7ec38',
           'Initial official template', 997, '2025-01-01T00:00:00Z')
        ON CONFLICT (id) DO NOTHING
        """
    )


def downgrade() -> None:
    op.execute(
        "DELETE FROM control_plane.market_agent_versions "
        "WHERE id = 'official-openclaw-agent-v1'"
    )
    op.execute(
        "DELETE FROM control_plane.market_agents "
        "WHERE id = 'official-openclaw-agent'"
    )
    op.execute(
        "DELETE FROM control_plane.users "
        "WHERE id = 'openclaw-official'"
    )
