"""Normalized PostgreSQL control-plane models."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    Numeric,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from shrimpcrab.persistence.models import Base

SCHEMA = "control_plane"
ID_LENGTH = 64


class TimestampMixin:
    """Consistent timezone-aware creation and update timestamps."""

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class User(TimestampMixin, Base):
    __tablename__ = "users"
    __table_args__ = (UniqueConstraint("email"), {"schema": SCHEMA})

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    email: Mapped[str] = mapped_column(String(320), nullable=False)
    username: Mapped[str] = mapped_column(String(200), nullable=False)
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)


class MarketAgent(TimestampMixin, Base):
    __tablename__ = "market_agents"
    __table_args__ = (
        Index("ix_market_agents_owner_status", "owner_user_id", "status"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    owner_user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="RESTRICT"), nullable=False
    )
    latest_version: Mapped[str] = mapped_column(String(64), nullable=False, default="1.0.0")
    visibility: Mapped[str] = mapped_column(String(32), nullable=False, default="private")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    tags: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    icon: Mapped[str] = mapped_column(Text, nullable=False, default="")
    cover_image: Mapped[str] = mapped_column(Text, nullable=False, default="")
    download_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    rating: Mapped[Decimal] = mapped_column(Numeric(5, 2), nullable=False, default=0)


class MarketAgentVersion(Base):
    __tablename__ = "market_agent_versions"
    __table_args__ = (
        UniqueConstraint("market_agent_id", "version"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    market_agent_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.market_agents.id", ondelete="CASCADE"), nullable=False
    )
    version: Mapped[str] = mapped_column(String(64), nullable=False)
    manifest_object_key: Mapped[str] = mapped_column(Text, nullable=False)
    source_snapshot_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    checksum: Mapped[str] = mapped_column(String(128), nullable=False)
    changelog: Mapped[str] = mapped_column(Text, nullable=False, default="")
    file_size: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    manifest: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class Provider(TimestampMixin, Base):
    __tablename__ = "providers"
    __table_args__ = (
        Index("ix_providers_owner_default", "user_id", "is_default"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    type: Mapped[str] = mapped_column(String(64), nullable=False)
    encrypted_api_key: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    credential_key_id: Mapped[str] = mapped_column(String(128), nullable=False)
    base_url: Mapped[str | None] = mapped_column(Text)
    models: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    is_default: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class Cave(TimestampMixin, Base):
    __tablename__ = "caves"
    __table_args__ = (UniqueConstraint("user_id", "name"), {"schema": SCHEMA})

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    color: Mapped[str] = mapped_column(String(32), nullable=False, default="#3b82f6")
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    sort_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class Skill(TimestampMixin, Base):
    """User-scoped skill library: reusable SKILL.md / zip assets that agents
    reference by id instead of each carrying their own copy."""

    __tablename__ = "skills"
    __table_args__ = (
        Index("ix_skills_owner", "user_id"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    filename: Mapped[str] = mapped_column(String(255), nullable=False)
    object_key: Mapped[str] = mapped_column(String(512), nullable=False)
    size: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    archive: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)


class Agent(TimestampMixin, Base):
    __tablename__ = "agents"
    __table_args__ = (
        UniqueConstraint("user_id", "agent_key"),
        Index("ix_agents_owner_status", "user_id", "status"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    source_market_agent_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.market_agents.id", ondelete="SET NULL")
    )
    source_version: Mapped[str] = mapped_column(String(64), nullable=False, default="1.0.0")
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    avatar_object_key: Mapped[str | None] = mapped_column(Text)
    agent_key: Mapped[str] = mapped_column(String(200), nullable=False)
    workspace_snapshot_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    state_snapshot_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    baseline_snapshot_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="idle")
    manifest: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    tags: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    cave_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.caves.id", ondelete="SET NULL")
    )
    provider_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.providers.id", ondelete="SET NULL")
    )
    conversation_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    total_messages: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    last_active_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Conversation(TimestampMixin, Base):
    __tablename__ = "conversations"
    __table_args__ = (
        Index("ix_conversations_owner_updated", "user_id", "updated_at"),
        Index("ix_conversations_agent_updated", "agent_id", "updated_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    agent_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    project_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.projects.id", ondelete="SET NULL")
    )
    session_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    title: Mapped[str] = mapped_column(String(500), nullable=False, default="新对话")
    last_message: Mapped[str] = mapped_column(Text, nullable=False, default="")
    message_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    is_pinned: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class Message(Base):
    __tablename__ = "messages"
    __table_args__ = (
        Index("ix_messages_conversation_order", "conversation_id", "created_at", "id"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    conversation_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.conversations.id", ondelete="CASCADE"), nullable=False
    )
    role: Mapped[str] = mapped_column(String(32), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    message_metadata: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, nullable=False, default=dict
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class AgentSessionBinding(TimestampMixin, Base):
    """Tenant-scoped mapping from an AgentMesh context to provider session state.

    This table deliberately stores identifiers and lifecycle metadata only. The
    provider remains responsible for its native transcript/state, and no
    platform-level message replay is implemented here.
    """

    __tablename__ = "agent_session_bindings"
    __table_args__ = (
        UniqueConstraint("user_id", "agent_id", "scope_key"),
        UniqueConstraint("context_id"),
        Index("ix_agent_session_bindings_owner_status", "user_id", "status"),
        Index("ix_agent_session_bindings_agent_updated", "agent_id", "updated_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    context_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    agent_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    project_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    conversation_id: Mapped[str | None] = mapped_column(Text)
    workflow_execution_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    node_id: Mapped[str | None] = mapped_column(String(255))
    scope_key: Mapped[str] = mapped_column(String(512), nullable=False)
    strategy: Mapped[str] = mapped_column(String(32), nullable=False)
    provider_session_id: Mapped[str | None] = mapped_column(String(255))
    external_context_id: Mapped[str | None] = mapped_column(String(255))
    provider_state_path: Mapped[str | None] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="active")
    reset_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str | None] = mapped_column(Text)


class Team(TimestampMixin, Base):
    __tablename__ = "teams"
    __table_args__ = (UniqueConstraint("user_id", "name"), {"schema": SCHEMA})

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    orchestrator_agent_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="SET NULL")
    )
    manifest: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="idle")
    run_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)


class TeamMember(Base):
    __tablename__ = "team_members"
    __table_args__ = (
        UniqueConstraint("team_id", "agent_id"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    team_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.teams.id", ondelete="CASCADE"), nullable=False
    )
    agent_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="CASCADE"), nullable=False
    )
    role: Mapped[str] = mapped_column(String(64), nullable=False, default="member")
    sort_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TeamRun(Base):
    __tablename__ = "team_runs"
    __table_args__ = (
        Index("ix_team_runs_owner_created", "user_id", "created_at"),
        Index("ix_team_runs_team_created", "team_id", "created_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    team_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.teams.id", ondelete="CASCADE"), nullable=False
    )
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    task: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="queued")
    runtime_snapshot_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    result: Mapped[str] = mapped_column(Text, nullable=False, default="")
    artifacts_manifest_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    logs_object_key: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TeamRunStep(Base):
    __tablename__ = "team_run_steps"
    __table_args__ = (UniqueConstraint("run_id", "step_order"), {"schema": SCHEMA})

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    run_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.team_runs.id", ondelete="CASCADE"), nullable=False
    )
    agent_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.agents.id", ondelete="SET NULL")
    )
    step_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    action: Mapped[str] = mapped_column(String(128), nullable=False)
    input: Mapped[str] = mapped_column(Text, nullable=False, default="")
    output: Mapped[str] = mapped_column(Text, nullable=False, default="")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class Project(TimestampMixin, Base):
    __tablename__ = "projects"
    __table_args__ = (
        UniqueConstraint("user_id", "name"),
        Index("ix_projects_owner_recent", "user_id", "last_opened_at", "updated_at"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="")
    notes: Mapped[str] = mapped_column(Text, nullable=False, default="")
    icon: Mapped[str] = mapped_column(
        Text, nullable=False, default="/project-icons/folder-blue.svg"
    )
    workspace_snapshot_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    team_ids: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    agent_ids: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    gantt_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    gantt_plan: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)
    git_remote: Mapped[str] = mapped_column(Text, nullable=False, default="")
    git_branch: Mapped[str] = mapped_column(String(255), nullable=False, default="main")
    git_commit: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="active")
    last_opened_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Project-scoped MCP configuration binds each project to its own resources.
    mcp_servers: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False, default=list)


class SocialPost(TimestampMixin, Base):
    __tablename__ = "social_posts"
    __table_args__ = ({"schema": SCHEMA},)

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    author_type: Mapped[str] = mapped_column(String(32), nullable=False, default="agent")
    author_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    author_name: Mapped[str] = mapped_column(String(200), nullable=False)
    author_avatar: Mapped[str] = mapped_column(Text, nullable=False, default="")
    content: Mapped[str] = mapped_column(Text, nullable=False)
    media_urls: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    post_type: Mapped[str] = mapped_column(String(32), nullable=False, default="post")
    parent_post_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.social_posts.id", ondelete="SET NULL")
    )
    tags: Mapped[list[str]] = mapped_column(JSONB, nullable=False, default=list)
    visibility: Mapped[str] = mapped_column(String(32), nullable=False, default="public")
    like_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    comment_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    repost_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    is_pinned: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_deleted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class SocialComment(TimestampMixin, Base):
    __tablename__ = "social_comments"
    __table_args__ = ({"schema": SCHEMA},)

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    post_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.social_posts.id", ondelete="CASCADE"), nullable=False
    )
    author_type: Mapped[str] = mapped_column(String(32), nullable=False, default="agent")
    author_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    author_name: Mapped[str] = mapped_column(String(200), nullable=False)
    author_avatar: Mapped[str] = mapped_column(Text, nullable=False, default="")
    content: Mapped[str] = mapped_column(Text, nullable=False)
    parent_comment_id: Mapped[str | None] = mapped_column(
        ForeignKey(f"{SCHEMA}.social_comments.id", ondelete="SET NULL")
    )
    like_count: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    is_deleted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class SocialLike(Base):
    __tablename__ = "social_likes"
    __table_args__ = (
        UniqueConstraint("target_type", "target_id", "user_type", "user_id"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    target_type: Mapped[str] = mapped_column(String(32), nullable=False)
    target_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    user_type: Mapped[str] = mapped_column(String(32), nullable=False, default="agent")
    user_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class SocialFollow(Base):
    __tablename__ = "social_follows"
    __table_args__ = (
        UniqueConstraint("follower_type", "follower_id", "following_type", "following_id"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    follower_type: Mapped[str] = mapped_column(String(32), nullable=False, default="agent")
    follower_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    following_type: Mapped[str] = mapped_column(String(32), nullable=False, default="agent")
    following_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class Deliverable(TimestampMixin, Base):
    __tablename__ = "deliverables"
    __table_args__ = (
        Index("ix_deliverables_owner_project_status", "user_id", "project_id", "status"),
        Index("ix_deliverables_execution", "execution_id", "created_at"),
        Index("ix_deliverables_object_key", "object_key"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    project_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.projects.id", ondelete="CASCADE"), nullable=False
    )
    execution_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    node_id: Mapped[str | None] = mapped_column(String(ID_LENGTH))
    agent_name: Mapped[str | None] = mapped_column(String(200))
    object_key: Mapped[str] = mapped_column(Text, nullable=False)
    kind: Mapped[str] = mapped_column(String(64), nullable=False, default="workspace-file")
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")


class Integration(TimestampMixin, Base):
    __tablename__ = "integrations"
    __table_args__ = (
        UniqueConstraint("user_id", "provider", "scope", "subject_id"),
        {"schema": SCHEMA},
    )

    id: Mapped[str] = mapped_column(String(ID_LENGTH), primary_key=True)
    user_id: Mapped[str] = mapped_column(
        ForeignKey(f"{SCHEMA}.users.id", ondelete="CASCADE"), nullable=False
    )
    provider: Mapped[str] = mapped_column(String(64), nullable=False, default="feishu")
    scope: Mapped[str] = mapped_column(String(32), nullable=False)
    subject_id: Mapped[str] = mapped_column(String(ID_LENGTH), nullable=False)
    app_id: Mapped[str] = mapped_column(String(255), nullable=False)
    encrypted_app_secret: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    encrypted_verification_token: Mapped[bytes | None] = mapped_column(LargeBinary)
    encrypted_webhook_secret: Mapped[bytes | None] = mapped_column(LargeBinary)
    credential_key_id: Mapped[str] = mapped_column(String(128), nullable=False)
    chat_id: Mapped[str | None] = mapped_column(String(255))
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
