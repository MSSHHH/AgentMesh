"""Control-plane metadata normalization tests."""

import pytest
from sqlalchemy import Boolean, DateTime, LargeBinary
from sqlalchemy.dialects.postgresql import JSONB

from shrimpcrab.persistence.models import Base


@pytest.mark.unit
def test_control_plane_contains_all_current_legacy_entities() -> None:
    tables = {
        table.name: table
        for table in Base.metadata.tables.values()
        if table.schema == "control_plane" and table.name != "outbox_events"
    }

    assert set(tables) == {
        "agent_session_bindings",
        "agents",
        "caves",
        "conversations",
        "deliverables",
        "integrations",
        "market_agent_versions",
        "market_agents",
        "messages",
        "projects",
        "providers",
        "social_comments",
        "social_follows",
        "social_likes",
        "social_posts",
        "skills",
        "team_members",
        "team_run_steps",
        "team_runs",
        "teams",
        "users",
    }


@pytest.mark.unit
def test_legacy_encoded_values_use_native_postgresql_types() -> None:
    tables = Base.metadata.tables

    assert isinstance(tables["control_plane.projects"].c.gantt_enabled.type, Boolean)
    assert isinstance(tables["control_plane.projects"].c.gantt_plan.type, JSONB)
    assert isinstance(tables["control_plane.users"].c.created_at.type, DateTime)
    assert tables["control_plane.users"].c.created_at.type.timezone is True
    assert isinstance(tables["control_plane.providers"].c.encrypted_api_key.type, LargeBinary)


@pytest.mark.unit
def test_hot_control_plane_queries_have_explicit_indexes() -> None:
    indexes = {index.name for table in Base.metadata.tables.values() for index in table.indexes}

    assert {
        "ix_projects_owner_recent",
        "ix_conversations_owner_updated",
        "ix_messages_conversation_order",
        "ix_deliverables_owner_project_status",
        "ix_deliverables_execution",
        "ix_deliverables_object_key",
    } <= indexes
