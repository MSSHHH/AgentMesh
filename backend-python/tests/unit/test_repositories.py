"""Tenant repository construction and input-boundary tests."""

from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.persistence.control_plane import MarketAgentVersion, Project
from shrimpcrab.persistence.repositories import TenantRepository
from shrimpcrab.principal import Principal


@pytest.mark.unit
def test_repository_requires_declared_owner_and_id_attributes() -> None:
    session = AsyncMock(spec=AsyncSession)

    with pytest.raises(TypeError, match="owner attribute"):
        TenantRepository(session, MarketAgentVersion)
    with pytest.raises(TypeError, match="id attribute"):
        TenantRepository(session, Project, id_attribute="missing")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_repository_rejects_unsafe_list_limits() -> None:
    repository = TenantRepository(AsyncMock(spec=AsyncSession), Project)
    principal = Principal("fixture-user")

    with pytest.raises(ValueError, match="between 1 and 1000"):
        await repository.list(principal, limit=0)
    with pytest.raises(ValueError, match="between 1 and 1000"):
        await repository.list(principal, limit=1001)
