"""Database composition-boundary unit tests."""

from typing import cast
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from shrimpcrab.config import DatabaseSettings
from shrimpcrab.persistence.database import Database


@pytest.mark.unit
@pytest.mark.asyncio
async def test_dispose_delegates_to_engine() -> None:
    database = Database(DatabaseSettings())
    engine = AsyncMock()
    database.engine = cast(AsyncEngine, engine)

    await database.dispose()

    engine.dispose.assert_awaited_once()
