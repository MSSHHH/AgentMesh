"""SQLAlchemy 2 and psycopg3 transaction boundary."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from shrimpcrab.config import DatabaseSettings


class Database:
    """Own the async engine, pool, sessions, and health lifecycle."""

    def __init__(self, settings: DatabaseSettings) -> None:
        self.settings = settings
        self.engine: AsyncEngine = create_async_engine(
            settings.dsn.get_secret_value(),
            pool_size=settings.pool_size,
            max_overflow=settings.max_overflow,
            pool_timeout=settings.pool_timeout_seconds,
            pool_pre_ping=True,
            connect_args={
                "options": f"-c statement_timeout={settings.statement_timeout_ms}",
            },
        )
        self.session_factory = async_sessionmaker(
            bind=self.engine,
            class_=AsyncSession,
            autoflush=False,
            expire_on_commit=False,
        )

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        """Open one session and atomically commit or roll back its work."""

        async with self.session_factory() as session, session.begin():
            yield session

    async def ping(self) -> None:
        """Verify that a pooled connection can execute a bounded query."""

        async with self.engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

    async def dispose(self) -> None:
        """Close all pooled connections during graceful role shutdown."""

        await self.engine.dispose()
