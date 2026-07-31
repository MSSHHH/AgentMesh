from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import pytest
import psycopg
from psycopg import sql

from shrimpcrab.memory.contracts import CurationJobRequest, SourceManifestItem
from shrimpcrab.memory.db import Database
from shrimpcrab.memory.migrate import migrate_database
from shrimpcrab.memory.repositories.jobs import JobRepository


@pytest.fixture(scope="session")
def postgres_dsn() -> Iterator[str]:
    from testcontainers.community.postgres import PostgresContainer

    with PostgresContainer("pgvector/pgvector:0.8.5-pg16", driver=None) as postgres:
        dsn = postgres.get_connection_url()
        migrate_database(dsn, embedding_dimension=3)
        yield dsn


@pytest.fixture
def isolated_postgres_dsn(postgres_dsn: str) -> Iterator[str]:
    database_name = f"memory_test_{uuid4().hex}"
    parsed_dsn = urlsplit(postgres_dsn)
    isolated_dsn = urlunsplit(
        parsed_dsn._replace(path=f"/{database_name}")
    )
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:
        connection.execute(
            sql.SQL("CREATE DATABASE {}").format(
                sql.Identifier(database_name)
            )
        )
    try:
        yield isolated_dsn
    finally:
        with psycopg.connect(postgres_dsn, autocommit=True) as connection:
            connection.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                    sql.Identifier(database_name)
                )
            )


@pytest.fixture(scope="session")
def database(postgres_dsn: str) -> Iterator[Database]:
    database = Database(postgres_dsn)
    yield database
    database.close()


@pytest.fixture
def db_connection(database: Database):
    with database.transaction() as connection:
        yield connection


@pytest.fixture
def job_repo(database: Database) -> JobRepository:
    with database.transaction() as connection:
        connection.execute("TRUNCATE memory_jobs CASCADE")
    return JobRepository(database)


@pytest.fixture
def curation_request() -> CurationJobRequest:
    return CurationJobRequest(
        schema_version="1.0",
        user_id="user_contract",
        project_id="project_contract",
        execution_id="wf_contract",
        execution_status="succeeded",
        workflow_completed_at=datetime(2026, 7, 26, 10, 5, tzinfo=UTC),
        curator_version="curator-v1",
        total_content_size_bytes=12,
        sources=[
            SourceManifestItem(
                source_id="source_contract",
                source_type="project_document",
                logical_path="docs/architecture.md",
                content_hash="sha256:" + ("a" * 64),
                content_size_bytes=12,
                authority_rank=80,
                observed_at=datetime(2026, 7, 26, tzinfo=UTC),
            )
        ],
    )


@dataclass
class FrozenClock:
    database: Database

    def advance(self, *, seconds: int) -> None:
        with self.database.transaction() as connection:
            connection.execute(
                """
                UPDATE memory_jobs
                SET lease_expires_at = lease_expires_at - make_interval(secs => %s)
                WHERE lease_expires_at IS NOT NULL
                """,
                (seconds,),
            )


@pytest.fixture
def frozen_clock(database: Database) -> FrozenClock:
    return FrozenClock(database)
