"""Idempotent PostgreSQL import with explicit rejected-record evidence."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from psycopg.types.json import Jsonb
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.legacy_migration.exporter import LegacyExport
from shrimpcrab.legacy_migration.transforms import TransformError, transform_record

CredentialTransform = Callable[[str], dict[str, Any]]

TABLE_ORDER = (
    "users",
    "market_agents",
    "market_agent_versions",
    "providers",
    "caves",
    "user_agent_instances",
    "projects",
    "conversations",
    "messages",
    "teams",
    "team_members",
    "team_runs",
    "team_run_steps",
    "social_posts",
    "social_comments",
    "social_likes",
    "social_follows",
    "deliverables",
    "feishu_integrations",
)
TABLE_RENAMES = {
    "user_agent_instances": "agents",
    "feishu_integrations": "integrations",
}
COLUMN_RENAMES = {
    "agent_instance_id": "agent_id",
    "avatar": "avatar_object_key",
    "api_key": "encrypted_api_key",
    "provider_type": "type",
}


@dataclass(frozen=True, slots=True)
class RejectedRecord:
    table: str
    record_id: str | None
    code: str
    detail: str


@dataclass(frozen=True, slots=True)
class ImportReport:
    inserted_or_updated: dict[str, int]
    rejected: tuple[RejectedRecord, ...]
    ignored_columns: dict[str, tuple[str, ...]]

    @property
    def accepted(self) -> bool:
        return not self.rejected


class PostgreSQLImporter:
    def __init__(
        self,
        session: AsyncSession,
        *,
        credential_transform: CredentialTransform | None = None,
    ) -> None:
        self._session = session
        self._credential_transform = credential_transform

    async def import_export(self, export: LegacyExport) -> ImportReport:
        by_name = {table.name: table for table in export.tables}
        counts: dict[str, int] = {}
        rejected: list[RejectedRecord] = []
        ignored: dict[str, tuple[str, ...]] = {}
        for source_name in TABLE_ORDER:
            table = by_name.get(source_name)
            if table is None:
                continue
            target_name = TABLE_RENAMES.get(source_name, source_name)
            allowed = await self._columns(target_name)
            table_ignored: set[str] = set()
            accepted = 0
            for raw in table.records:
                try:
                    transformed = self._transform(source_name, raw)
                except TransformError as exc:
                    rejected.append(
                        RejectedRecord(
                            source_name,
                            _record_id(raw),
                            "transform_error",
                            str(exc),
                        )
                    )
                    continue
                mapped = {
                    target: value
                    for source, value in transformed.items()
                    if (target := _column_name(source)) in allowed
                }
                table_ignored.update(
                    source
                    for source in transformed
                    if _column_name(source) not in allowed
                )
                if "id" not in mapped:
                    rejected.append(
                        RejectedRecord(
                            source_name,
                            _record_id(raw),
                            "missing_identifier",
                            "target record has no id",
                        )
                    )
                    continue
                try:
                    async with self._session.begin_nested():
                        await self._upsert(target_name, mapped)
                except IntegrityError as exc:
                    rejected.append(
                        RejectedRecord(
                            source_name,
                            _record_id(raw),
                            "integrity_error",
                            _safe_integrity_detail(exc),
                        )
                    )
                    continue
                accepted += 1
            counts[source_name] = accepted
            ignored[source_name] = tuple(sorted(table_ignored))
        return ImportReport(counts, tuple(rejected), ignored)

    def _transform(
        self,
        source_table: str,
        raw: dict[str, Any],
    ) -> dict[str, Any]:
        record = transform_record(raw)
        if source_table == "providers":
            raw_key = record.pop("apiKey", record.pop("api_key", None))
            if isinstance(raw_key, str):
                if self._credential_transform is None:
                    raise TransformError(
                        "provider credential requires an encryption transform"
                    )
                record.update(self._credential_transform(raw_key))
        return record

    async def _columns(self, table_name: str) -> set[str]:
        rows = (
            await self._session.execute(
                text(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'control_plane' AND table_name = :table"
                ),
                {"table": table_name},
            )
        ).all()
        if not rows:
            raise ValueError(f"unsupported control-plane table: {table_name}")
        return {str(row[0]) for row in rows}

    async def _upsert(self, table_name: str, record: dict[str, Any]) -> None:
        columns = tuple(sorted(record))
        assignments = tuple(column for column in columns if column != "id")
        quoted_columns = ", ".join(f'"{column}"' for column in columns)
        values = ", ".join(f":{column}" for column in columns)
        update = ", ".join(
            f'"{column}" = EXCLUDED."{column}"' for column in assignments
        )
        conflict = f"DO UPDATE SET {update}" if update else "DO NOTHING"
        statement = (
            f'INSERT INTO control_plane."{table_name}" ({quoted_columns}) '  # noqa: S608
            f"VALUES ({values}) ON CONFLICT (id) {conflict}"
        )
        await self._session.execute(
            text(statement),
            {key: _database_value(value) for key, value in record.items()},
        )


def _column_name(value: str) -> str:
    snake = re.sub(r"(?<!^)(?=[A-Z])", "_", value).lower()
    return COLUMN_RENAMES.get(snake, snake)


def _record_id(record: dict[str, Any]) -> str | None:
    value = record.get("id")
    return str(value) if value is not None else None


def _safe_integrity_detail(error: IntegrityError) -> str:
    original = getattr(error, "orig", None)
    sqlstate = getattr(original, "sqlstate", None)
    return f"constraint violation ({sqlstate or 'unknown'})"


def _database_value(value: Any) -> Any:
    if isinstance(value, dict | list):
        return Jsonb(value)
    return value
