"""Automated source/export/import reconciliation."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.legacy_migration.exporter import LegacyExport
from shrimpcrab.legacy_migration.importer import TABLE_RENAMES, _column_name
from shrimpcrab.legacy_migration.transforms import transform_record


@dataclass(frozen=True, slots=True)
class TableReconciliation:
    source_table: str
    target_table: str
    source_count: int
    target_count: int
    missing_ids: tuple[str, ...]
    representative_hash: str

    @property
    def matched(self) -> bool:
        return self.source_count == self.target_count and not self.missing_ids


@dataclass(frozen=True, slots=True)
class ReconciliationReport:
    tables: tuple[TableReconciliation, ...]

    @property
    def matched(self) -> bool:
        return all(table.matched for table in self.tables)


async def reconcile(
    session: AsyncSession,
    export: LegacyExport,
) -> ReconciliationReport:
    results: list[TableReconciliation] = []
    for table in export.tables:
        target = TABLE_RENAMES.get(table.name, table.name)
        exists = await session.scalar(
            text(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                "WHERE table_schema='control_plane' AND table_name=:table)"
            ),
            {"table": target},
        )
        if not exists:
            continue
        source_ids = tuple(
            str(record["id"]) for record in table.records if record.get("id") is not None
        )
        target_ids = (
            {
                str(row[0])
                for row in (
                    await session.execute(
                        text(
                            f'SELECT id FROM control_plane."{target}" '  # noqa: S608
                            "WHERE id = ANY(:ids)"
                        ),
                        {"ids": list(source_ids)},
                    )
                ).all()
            }
            if source_ids
            else set()
        )
        target_count = len(target_ids)
        representative = [
            {
                _column_name(key): _json_safe(value)
                for key, value in transform_record(record).items()
                if key != "apiKey"
            }
            for record in table.records[:10]
        ]
        digest = hashlib.sha256(
            json.dumps(
                representative,
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        ).hexdigest()
        results.append(
            TableReconciliation(
                table.name,
                target,
                table.row_count,
                target_count,
                tuple(sorted(set(source_ids) - target_ids)),
                digest,
            )
        )
    return ReconciliationReport(tuple(results))


def _json_safe(value: Any) -> Any:
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    return value
