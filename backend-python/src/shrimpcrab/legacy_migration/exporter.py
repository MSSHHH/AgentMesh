"""Canonical, read-only SQLite export with reproducible evidence."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import sqlite3
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


class ExportSafetyError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class TableExport:
    name: str
    columns: tuple[str, ...]
    primary_key: tuple[str, ...]
    row_count: int
    sha256: str
    records: tuple[dict[str, Any], ...]


@dataclass(frozen=True, slots=True)
class LegacyExport:
    format_version: str
    source_path: str
    source_sha256: str
    sqlite_user_version: int
    sqlite_schema_version: int
    source_high_water_mark: str
    exported_at: str
    tables: tuple[TableExport, ...]

    def canonical_json(self) -> str:
        return json.dumps(
            asdict(self),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.canonical_json().encode()).hexdigest()


class SQLiteExporter:
    """Never opens the source database in writable mode."""

    def export(self, source: Path) -> LegacyExport:
        resolved = source.resolve(strict=True)
        if not resolved.is_file():
            raise ExportSafetyError("legacy SQLite source must be a file")
        source_sha256 = _file_sha256(resolved)
        uri = f"file:{resolved.as_posix()}?mode=ro&immutable=1"
        with sqlite3.connect(uri, uri=True) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA query_only = ON")
            user_version = int(connection.execute("PRAGMA user_version").fetchone()[0])
            schema_version = int(
                connection.execute("PRAGMA schema_version").fetchone()[0]
            )
            table_names = [
                str(row[0])
                for row in connection.execute(
                    "SELECT name FROM sqlite_master "
                    "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' "
                    "ORDER BY name"
                )
            ]
            tables = tuple(
                self._table(connection, name) for name in table_names
            )
            high_water = _high_water_mark(tables, schema_version)
        return LegacyExport(
            format_version="1.0",
            source_path=str(resolved),
            source_sha256=source_sha256,
            sqlite_user_version=user_version,
            sqlite_schema_version=schema_version,
            source_high_water_mark=high_water,
            exported_at=datetime.now(UTC).isoformat(),
            tables=tables,
        )

    def write_evidence(
        self,
        export: LegacyExport,
        destination: Path,
    ) -> Path:
        """Create a new evidence file and never replace an existing artifact."""

        destination.parent.mkdir(parents=True, exist_ok=True)
        payload = export.canonical_json().encode()
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        descriptor = os.open(destination, flags, 0o440)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
        except Exception:
            # Keep the partial file for forensic inspection; callers receive the
            # error and can choose a new destination.
            raise
        return destination

    def _table(
        self,
        connection: sqlite3.Connection,
        name: str,
    ) -> TableExport:
        quoted = '"' + name.replace('"', '""') + '"'
        info = list(connection.execute(f"PRAGMA table_info({quoted})"))
        columns = tuple(str(row[1]) for row in info)
        primary_key = tuple(
            str(row[1])
            for row in sorted(info, key=lambda item: int(item[5]))
            if int(row[5]) > 0
        )
        order = primary_key or columns
        order_sql = ", ".join('"' + item.replace('"', '""') + '"' for item in order)
        query = f"SELECT * FROM {quoted}"  # noqa: S608 - identifier comes from sqlite_master
        if order_sql:
            query += f" ORDER BY {order_sql}"
        records = tuple(
            {
                column: _canonical_value(row[column])
                for column in columns
            }
            for row in connection.execute(query)
        )
        serialized = json.dumps(
            records,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        return TableExport(
            name=name,
            columns=columns,
            primary_key=primary_key,
            row_count=len(records),
            sha256=hashlib.sha256(serialized).hexdigest(),
            records=records,
        )


def _canonical_value(value: object) -> Any:
    if isinstance(value, bytes):
        return {"$binary": base64.b64encode(value).decode()}
    if value is None or isinstance(value, str | int | float):
        return value
    raise TypeError(f"unsupported SQLite value type: {type(value).__name__}")


def _high_water_mark(
    tables: tuple[TableExport, ...],
    schema_version: int,
) -> str:
    candidates: list[str] = []
    for table in tables:
        for record in table.records:
            for name in ("updated_at", "updatedAt", "created_at", "createdAt"):
                value = record.get(name)
                if isinstance(value, str):
                    candidates.append(value)
    maximum = max(candidates, default="")
    counts = ",".join(f"{table.name}:{table.row_count}" for table in tables)
    return f"schema={schema_version};time={maximum};counts={counts}"


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()
