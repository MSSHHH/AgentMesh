from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from shrimpcrab.legacy_migration.evidence import immutable_backup, write_report
from shrimpcrab.legacy_migration.exporter import SQLiteExporter
from shrimpcrab.legacy_migration.transforms import TransformError, transform_record
from shrimpcrab.legacy_migration.workspaces import (
    WorkspaceImportError,
    import_workspace,
)
from shrimpcrab.principal import Principal
from shrimpcrab.storage.local import LocalStore


def legacy_database(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            PRAGMA user_version = 7;
            CREATE TABLE users (
              id TEXT PRIMARY KEY,
              email TEXT NOT NULL,
              passwordHash TEXT NOT NULL,
              createdAt TEXT NOT NULL
            );
            CREATE TABLE projects (
              id TEXT PRIMARY KEY,
              userId TEXT NOT NULL,
              name TEXT NOT NULL,
              ganttEnabled INTEGER NOT NULL,
              ganttPlan TEXT
            );
            INSERT INTO users VALUES
              ('user-1', 'one@example.com', 'hash', '2026-01-01T00:00:00Z');
            INSERT INTO projects VALUES
              ('project-1', 'user-1', 'Project', 1, '{"tasks":[]}');
            """
        )


def test_read_only_export_is_deterministic_and_non_overwriting(
    tmp_path: Path,
) -> None:
    source = tmp_path / "legacy.db"
    legacy_database(source)
    before = source.read_bytes()
    exporter = SQLiteExporter()
    first = exporter.export(source)
    second = exporter.export(source)
    assert source.read_bytes() == before
    assert first.source_sha256 == second.source_sha256
    assert [(table.name, table.row_count) for table in first.tables] == [
        ("projects", 1),
        ("users", 1),
    ]
    evidence = tmp_path / "evidence" / "export.json"
    exporter.write_evidence(first, evidence)
    with pytest.raises(FileExistsError):
        exporter.write_evidence(first, evidence)
    loaded = json.loads(evidence.read_text())
    assert loaded["source_high_water_mark"].startswith("schema=")


def test_deterministic_type_transformations() -> None:
    transformed = transform_record(
        {
            "ganttEnabled": 1,
            "ganttPlan": '{"tasks":[]}',
            "createdAt": "2026-01-01T00:00:00Z",
            "nullable": None,
        }
    )
    assert transformed["ganttEnabled"] is True
    assert transformed["ganttPlan"] == {"tasks": []}
    assert transformed["createdAt"].utcoffset().total_seconds() == 0
    with pytest.raises(TransformError, match="canonical boolean"):
        transform_record({"ganttEnabled": 2})
    with pytest.raises(TransformError, match="invalid JSON"):
        transform_record({"ganttPlan": "{"})


@pytest.mark.asyncio
async def test_workspace_import_hashes_every_file_and_rejects_symlink(
    tmp_path: Path,
) -> None:
    source = tmp_path / "workspace"
    source.mkdir()
    (source / "README.md").write_text("hello")
    nested = source / "src"
    nested.mkdir()
    (nested / "main.py").write_text("print('ok')")
    store = LocalStore(tmp_path / "objects")
    result = await import_workspace(Principal("owner"), source, store)
    assert result.file_count == 2
    assert len(result.snapshot_id) == 64
    link = source / "unsafe-link"
    try:
        link.symlink_to(source / "README.md")
    except OSError:
        pytest.skip("symlinks unavailable")
    with pytest.raises(WorkspaceImportError, match="symlinks"):
        await import_workspace(Principal("owner"), source, store)


def test_backup_and_reports_never_overwrite(tmp_path: Path) -> None:
    source = tmp_path / "legacy.db"
    legacy_database(source)
    destination = tmp_path / "backup" / "legacy.db"
    evidence = immutable_backup(
        source,
        destination,
        high_water_mark="schema=7",
    )
    assert destination.read_bytes() == source.read_bytes()
    with pytest.raises(FileExistsError):
        immutable_backup(
            source,
            destination,
            high_water_mark="schema=7",
        )
    report = tmp_path / "backup" / "report.json"
    write_report(report, evidence)
    with pytest.raises(FileExistsError):
        write_report(report, evidence)


def test_export_handles_production_sized_synthetic_dataset(
    tmp_path: Path,
) -> None:
    source = tmp_path / "large.db"
    with sqlite3.connect(source) as connection:
        connection.execute(
            "CREATE TABLE messages ("
            "id TEXT PRIMARY KEY, conversationId TEXT, role TEXT, content TEXT)"
        )
        connection.executemany(
            "INSERT INTO messages VALUES (?, ?, ?, ?)",
            (
                (f"message-{index:06d}", "conversation", "user", f"value {index}")
                for index in range(10_000)
            ),
        )
    exported = SQLiteExporter().export(source)
    table = exported.tables[0]
    assert table.row_count == 10_000
    assert table.records[0]["id"] == "message-000000"
    assert table.records[-1]["id"] == "message-009999"
