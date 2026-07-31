"""Deterministic SQLite-to-PostgreSQL value transformations."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime
from typing import Any


class TransformError(ValueError):
    pass


JSON_COLUMNS = {
    "manifest",
    "tags",
    "models",
    "metadata",
    "gantt_plan",
    "ganttPlan",
    "payload",
    "snapshot",
    "workflow_dsl",
    "workflowDsl",
}
BOOLEAN_COLUMNS = {
    "is_default",
    "isDefault",
    "is_pinned",
    "isPinned",
    "is_archived",
    "isArchived",
    "gantt_enabled",
    "ganttEnabled",
}
TIMESTAMP_SUFFIXES = ("_at", "At")


def transform_record(record: dict[str, Any]) -> dict[str, Any]:
    return {name: transform_value(name, value) for name, value in record.items()}


def transform_value(name: str, value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, dict) and set(value) == {"$binary"}:
        encoded = value["$binary"]
        if not isinstance(encoded, str):
            raise TransformError("binary envelope is invalid")
        try:
            return base64.b64decode(encoded, validate=True)
        except ValueError as exc:
            raise TransformError("binary envelope is invalid") from exc
    if name in BOOLEAN_COLUMNS:
        if value in (0, "0", False):
            return False
        if value in (1, "1", True):
            return True
        raise TransformError(f"{name} is not a canonical boolean")
    if name in JSON_COLUMNS and isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError as exc:
            raise TransformError(f"{name} contains invalid JSON") from exc
    if name.endswith(TIMESTAMP_SUFFIXES) and isinstance(value, str):
        normalized = value.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError as exc:
            raise TransformError(f"{name} contains an invalid timestamp") from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    return value
