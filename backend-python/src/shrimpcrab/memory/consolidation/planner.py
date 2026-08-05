"""LLM consolidate phase for auto-dream (Claude Code style)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
import json
import re

from shrimpcrab.memory.consolidation.models import (
    ConsolidationOperation,
    ConsolidationPlan,
    DriftSignal,
    MemorySnapshot,
)


DREAM_CONSOLIDATE_SYSTEM_PROMPT = """You are the consolidate phase of an
auto-dream memory maintenance pass for a multi-agent software project.

You are given:
- CURRENT_MEMORIES: the active project memories that exist right now, each
  with a stable version id.
- DRIFT_SIGNALS: evidence that some memories may be outdated, disputed,
  low-confidence, or redundant.
- PROJECT_CONTEXT: high-level facts about the project.

Consolidate the memory set the way a careful librarian would:
- Merge rather than duplicate: fold overlapping memories of the same type
  into one canonical memory (op: merge).
- Supersede outdated facts: when a newer, more authoritative memory makes
  an older one wrong, write the updated content (op: supersede).
- Archive dead weight: remove memories that are stale, contradicted, or no
  longer actionable (op: archive).
- Sharpen descriptions: fix a description so query-time relevance works
  (op: update_description). Only when the current description is poor.

Rules:
- Only reference version ids listed in CURRENT_MEMORIES. Never invent ids.
- merge absorbs other memories into keepVersionId; keep and absorbed must
  be the same memory type.
- Content must stay grounded in what the memories say; you may compress and
  generalize but never fabricate new facts.
- Do not create new memory topics; consolidation only changes existing ones.
- Prefer fewer, higher-quality operations. Return an empty operations list
  when the memory set is already healthy.
- Return JSON only:
{"operations":[{"op":"merge|supersede|archive|update_description",
"versionId":"...","keepVersionId":"...","absorbVersionIds":["..."],
"content":"...","description":"...","reason":"short justification"}]}"""


class DreamPlanner:
    """Fail-open LLM planner producing deterministic-guarded operations."""

    def __init__(
        self,
        *,
        model: str,
        base_url: str,
        api_key: str,
        timeout_seconds: float = 60.0,
    ) -> None:
        if not model or not base_url or not api_key:
            raise ValueError(
                "dream planner model, base URL, and API key are required"
            )
        if timeout_seconds <= 0:
            raise ValueError("dream planner timeout must be positive")
        try:
            from langchain_openai import ChatOpenAI
        except ImportError:
            raise RuntimeError(
                "langchain-openai is required for the dream planner"
            ) from None
        self._model = ChatOpenAI(
            model=model,
            base_url=base_url,
            api_key=api_key,
            temperature=0,
        )
        self._timeout_seconds = timeout_seconds

    async def plan(
        self,
        *,
        project_context: str,
        memories: Sequence[MemorySnapshot],
        signals: Sequence[DriftSignal],
        max_operations: int,
    ) -> ConsolidationPlan:
        if not memories or max_operations < 1:
            return ConsolidationPlan()
        manifest = "\n".join(
            _snapshot_line(memory) for memory in memories
        )
        signal_lines = "\n".join(
            f"- [{signal.kind}] {signal.version_id}: {signal.detail}"
            for signal in signals
        )
        user = (
            f"PROJECT_CONTEXT:\n{project_context or '(none provided)'}\n\n"
            f"CURRENT_MEMORIES:\n{manifest}\n\n"
            f"DRIFT_SIGNALS:\n{signal_lines or '(none)'}\n\n"
            f"Produce at most {max_operations} operations."
        )
        try:
            response = await asyncio.wait_for(
                self._model.ainvoke(
                    [
                        {
                            "role": "system",
                            "content": DREAM_CONSOLIDATE_SYSTEM_PROMPT,
                        },
                        {"role": "user", "content": user},
                    ]
                ),
                timeout=self._timeout_seconds,
            )
        except Exception:
            return ConsolidationPlan()
        raw = _parse_plan(response)
        return ConsolidationPlan(
            operations=_normalize_operations(raw, max_operations),
            raw=raw,
        )


def _snapshot_line(memory: MemorySnapshot) -> str:
    return (
        f"- [{memory.type}] {memory.topic_key} ({memory.version_id})"
        f" age={_age_label(memory.valid_from)}"
        f" authority={memory.authority_rank}"
        f" sources={memory.source_count}\n"
        f"  description: {memory.description or memory.topic_key}\n"
        f"  content: {memory.content[:800]}"
    )


def _age_label(valid_from: datetime) -> str:
    stamp = (
        valid_from
        if valid_from.tzinfo is not None
        else valid_from.replace(tzinfo=UTC)
    )
    days = max(0, int((datetime.now(UTC) - stamp).total_seconds() // 86_400))
    return f"{days}d"


def _parse_plan(response: object) -> object:
    content = _content_text(response)
    if not content:
        return {}
    stripped = content.strip()
    try:
        return json.loads(stripped)
    except (json.JSONDecodeError, TypeError):
        pass
    match = re.search(r"\{.*\}", stripped, flags=re.DOTALL)
    if match is None:
        return {}
    try:
        return json.loads(match.group(0))
    except (json.JSONDecodeError, TypeError):
        return {}


def _normalize_operations(
    raw: object,
    max_operations: int,
) -> tuple[ConsolidationOperation, ...]:
    if not isinstance(raw, dict):
        return ()
    items = raw.get("operations")
    if not isinstance(items, list):
        return ()
    operations: list[ConsolidationOperation] = []
    for item in items[:max_operations]:
        if not isinstance(item, dict):
            continue
        op = item.get("op")
        if op not in {"merge", "supersede", "archive", "update_description"}:
            continue
        reason = item.get("reason")
        if not isinstance(reason, str) or not reason.strip():
            continue
        version_id = _string_or_none(item.get("versionId"))
        keep_version_id = _string_or_none(item.get("keepVersionId"))
        absorb = item.get("absorbVersionIds")
        absorb_ids = (
            tuple(
                str(value)
                for value in absorb
                if isinstance(value, str) and value.strip()
            )
            if isinstance(absorb, list)
            else ()
        )
        content = item.get("content")
        description = item.get("description")
        operations.append(
            ConsolidationOperation(
                op=op,
                reason=reason.strip()[:500],
                version_id=version_id,
                keep_version_id=keep_version_id,
                absorb_version_ids=absorb_ids,
                content=(
                    content.strip()[:8_000]
                    if isinstance(content, str)
                    else ""
                ),
                description=(
                    description.strip()[:300]
                    if isinstance(description, str)
                    else ""
                ),
            )
        )
    return tuple(operations)


def _string_or_none(value: object) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _content_text(response: object) -> str | None:
    if isinstance(response, str):
        return response
    content = getattr(response, "content", None)
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for block in content:
            text = (
                block.get("text")
                if isinstance(block, dict)
                else getattr(block, "text", None)
            )
            if isinstance(text, str):
                parts.append(text)
        return "\n".join(parts) or None
    return None
