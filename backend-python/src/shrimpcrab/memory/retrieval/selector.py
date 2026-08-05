"""Claude Code style LLM relevance selector over memory descriptions.

Claude Code routes query-time recall through an LLM that picks the most
relevant memories from a manifest of frontmatter descriptions instead of
relying on vector search alone. This module provides the same idea as an
optional, fail-open stage: after hybrid recall produces candidates, a
small LLM call selects the best matching memories by description. The
stage is disabled by default so the bounded retrieval latency contract is
unchanged.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
import json
import re
from typing import Protocol

from shrimpcrab.memory.contracts import MemoryType


class SelectorUnavailable(RuntimeError):
    """The configured selector provider could not be initialized."""


@dataclass(frozen=True, slots=True)
class SelectorCandidate:
    version_id: str
    type: MemoryType
    topic_key: str
    description: str


class RelevanceSelector(Protocol):
    async def select(
        self,
        *,
        query: str,
        candidates: Sequence[SelectorCandidate],
        max_selected: int,
    ) -> tuple[str, ...]:
        """Return selected version ids; must never raise."""

        raise NotImplementedError


SELECTOR_SYSTEM_PROMPT = """You are a memory relevance selector for a
multi-agent software project. A runtime query is about to be executed and
must be grounded in the most relevant memories.

You are given a manifest of candidate memories. Each line has the form:
[type] topic_key (version_id): description

Choose at most {max_selected} memories that are most relevant to the
query. Prefer memories whose description matches the query's intent.
Memories that are tangential, superseded in substance, or unrelated to the
query must not be selected. If nothing is relevant, return an empty list.

Return JSON only, in the shape:
{{"selectedVersionIds": ["version_id", ...]}}"""


class LLMRelevanceSelector:
    """Fail-open LLM selector backed by an OpenAI-compatible chat model."""

    def __init__(
        self,
        *,
        model: str,
        base_url: str,
        api_key: str,
        timeout_seconds: float = 2.0,
    ) -> None:
        if not model or not base_url or not api_key:
            raise ValueError(
                "selector model, base URL, and API key are required"
            )
        if timeout_seconds <= 0:
            raise ValueError("selector timeout must be positive")
        try:
            from langchain_openai import ChatOpenAI
        except ImportError:
            raise SelectorUnavailable(
                "langchain-openai is required for the selector"
            ) from None
        self._model = ChatOpenAI(
            model=model,
            base_url=base_url,
            api_key=api_key,
            temperature=0,
        )
        self._timeout_seconds = timeout_seconds

    async def select(
        self,
        *,
        query: str,
        candidates: Sequence[SelectorCandidate],
        max_selected: int,
    ) -> tuple[str, ...]:
        if not candidates or max_selected < 1:
            return tuple(candidate.version_id for candidate in candidates)
        manifest = "\n".join(
            f"[{candidate.type}] {candidate.topic_key} "
            f"({candidate.version_id}): "
            f"{candidate.description or candidate.topic_key}"
            for candidate in candidates
        )
        system = SELECTOR_SYSTEM_PROMPT.format(max_selected=max_selected)
        user = (
            f"Runtime query:\n{query}\n\n"
            f"Candidate memories:\n{manifest}\n\n"
            f"Select up to {max_selected} version ids."
        )
        try:
            response = await asyncio.wait_for(
                self._model.ainvoke(
                    [
                        {"role": "system", "content": system},
                        {"role": "user", "content": user},
                    ]
                ),
                timeout=self._timeout_seconds,
            )
        except Exception:
            return tuple(candidate.version_id for candidate in candidates)
        selected = _parse_selected_ids(response)
        known = {candidate.version_id for candidate in candidates}
        return tuple(
            version_id
            for version_id in selected
            if version_id in known
        )


def selector_from_settings(settings: object) -> LLMRelevanceSelector | None:
    """Build the optional selector from service settings, or None."""

    if not getattr(settings, "selector_enabled", False):
        return None
    runtime = getattr(settings, "selector_runtime", None)
    if callable(runtime):
        model, base_url, api_key = runtime()
    else:
        model = getattr(settings, "selector_model", "")
        base_url = getattr(settings, "selector_base_url", "")
        api_key = getattr(settings, "selector_api_key", "")
    return LLMRelevanceSelector(
        model=model,
        base_url=base_url,
        api_key=api_key,
        timeout_seconds=settings.selector_timeout_seconds,
    )


def _parse_selected_ids(response: object) -> list[str]:
    content = _content_text(response)
    if not content:
        return []
    payload = _extract_json_object(content)
    if payload is None:
        return []
    if isinstance(payload, dict):
        for key in ("selectedVersionIds", "selected_version_ids", "ids"):
            value = payload.get(key)
            if isinstance(value, list):
                return [
                    str(item)
                    for item in value
                    if isinstance(item, str) and item.strip()
                ]
        return []
    if isinstance(payload, list):
        return [
            str(item)
            for item in payload
            if isinstance(item, str) and item.strip()
        ]
    return []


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


def _extract_json_object(content: str) -> object:
    stripped = content.strip()
    try:
        return json.loads(stripped)
    except (json.JSONDecodeError, TypeError):
        pass
    match = re.search(r"\{.*\}", stripped, flags=re.DOTALL)
    if match is None:
        return None
    try:
        return json.loads(match.group(0))
    except (json.JSONDecodeError, TypeError):
        return None
