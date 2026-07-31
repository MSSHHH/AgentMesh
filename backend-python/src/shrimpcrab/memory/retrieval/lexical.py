"""Language-neutral lexical normalization for PostgreSQL full-text search."""

from __future__ import annotations

import re


_TOKEN_PATTERN = re.compile(
    r"[A-Za-z0-9_]+|[\u3400-\u4dbf\u4e00-\u9fff]+"
)
_CHINESE_PATTERN = re.compile(r"^[\u3400-\u4dbf\u4e00-\u9fff]+$")


def normalize_lexical_tokens(text: str) -> tuple[str, ...]:
    """Return stable unique identifiers and overlapping Chinese bigrams."""

    normalized: list[str] = []
    seen: set[str] = set()
    for match in _TOKEN_PATTERN.finditer(text):
        raw = match.group(0)
        if _CHINESE_PATTERN.fullmatch(raw):
            values = (
                (raw,)
                if len(raw) == 1
                else tuple(
                    raw[index : index + 2]
                    for index in range(len(raw) - 1)
                )
            )
        else:
            values = (raw.lower(),)
        for value in values:
            if value not in seen:
                seen.add(value)
                normalized.append(value)
    return tuple(normalized)


def normalize_lexical_text(text: str) -> str:
    """Return the representation persisted in ``lexical_document``."""

    return " ".join(normalize_lexical_tokens(text))
