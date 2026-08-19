"""Durable, evidence-grounded workflow knowledge aggregation helpers."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from html import escape

_MAX_NODE_OUTPUT_CHARS = 16_000
_MAX_EVIDENCE_CHARS = 160_000
_MAX_SUMMARY_CHARS = 16_000


@dataclass(frozen=True, slots=True)
class WorkflowKnowledgeEvidence:
    """One completed Agent activation that can support a knowledge claim."""

    activation_id: str
    node_id: str
    ordinal: int
    text: str


def render_workflow_knowledge_source(
    *,
    task: str,
    summary: str | None,
    evidence: Sequence[WorkflowKnowledgeEvidence],
) -> str:
    """Build the bounded, reproducible source consumed by Memory curation.

    The optional LLM summary is useful orientation, but every source Agent
    output is retained as an explicitly labelled evidence block.  The Curator
    can therefore ground a memory candidate in a persisted node output rather
    than treating the summary as an authoritative fact.
    """

    lines = [
        '<workflow_knowledge_source schema_version="1.0">',
        "<task>",
        _bounded(task, _MAX_NODE_OUTPUT_CHARS),
        "</task>",
    ]
    if summary and summary.strip():
        lines.extend(
            (
                "<summary>",
                _bounded(summary, _MAX_SUMMARY_CHARS),
                "</summary>",
            )
        )
    lines.append("<node_evidence>")
    remaining = _MAX_EVIDENCE_CHARS
    for item in evidence:
        if remaining <= 0:
            break
        text = _bounded(item.text, min(_MAX_NODE_OUTPUT_CHARS, remaining))
        if not text:
            continue
        lines.append(
            "<node"
            f' activation_id="{escape(item.activation_id, quote=True)}"'
            f' id="{escape(item.node_id, quote=True)}"'
            f' ordinal="{item.ordinal}">'
        )
        lines.append(text)
        lines.append("</node>")
        remaining -= len(text)
    lines.extend(("</node_evidence>", "</workflow_knowledge_source>"))
    return "\n".join(lines)


def _bounded(value: object, limit: int) -> str:
    text = str(value or "").strip()
    if len(text) <= limit:
        return text
    return text[:limit] + "\n[truncated]"
