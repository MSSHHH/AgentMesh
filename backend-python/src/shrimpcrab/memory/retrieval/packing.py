"""Token-accurate memory envelopes and type-aware quota packing."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Protocol, Sequence

from shrimpcrab.memory.contracts import (
    MemorySearchResult,
    MemoryType,
    SourceReference,
)
from shrimpcrab.memory.retrieval.rerank import RankedCandidate


MAX_MEMORY_TOKENS = 4_000
MAX_ITEM_SHARE = 0.40
TYPE_ORDER: tuple[MemoryType, ...] = (
    "user",
    "project",
    "reference",
    "feedback",
)


class TokenCounter(Protocol):
    encoding_name: str

    def count(self, text: str) -> int:
        raise NotImplementedError


class ConservativeTokenCounter:
    """Fallback that overestimates mixed-language token usage."""

    encoding_name = "conservative_utf8"

    def count(self, text: str) -> int:
        if not text:
            return 0
        return max(1, (len(text.encode("utf-8")) + 2) // 3)


class TiktokenTokenCounter:
    """Count with one explicitly configured tiktoken encoding."""

    def __init__(self, encoding_name: str, encoding: Any) -> None:
        self.encoding_name = encoding_name
        self._encoding = encoding

    def count(self, text: str) -> int:
        return len(self._encoding.encode(text))


class UnknownTokenizerProfile(ValueError):
    """The target prompt model is not in the deployment allowlist."""


class TokenizerUnavailable(RuntimeError):
    """A configured tokenizer asset could not be loaded."""


DEFAULT_TOKENIZER_PROFILES: dict[str, str] = {
    "gpt-4": "cl100k_base",
    "gpt-3.5-turbo": "cl100k_base",
    "gpt-4o": "o200k_base",
    "gpt-4o-mini": "o200k_base",
    "gpt-4.1": "o200k_base",
    "gpt-4.1-mini": "o200k_base",
}


class TokenizerRegistry:
    """Resolve an allowlisted target model to an exact encoding."""

    def __init__(
        self,
        profiles: Mapping[str, str],
        *,
        encoding_loader: Callable[[str], Any] | None = None,
    ) -> None:
        if not profiles or any(
            not model or not encoding
            for model, encoding in profiles.items()
        ):
            raise ValueError("tokenizer profiles must be nonempty")
        if encoding_loader is None:
            import tiktoken

            encoding_loader = tiktoken.get_encoding
        self._profiles = dict(profiles)
        self._encoding_loader = encoding_loader

    @classmethod
    def default(cls) -> "TokenizerRegistry":
        return cls(DEFAULT_TOKENIZER_PROFILES)

    def counter_for(self, target_model: str) -> TiktokenTokenCounter:
        encoding_name = self._profiles.get(target_model)
        if encoding_name is None:
            raise UnknownTokenizerProfile(target_model)
        try:
            encoding = self._encoding_loader(encoding_name)
        except Exception:
            raise TokenizerUnavailable from None
        return TiktokenTokenCounter(encoding_name, encoding)


@dataclass(frozen=True, slots=True)
class PackableMemory:
    memory_id: str
    version_id: str
    type: MemoryType
    topic_key: str
    score: float
    token_count: int
    envelope: str
    result: MemorySearchResult | None = None


@dataclass(frozen=True, slots=True)
class PackedResults:
    items: tuple[PackableMemory, ...]
    total_tokens: int
    by_type: dict[MemoryType, int]
    budget_tokens: int


def project_memory_budget(available_input_tokens: int) -> int:
    """Reserve at most 20% of input and never more than 4,000 tokens."""

    if available_input_tokens < 0:
        raise ValueError("available input tokens must be nonnegative")
    return min(MAX_MEMORY_TOKENS, available_input_tokens // 5)


def build_packable_memory(
    ranked: RankedCandidate,
    token_counter: TokenCounter,
) -> PackableMemory:
    """Count the complete injection envelope; evidence is never sliced."""

    candidate = ranked.candidate
    envelope = render_memory_envelope(ranked)
    token_count = token_counter.count(envelope)
    if token_count < 1:
        raise ValueError("token counter returned no tokens for an envelope")
    sources = [
        SourceReference(
            source_id=source.source_id,
            source_type=source.source_type,
            logical_path=source.logical_path,
            content_hash=source.content_hash,
            evidence_excerpt=source.evidence_excerpt,
        )
        for source in candidate.sources
    ]
    result = MemorySearchResult(
        memory_id=candidate.memory_id,
        version_id=candidate.version_id,
        type=candidate.type,
        description=candidate.description,
        valid_from=candidate.valid_from,
        content=candidate.content,
        score=ranked.score,
        score_breakdown=ranked.breakdown,
        sources=sources,
        token_count=token_count,
    )
    return PackableMemory(
        memory_id=candidate.memory_id,
        version_id=candidate.version_id,
        type=candidate.type,
        topic_key=candidate.topic_key,
        score=ranked.score,
        token_count=token_count,
        envelope=envelope,
        result=result,
    )


def render_memory_envelope(ranked: RankedCandidate) -> str:
    candidate = ranked.candidate
    source_lines: list[str] = []
    for source in candidate.sources:
        identity = source.logical_path or source.source_id
        line = f"- {identity} (hash: {source.content_hash})"
        if source.evidence_excerpt is not None:
            line += f"\n  Evidence: {source.evidence_excerpt}"
        source_lines.append(line)
    return "\n".join(
        [
            "[PROJECT_MEMORY]",
            f"Memory ID: {candidate.memory_id}",
            f"Version ID: {candidate.version_id}",
            f"Type: {candidate.type}",
            *(
                [f"Description: {candidate.description}"]
                if candidate.description
                else []
            ),
            f"Authority: {candidate.authority_rank}",
            f"Valid as of: {candidate.valid_from.isoformat()}",
            f"Content: {candidate.content}",
            "Sources:",
            *source_lines,
            "[/PROJECT_MEMORY]",
        ]
    )


def pack_results(
    *,
    user: Sequence[PackableMemory],
    project: Sequence[PackableMemory],
    reference: Sequence[PackableMemory],
    feedback: Sequence[PackableMemory],
    max_tokens: int,
) -> PackedResults:
    """Pack complete versions using 15/45/20/20 quotas and safe borrowing.

    A type donates unused base quota only after all its eligible memories
    fit. A type with a memory that did not fit keeps its unused quota, so
    an oversized item cannot defeat the intended split. Donated quota is
    then shared by remaining memories in deterministic diversity order.
    """

    if max_tokens < 0:
        raise ValueError("max tokens must be nonnegative")
    budget = min(MAX_MEMORY_TOKENS, max_tokens)
    base_quota: dict[MemoryType, int] = {
        "user": int(budget * 0.15),
        "reference": int(budget * 0.20),
        "feedback": int(budget * 0.20),
        "project": (
            budget
            - int(budget * 0.15)
            - int(budget * 0.20)
            - int(budget * 0.20)
        ),
    }
    cap = int(budget * MAX_ITEM_SHARE)
    by_input: dict[MemoryType, Sequence[PackableMemory]] = {
        "user": user,
        "project": project,
        "reference": reference,
        "feedback": feedback,
    }
    ordered: dict[MemoryType, list[PackableMemory]] = {
        type_: _diversify(
            item
            for item in by_input[type_]
            if item.type == type_
            and item.token_count > 0
            and item.token_count <= cap
        )
        for type_ in TYPE_ORDER
    }
    selected: dict[MemoryType, list[PackableMemory]] = {
        type_: [] for type_ in TYPE_ORDER
    }
    remaining: dict[MemoryType, list[PackableMemory]] = {}
    unused: dict[MemoryType, int] = {}

    for type_ in TYPE_ORDER:
        quota_left = base_quota[type_]
        not_selected: list[PackableMemory] = []
        for item in ordered[type_]:
            if item.token_count <= quota_left:
                selected[type_].append(item)
                quota_left -= item.token_count
            else:
                not_selected.append(item)
        remaining[type_] = not_selected
        unused[type_] = quota_left

    donor_pool = sum(
        unused[type_] for type_ in TYPE_ORDER if not remaining[type_]
    )
    borrowers = [
        item
        for _, item in sorted(
            (
                (position, item)
                for type_ in TYPE_ORDER
                if remaining[type_]
                for position, item in enumerate(remaining[type_])
            ),
            key=lambda positioned: (
                positioned[0],
                -positioned[1].score,
                TYPE_ORDER.index(positioned[1].type),
                positioned[1].topic_key,
                positioned[1].version_id,
            ),
        )
    ]
    for item in borrowers:
        if item.token_count <= donor_pool:
            selected[item.type].append(item)
            donor_pool -= item.token_count

    items = tuple(
        item for type_ in TYPE_ORDER for item in selected[type_]
    )
    by_type: dict[MemoryType, int] = {
        type_: sum(item.token_count for item in selected[type_])
        for type_ in TYPE_ORDER
    }
    return PackedResults(
        items=items,
        total_tokens=sum(by_type.values()),
        by_type=by_type,
        budget_tokens=budget,
    )


def _diversify(items) -> list[PackableMemory]:
    ranked = sorted(
        items,
        key=lambda item: (-item.score, item.topic_key, item.version_id),
    )
    topics: dict[str, deque[PackableMemory]] = defaultdict(deque)
    topic_order: list[str] = []
    for item in ranked:
        if item.topic_key not in topics:
            topic_order.append(item.topic_key)
        topics[item.topic_key].append(item)
    result: list[PackableMemory] = []
    while topics:
        for topic in tuple(topic_order):
            queue = topics.get(topic)
            if queue is None:
                continue
            result.append(queue.popleft())
            if not queue:
                del topics[topic]
                topic_order.remove(topic)
    return result
