"""Deterministic Project Memory evaluation metrics and quality gates.

Every ratio exposes its numerator and denominator.  Empty positive samples are
vacuously correct at the per-case level, but required aggregate gates fail
closed when no confidence-eligible observation exists.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import math
from typing import Iterable, Mapping


@dataclass(frozen=True, slots=True)
class RetrievalMetrics:
    recall_hits: int
    recall_expected: int
    recall_at_5: float
    incorrect_injections: int
    injected_memories: int
    incorrect_injection_rate: float
    recall_sample_eligible: bool


@dataclass(frozen=True, slots=True)
class SourceCoverage:
    covered_versions: int
    active_versions: int
    ratio: float
    sample_eligible: bool


@dataclass(frozen=True, slots=True)
class TokenReduction:
    tokens_saved: int
    baseline_tokens: int
    ratio: float | None
    sample_eligible: bool


@dataclass(frozen=True, slots=True)
class EvaluationMetrics:
    """Sufficient statistics for the approved first-version gates."""

    recall_hits: int
    recall_expected: int
    incorrect_injections: int
    injected_memories: int
    covered_active_versions: int
    active_versions: int
    tenant_leakage_count: int
    duplicate_version_count: int
    search_latency_ms: tuple[float, ...]
    injected_context_tokens: int
    baseline_context_tokens: int

    @property
    def recall_at_5(self) -> float | None:
        if self.recall_expected == 0:
            return None
        return self.recall_hits / self.recall_expected

    @property
    def incorrect_injection_rate(self) -> float:
        if self.injected_memories == 0:
            return 0.0
        return self.incorrect_injections / self.injected_memories

    @property
    def source_coverage(self) -> float | None:
        if self.active_versions == 0:
            return None
        return self.covered_active_versions / self.active_versions

    @property
    def search_p95_ms(self) -> float | None:
        return percentile_nearest_rank(self.search_latency_ms, 0.95)

    @property
    def context_token_reduction(self) -> float | None:
        if self.baseline_context_tokens == 0:
            return None
        return (
            self.baseline_context_tokens - self.injected_context_tokens
        ) / self.baseline_context_tokens

    def to_dict(self) -> dict[str, object]:
        return {
            "recallAt5": _ratio(
                self.recall_hits,
                self.recall_expected,
                empty_value=None,
            ),
            "incorrectInjectionRate": _ratio(
                self.incorrect_injections,
                self.injected_memories,
                empty_value=0.0,
            ),
            "sourceCoverage": _ratio(
                self.covered_active_versions,
                self.active_versions,
                empty_value=None,
            ),
            "tenantLeakageCount": self.tenant_leakage_count,
            "duplicateVersionCount": self.duplicate_version_count,
            "searchP95Ms": self.search_p95_ms,
            "contextTokenReduction": _ratio(
                self.baseline_context_tokens - self.injected_context_tokens,
                self.baseline_context_tokens,
                empty_value=None,
            ),
            "sufficientStatistics": {
                "recallHits": self.recall_hits,
                "recallExpected": self.recall_expected,
                "incorrectInjections": self.incorrect_injections,
                "injectedMemories": self.injected_memories,
                "coveredActiveVersions": self.covered_active_versions,
                "activeVersions": self.active_versions,
                "searchLatencySampleCount": len(self.search_latency_ms),
                "injectedContextTokens": self.injected_context_tokens,
                "baselineContextTokens": self.baseline_context_tokens,
            },
        }


@dataclass(frozen=True, slots=True)
class GateOutcome:
    name: str
    value: float | int | None
    comparator: str
    threshold: float | int
    passed: bool
    numerator: int | None = None
    denominator: int | None = None
    sample_count: int | None = None
    zero_case: str | None = None

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def retrieval_metrics(
    *,
    expected: set[str],
    retrieved: Iterable[str],
    incorrect: set[str],
) -> RetrievalMetrics:
    """Measure distinct expected-topic recall and item-level bad injection.

    Only the first five retrieved items participate.  Recall counts each
    expected topic at most once; the incorrect-injection denominator counts
    every injected item, including duplicates.
    """

    top_five = tuple(retrieved)[:5]
    hits = len(expected.intersection(top_five))
    expected_count = len(expected)
    incorrect_count = sum(item in incorrect for item in top_five)
    injected_count = len(top_five)
    return RetrievalMetrics(
        recall_hits=hits,
        recall_expected=expected_count,
        recall_at_5=(
            hits / expected_count if expected_count else 1.0
        ),
        incorrect_injections=incorrect_count,
        injected_memories=injected_count,
        incorrect_injection_rate=(
            incorrect_count / injected_count if injected_count else 0.0
        ),
        recall_sample_eligible=expected_count > 0,
    )


def source_coverage(
    active_version_sources: Mapping[str, set[str] | frozenset[str]],
) -> SourceCoverage:
    """Count active versions with at least one source, never source rows."""

    active = len(active_version_sources)
    covered = sum(bool(sources) for sources in active_version_sources.values())
    return SourceCoverage(
        covered_versions=covered,
        active_versions=active,
        ratio=covered / active if active else 1.0,
        sample_eligible=active > 0,
    )


def token_reduction(
    *,
    injected_tokens: int,
    baseline_tokens: int,
) -> TokenReduction:
    """Compare packed memory tokens with the complete-background baseline."""

    if injected_tokens < 0 or baseline_tokens < 0:
        raise ValueError("token counts must be non-negative")
    return TokenReduction(
        tokens_saved=baseline_tokens - injected_tokens,
        baseline_tokens=baseline_tokens,
        ratio=(
            (baseline_tokens - injected_tokens) / baseline_tokens
            if baseline_tokens
            else None
        ),
        sample_eligible=baseline_tokens > 0,
    )


def percentile_nearest_rank(
    values: Iterable[float],
    percentile: float,
) -> float | None:
    """Return a deterministic nearest-rank percentile."""

    if not 0 < percentile <= 1:
        raise ValueError("percentile must be in (0, 1]")
    ordered = sorted(float(value) for value in values)
    if any(value < 0 or not math.isfinite(value) for value in ordered):
        raise ValueError("percentile samples must be finite and non-negative")
    if not ordered:
        return None
    rank = max(1, math.ceil(percentile * len(ordered)))
    return ordered[rank - 1]


def evaluate_gates(metrics: EvaluationMetrics) -> tuple[GateOutcome, ...]:
    """Apply approved gates; required empty samples fail closed."""

    return (
        GateOutcome(
            name="recall_at_5",
            value=metrics.recall_at_5,
            comparator=">=",
            threshold=0.80,
            passed=(
                metrics.recall_at_5 is not None
                and metrics.recall_at_5 >= 0.80
            ),
            numerator=metrics.recall_hits,
            denominator=metrics.recall_expected,
            zero_case="fail: no expected-topic observations",
        ),
        GateOutcome(
            name="incorrect_injection_rate",
            value=metrics.incorrect_injection_rate,
            comparator="<=",
            threshold=0.02,
            passed=metrics.incorrect_injection_rate <= 0.02,
            numerator=metrics.incorrect_injections,
            denominator=metrics.injected_memories,
            zero_case="pass at 0.0: no memories were injected",
        ),
        GateOutcome(
            name="source_coverage",
            value=metrics.source_coverage,
            comparator="=",
            threshold=1.0,
            passed=metrics.source_coverage == 1.0,
            numerator=metrics.covered_active_versions,
            denominator=metrics.active_versions,
            zero_case="fail: no active-version observations",
        ),
        GateOutcome(
            name="tenant_leakage_count",
            value=metrics.tenant_leakage_count,
            comparator="=",
            threshold=0,
            passed=metrics.tenant_leakage_count == 0,
            sample_count=metrics.injected_memories,
            zero_case="pass at 0: no forbidden-tenant IDs retrieved",
        ),
        GateOutcome(
            name="duplicate_version_count",
            value=metrics.duplicate_version_count,
            comparator="=",
            threshold=0,
            passed=metrics.duplicate_version_count == 0,
            zero_case="pass at 0: duplicate deliveries created no extra versions",
        ),
        GateOutcome(
            name="search_p95_ms",
            value=metrics.search_p95_ms,
            comparator="<=",
            threshold=500.0,
            passed=(
                metrics.search_p95_ms is not None
                and metrics.search_p95_ms <= 500.0
            ),
            sample_count=len(metrics.search_latency_ms),
            zero_case="fail: no search latency observations",
        ),
        GateOutcome(
            name="context_token_reduction",
            value=metrics.context_token_reduction,
            comparator=">=",
            threshold=0.50,
            passed=(
                metrics.context_token_reduction is not None
                and metrics.context_token_reduction >= 0.50
            ),
            numerator=(
                metrics.baseline_context_tokens
                - metrics.injected_context_tokens
            ),
            denominator=metrics.baseline_context_tokens,
            zero_case="fail: no complete-background token observations",
        ),
    )


def _ratio(
    numerator: int,
    denominator: int,
    *,
    empty_value: float | None,
) -> float | None:
    return numerator / denominator if denominator else empty_value
