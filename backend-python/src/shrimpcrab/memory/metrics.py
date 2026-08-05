"""Small dependency-free Prometheus metrics and safe structured logs."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import logging
import math
import re
from threading import Lock
from time import perf_counter
from typing import Literal


SAFE_METRIC_LABELS = frozenset(
    {"status", "operation", "error_class", "memory_type", "stage", "channel"}
)
_METRIC_NAME = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
_LABEL_VALUE = re.compile(r"^[a-zA-Z0-9_.:-]{1,64}$")
_DEFAULT_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)


class Metric:
    """A counter, gauge, or histogram with bounded label dimensions."""

    def __init__(
        self,
        registry: "MetricRegistry",
        name: str,
        help_text: str,
        kind: Literal["counter", "gauge", "histogram"],
        label_names: tuple[str, ...] = (),
    ) -> None:
        if not _METRIC_NAME.fullmatch(name):
            raise ValueError("invalid Prometheus metric name")
        if not set(label_names) <= SAFE_METRIC_LABELS:
            raise ValueError("metric uses a forbidden high-cardinality label")
        self.name = name
        self.help_text = help_text
        self.kind = kind
        self.label_names = label_names
        self._values: dict[tuple[str, ...], float] = {}
        self._observations: dict[tuple[str, ...], list[float]] = {}
        self._selected: tuple[str, ...] | None = () if not label_names else None
        self._lock = Lock()
        registry.register(self)

    def labels(self, **labels: str) -> "Metric":
        if tuple(labels) != self.label_names:
            raise ValueError(f"expected metric labels {self.label_names!r}")
        values = tuple(labels[name] for name in self.label_names)
        if any(not _LABEL_VALUE.fullmatch(value) for value in values):
            raise ValueError("metric label values must be bounded categories")
        selected = object.__new__(Metric)
        selected.__dict__ = self.__dict__.copy()
        selected._selected = values
        return selected

    def inc(self, amount: float = 1.0) -> None:
        if (
            self.kind not in {"counter", "gauge"}
            or amount < 0
            or not math.isfinite(amount)
        ):
            raise ValueError("metric cannot be incremented by this amount")
        key = self._key()
        with self._lock:
            self._values[key] = self._values.get(key, 0.0) + amount

    def set(self, value: float) -> None:
        if self.kind != "gauge" or not math.isfinite(value):
            raise ValueError("only gauges accept finite set values")
        key = self._key()
        with self._lock:
            self._values[key] = value

    def observe(self, value: float) -> None:
        if self.kind != "histogram" or value < 0 or not math.isfinite(value):
            raise ValueError("histograms accept finite non-negative values")
        key = self._key()
        with self._lock:
            self._observations.setdefault(key, []).append(value)

    def time(self, **labels: str) -> "_Timer":
        return _Timer(self.labels(**labels) if labels else self)

    def _key(self) -> tuple[str, ...]:
        if self._selected is None:
            raise ValueError("metric labels must be selected first")
        return self._selected

    def render(self) -> str:
        with self._lock:
            values_snapshot = dict(self._values)
            observations_snapshot = {
                labels: tuple(values)
                for labels, values in self._observations.items()
            }
        lines = [
            f"# HELP {self.name} {self.help_text}",
            f"# TYPE {self.name} {self.kind}",
        ]
        if self.kind == "histogram":
            for labels, values in sorted(observations_snapshot.items()):
                cumulative = 0
                for bound in _DEFAULT_BUCKETS:
                    cumulative = sum(value <= bound for value in values)
                    lines.append(
                        self._sample(
                            f"{self.name}_bucket",
                            labels,
                            cumulative,
                            extra=("le", str(bound)),
                        )
                    )
                lines.append(
                    self._sample(
                        f"{self.name}_bucket",
                        labels,
                        len(values),
                        extra=("le", "+Inf"),
                    )
                )
                lines.append(
                    self._sample(f"{self.name}_count", labels, len(values))
                )
                lines.append(
                    self._sample(f"{self.name}_sum", labels, sum(values))
                )
        else:
            values = values_snapshot or (
                {(): 0.0} if not self.label_names else {}
            )
            for labels, value in sorted(values.items()):
                lines.append(self._sample(self.name, labels, value))
        return "\n".join(lines)

    def _sample(
        self,
        name: str,
        values: tuple[str, ...],
        value: float | int,
        *,
        extra: tuple[str, str] | None = None,
    ) -> str:
        labels = list(zip(self.label_names, values, strict=True))
        if extra:
            labels.append(extra)
        rendered_labels = (
            "{"
            + ",".join(f'{key}="{_escape(value)}"' for key, value in labels)
            + "}"
            if labels
            else ""
        )
        return f"{name}{rendered_labels} {value}"


class _Timer:
    def __init__(self, metric: Metric) -> None:
        self._metric = metric
        self._started = 0.0

    def __enter__(self) -> "_Timer":
        self._started = perf_counter()
        return self

    def __exit__(self, *_: object) -> None:
        self._metric.observe(max(0.0, perf_counter() - self._started))


class MetricRegistry:
    def __init__(self) -> None:
        self.collectors: list[Metric] = []

    def register(self, metric: Metric) -> None:
        if any(existing.name == metric.name for existing in self.collectors):
            raise ValueError(f"duplicate metric: {metric.name}")
        self.collectors.append(metric)

    def render(self) -> str:
        return "\n".join(metric.render() for metric in self.collectors) + "\n"


@dataclass(frozen=True, slots=True)
class ProjectMemoryMetrics:
    outbox_delivery: Metric
    outbox_pending: Metric
    curation_jobs: Metric
    curation_lag: Metric
    curation_stage_duration: Metric
    search_duration: Metric
    search_degraded: Metric
    search_results: Metric
    candidates: Metric
    dream_runs: Metric
    dream_operations: Metric
    review_resolutions: Metric
    reindex_versions: Metric
    reindex_projects: Metric


def create_metrics(
    registry: MetricRegistry | None = None,
) -> ProjectMemoryMetrics:
    target = registry or MetricRegistry()
    return ProjectMemoryMetrics(
        outbox_delivery=Metric(
            target,
            "project_memory_outbox_delivery_total",
            "Platform outbox deliveries observed by the memory service.",
            "counter",
            ("status", "error_class"),
        ),
        outbox_pending=Metric(
            target,
            "project_memory_outbox_pending",
            "Pending Platform outbox operations when reported.",
            "gauge",
        ),
        curation_jobs=Metric(
            target,
            "project_memory_curation_jobs_total",
            "Curation jobs by terminal or retry status.",
            "counter",
            ("status",),
        ),
        curation_lag=Metric(
            target,
            "project_memory_curation_lag_seconds",
            "Workflow completion to curation activation lag.",
            "histogram",
        ),
        curation_stage_duration=Metric(
            target,
            "project_memory_curation_stage_duration_seconds",
            "Curation stage latency.",
            "histogram",
            ("stage", "status"),
        ),
        search_duration=Metric(
            target,
            "project_memory_search_duration_seconds",
            "Memory search request latency.",
            "histogram",
            ("status",),
        ),
        search_degraded=Metric(
            target,
            "project_memory_search_degraded_total",
            "Memory search degraded responses.",
            "counter",
            ("error_class",),
        ),
        search_results=Metric(
            target,
            "project_memory_search_results",
            "Recall and packing result counts.",
            "histogram",
            ("channel",),
        ),
        candidates=Metric(
            target,
            "project_memory_candidates_total",
            "Curated candidates by decision and memory type.",
            "counter",
            ("operation", "memory_type"),
        ),
        dream_runs=Metric(
            target,
            "project_memory_dream_runs_total",
            "Auto-dream consolidation passes by outcome.",
            "counter",
            ("status",),
        ),
        dream_operations=Metric(
            target,
            "project_memory_dream_operations_total",
            "Auto-dream consolidation operations by type and outcome.",
            "counter",
            ("operation", "status"),
        ),
        review_resolutions=Metric(
            target,
            "project_memory_review_resolutions_total",
            "Review resolutions.",
            "counter",
            ("operation",),
        ),
        reindex_versions=Metric(
            target,
            "project_memory_reindex_versions_total",
            "Embedding generation rebuild version outcomes.",
            "counter",
            ("status", "error_class"),
        ),
        reindex_projects=Metric(
            target,
            "project_memory_reindex_projects_total",
            "Embedding generation project switch outcomes.",
            "counter",
            ("status",),
        ),
    )


REGISTRY = MetricRegistry()
METRICS = create_metrics(REGISTRY)

_SECRET_KEYS = ("secret", "token", "password", "key", "content", "prompt", "vector")
_ID_KEYS = {"user_id", "project_id", "execution_id", "memory_id", "source_id", "job_id"}
_SAFE_LOG_KEYS = {
    "status",
    "operation",
    "error_code",
    "stage",
    "memory_type",
    "count",
}
_ERROR_CODES = frozenset(
    {
        "embedding_provider_error",
        "embedding_response_invalid",
        "embedding_dimension_mismatch",
        "embedding_model_mismatch",
        "embedding_generation_unavailable",
        "database_unavailable",
        "source_client_error",
        "source_authorization_error",
        "source_not_found",
        "source_hash_mismatch",
        "source_size_mismatch",
        "source_too_large",
        "source_fetch_transient_error",
        "source_response_invalid",
        "extraction_error",
        "extraction_provider_error",
        "extraction_schema_error",
        "memory_commit_error",
        "stale_match",
        "stale_embedding_generation",
        "postgres_transient_error",
        "postgres_error",
        "unexpected_curation_error",
        "generation_conflict",
        "timeout",
        "tokenizer_unavailable",
    }
)


class SafeJsonFormatter(logging.Formatter):
    """Keep owned structured logs and redact third-party raw messages."""

    def format(self, record: logging.LogRecord) -> str:
        message = record.getMessage()
        if record.name.startswith("project_memory"):
            try:
                payload = json.loads(message)
            except (TypeError, ValueError):
                payload = None
            if (
                isinstance(payload, dict)
                and isinstance(payload.get("event"), str)
            ):
                return json.dumps(
                    payload, sort_keys=True, separators=(",", ":")
                )
        return structured_log(
            "runtime_log",
            status=record.levelname.lower(),
            operation=record.name,
        )


def structured_log(event: str, **fields: object) -> str:
    """Return one JSON log line without secrets or raw tenant/content IDs."""

    payload: dict[str, object] = {"event": event[:64]}
    for key, value in fields.items():
        lower_key = key.lower()
        if any(marker in lower_key for marker in _SECRET_KEYS):
            continue
        if key in _ID_KEYS:
            payload[f"{key}_hash"] = sha256(str(value).encode()).hexdigest()[:16]
        elif key == "error_code":
            if value in _ERROR_CODES:
                payload[key] = value
        elif key in _SAFE_LOG_KEYS:
            payload[key] = _safe_log_value(value)
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _safe_log_value(value: object) -> object:
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return str(value).replace("\n", " ")[:256]


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def configure_json_logging(*, level: str = "INFO") -> None:
    """Configure process logs as one JSON-safe message per line."""

    logging.basicConfig(
        level=level,
        handlers=[logging.StreamHandler()],
        force=True,
    )
    for handler in logging.getLogger().handlers:
        handler.setFormatter(SafeJsonFormatter())
