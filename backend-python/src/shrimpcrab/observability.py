"""Structured logging, correlation, redaction, and tracing boundaries."""

from __future__ import annotations

import contextvars
import logging
import re
import sys
import uuid
from collections.abc import AsyncIterator, Iterator, Mapping, MutableMapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, cast

import structlog
from opentelemetry import trace
from starlette.types import ASGIApp, Message, Receive, Scope, Send

CORRELATION_HEADER = b"x-correlation-id"
_CORRELATION_PATTERN = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_SECRET_PATTERN = re.compile(
    r"(?i)(bearer\s+[A-Za-z0-9._~+/=-]+|"
    r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b|"
    r"\b(?:sk|key|token)-[A-Za-z0-9_-]{8,}\b)"
)
_correlation_id: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "correlation_id", default=None
)

SENSITIVE_KEYS = frozenset(
    {
        "api_key",
        "app_secret",
        "authorization",
        "cookie",
        "jwt",
        "master_key",
        "password",
        "password_hash",
        "provider_key",
        "secret",
        "secret_access_key",
        "set_cookie",
        "token",
        "verification_token",
        "webhook_secret",
    }
)
CONTENT_KEYS = frozenset(
    {
        "body",
        "content",
        "input",
        "message",
        "output",
        "prompt",
        "request_body",
        "response_body",
    }
)


@dataclass(frozen=True, slots=True)
class ContentCapturePolicy:
    """Controls whether user/model content may enter diagnostic logs or spans."""

    enabled: bool = False
    max_characters: int = 256


def current_correlation_id() -> str | None:
    """Return the request/job correlation ID bound to this context."""

    return _correlation_id.get()


def bind_correlation_id(value: str | None = None) -> contextvars.Token[str | None]:
    """Bind a validated caller ID or generate an opaque replacement."""

    correlation_id = value if value and _CORRELATION_PATTERN.fullmatch(value) else uuid.uuid4().hex
    return _correlation_id.set(correlation_id)


def reset_correlation_id(token: contextvars.Token[str | None]) -> None:
    """Restore the preceding correlation context."""

    _correlation_id.reset(token)


def _normalized_key(key: object) -> str:
    return str(key).strip().lower().replace("-", "_")


def _redact_string(value: str) -> str:
    return _SECRET_PATTERN.sub("[REDACTED]", value)


def redact_value(
    value: Any, *, key: object = "", policy: ContentCapturePolicy | None = None
) -> Any:
    """Recursively redact secrets and omit content unless capture is explicitly enabled."""

    capture = policy or ContentCapturePolicy()
    normalized_key = _normalized_key(key)
    if normalized_key in SENSITIVE_KEYS or normalized_key.endswith(("_secret", "_token", "_key")):
        return "[REDACTED]"
    if normalized_key in CONTENT_KEYS:
        if not capture.enabled:
            return "[CONTENT OMITTED]"
        rendered = _redact_string(str(value))
        return rendered[: capture.max_characters]
    if isinstance(value, Mapping):
        return {
            child_key: redact_value(child_value, key=child_key, policy=capture)
            for child_key, child_value in value.items()
        }
    if isinstance(value, list):
        return [redact_value(item, policy=capture) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_value(item, policy=capture) for item in value)
    if isinstance(value, str):
        return _redact_string(value)
    return value


def _add_correlation_id(
    _logger: Any, _method_name: str, event_dict: MutableMapping[str, Any]
) -> MutableMapping[str, Any]:
    correlation_id = current_correlation_id()
    if correlation_id is not None:
        event_dict["correlation_id"] = correlation_id
    return event_dict


def make_redaction_processor(
    policy: ContentCapturePolicy | None = None,
) -> structlog.types.Processor:
    """Create a structlog processor with an immutable capture policy."""

    capture = policy or ContentCapturePolicy()

    def processor(
        _logger: Any, _method_name: str, event_dict: MutableMapping[str, Any]
    ) -> dict[str, Any]:
        return cast(dict[str, Any], redact_value(event_dict, policy=capture))

    return processor


def configure_logging(
    *,
    level: str = "INFO",
    json_output: bool = True,
    capture_policy: ContentCapturePolicy | None = None,
) -> None:
    """Configure stdlib and structlog for deterministic structured output."""

    renderer: structlog.types.Processor = (
        structlog.processors.JSONRenderer()
        if json_output
        else structlog.dev.ConsoleRenderer(colors=sys.stderr.isatty())
    )
    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        _add_correlation_id,
        make_redaction_processor(capture_policy),
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
    ]
    logging.basicConfig(
        format="%(message)s",
        level=getattr(logging, level.upper(), logging.INFO),
        stream=sys.__stdout__,
        force=True,
    )
    structlog.configure(
        processors=[*shared_processors, renderer],
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level.upper(), logging.INFO)
        ),
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )


def configure_tracing() -> None:
    """Install a local SDK provider when the host has not installed one.

    Deployments that already configure OpenTelemetry keep their provider.  The
    fallback provider is intentionally exporter-free but still creates valid
    trace/span IDs, allowing durable workflow events to be correlated locally;
    an OTLP exporter can be attached by the deployment without changing the
    workflow code.
    """

    if trace.get_tracer_provider().__class__.__name__ != "ProxyTracerProvider":
        return
    try:
        from opentelemetry.sdk.trace import TracerProvider  # noqa: PLC0415
    except ImportError:  # pragma: no cover - optional in minimal installations
        return
    trace.set_tracer_provider(TracerProvider())


class CorrelationIdMiddleware:
    """Bind one correlation ID and return it on every HTTP response."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in {"http", "websocket"}:
            await self.app(scope, receive, send)
            return
        incoming = next(
            (
                value.decode("ascii", errors="ignore")
                for name, value in scope.get("headers", [])
                if name.lower() == CORRELATION_HEADER
            ),
            None,
        )
        token = bind_correlation_id(incoming)
        correlation_id = current_correlation_id()

        async def send_with_correlation(message: Message) -> None:
            if message["type"] == "http.response.start" and correlation_id is not None:
                headers = list(message.get("headers", []))
                headers.append((CORRELATION_HEADER, correlation_id.encode("ascii")))
                message = {**message, "headers": headers}
            await send(message)

        try:
            await self.app(scope, receive, send_with_correlation)
        finally:
            reset_correlation_id(token)


@contextmanager
def traced_operation(
    name: str,
    *,
    attributes: Mapping[str, str | bool | int | float] | None = None,
) -> Iterator[trace.Span]:
    """Create an OpenTelemetry span without requiring an SDK/exporter."""

    tracer = trace.get_tracer("shrimpcrab")
    with tracer.start_as_current_span(name) as span:
        correlation_id = current_correlation_id()
        if correlation_id is not None:
            span.set_attribute("shrimpcrab.correlation_id", correlation_id)
        for key, value in (attributes or {}).items():
            span.set_attribute(key, value)
        yield span


async def iter_with_trace_context(iterator: AsyncIterator[Any]) -> AsyncIterator[Any]:
    """Keep the current context active while consuming an async stream."""

    async for item in iterator:
        yield item
