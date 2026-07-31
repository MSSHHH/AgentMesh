"""Observability boundary tests."""

from typing import Any

import pytest
from starlette.types import Message, Scope

from shrimpcrab.observability import (
    ContentCapturePolicy,
    CorrelationIdMiddleware,
    bind_correlation_id,
    configure_logging,
    current_correlation_id,
    iter_with_trace_context,
    make_redaction_processor,
    redact_value,
    reset_correlation_id,
    traced_operation,
)


@pytest.mark.unit
def test_redaction_hides_nested_secrets_and_content_by_default() -> None:
    value = {
        "authorization": "Bearer top-secret",
        "nested": {"api-key": "sk-fixture-secret", "content": "private prompt"},
    }

    assert redact_value(value) == {
        "authorization": "[REDACTED]",
        "nested": {"api-key": "[REDACTED]", "content": "[CONTENT OMITTED]"},
    }


@pytest.mark.unit
def test_opt_in_content_capture_is_bounded_and_still_redacted() -> None:
    value = redact_value(
        "prefix Bearer abcdefghijklmnopqrstuvwxyz suffix",
        key="prompt",
        policy=ContentCapturePolicy(enabled=True, max_characters=24),
    )

    assert value == "prefix [REDACTED] suffix"
    assert len(value) == 24


@pytest.mark.unit
def test_redaction_handles_sequences_and_inline_tokens() -> None:
    assert redact_value(["token-abcdefgh", 3]) == ["[REDACTED]", 3]
    assert redact_value(("safe", "eyJabc.def.ghi")) == ("safe", "[REDACTED]")


@pytest.mark.unit
def test_logging_processors_add_context_and_redact() -> None:
    configure_logging(level="not-a-level", json_output=True)
    configure_logging(level="DEBUG", json_output=False)
    processor = make_redaction_processor()
    token = bind_correlation_id("processor-id")
    try:
        event = processor(None, "info", {"password": "fixture", "event": "safe"})
        assert event == {"password": "[REDACTED]", "event": "safe"}
    finally:
        reset_correlation_id(token)


@pytest.mark.unit
def test_tracing_hook_accepts_safe_attributes_without_sdk() -> None:
    token = bind_correlation_id("fixture-correlation")
    try:
        with traced_operation("fixture", attributes={"fixture.count": 1}):
            assert current_correlation_id() == "fixture-correlation"
    finally:
        reset_correlation_id(token)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_middleware_preserves_valid_id_and_returns_response_header() -> None:
    seen_id: str | None = None
    sent: list[Message] = []

    async def app(scope: Scope, receive: Any, send: Any) -> None:
        nonlocal seen_id
        seen_id = current_correlation_id()
        await send({"type": "http.response.start", "status": 204, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": "/",
        "raw_path": b"/",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"x-correlation-id", b"fixture-id")],
        "server": ("test", 80),
        "client": ("test", 1),
        "state": {},
    }

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: Message) -> None:
        sent.append(message)

    await CorrelationIdMiddleware(app)(scope, receive, send)

    assert seen_id == "fixture-id"
    assert (b"x-correlation-id", b"fixture-id") in sent[0]["headers"]
    assert current_correlation_id() is None


@pytest.mark.unit
def test_invalid_correlation_id_is_replaced() -> None:
    token = bind_correlation_id("contains spaces")
    try:
        value = current_correlation_id()
        assert value is not None
        assert value != "contains spaces"
        assert len(value) == 32
    finally:
        reset_correlation_id(token)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_non_request_scope_passes_through_without_context() -> None:
    called = False

    async def app(scope: Scope, receive: Any, send: Any) -> None:
        nonlocal called
        called = True

    async def receive() -> Message:
        return {"type": "lifespan.startup"}

    async def send(message: Message) -> None:
        del message

    scope: Scope = {"type": "lifespan", "asgi": {"version": "3.0", "spec_version": "2.0"}}
    await CorrelationIdMiddleware(app)(scope, receive, send)

    assert called is True
    assert current_correlation_id() is None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_async_trace_context_iterator_preserves_values() -> None:
    async def values() -> Any:
        yield 1
        yield 2

    result = [item async for item in iter_with_trace_context(values())]

    assert result == [1, 2]


@pytest.mark.unit
def test_trace_without_bound_correlation_is_a_noop_safe_hook() -> None:
    with traced_operation("without-correlation"):
        assert current_correlation_id() is None
