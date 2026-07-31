from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from typing import Any
from uuid import uuid4

import pytest

from shrimpcrab.memory.contracts import SourceManifestItem
from shrimpcrab.memory.curation.evidence import sha256_text
from shrimpcrab.memory.curation.source_client import (
    SourceClient,
    SourceHashMismatch,
    SourceResponseInvalid,
    SourceSizeMismatch,
)


@contextmanager
def platform_server(
    response_payload: dict[str, Any],
    *,
    status: int = 200,
    content_type: str = "application/json",
    location: str | None = None,
) -> Iterator[tuple[str, dict[str, str]]]:
    request: dict[str, str] = {}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            request["path"] = self.path
            request["authorization"] = self.headers.get("Authorization", "")
            body = json.dumps(response_payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            if location is not None:
                self.send_header("Location", location)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        host, port = server.server_address
        yield f"http://{host}:{port}", request
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def manifest_item(
    source_id: str,
    content: str,
    *,
    content_hash: str | None = None,
    content_size_bytes: int | None = None,
) -> SourceManifestItem:
    return SourceManifestItem(
        source_id=source_id,
        source_type="project_document",
        logical_path="docs/architecture.md",
        content_hash=content_hash or sha256_text(content),
        content_size_bytes=(
            len(content.encode("utf-8"))
            if content_size_bytes is None
            else content_size_bytes
        ),
        authority_rank=80,
        observed_at=datetime(2026, 7, 26, tzinfo=UTC),
    )


def test_source_client_fetches_bounded_authenticated_source() -> None:
    source_id = str(uuid4())
    content = "PostgreSQL is selected."
    payload = {
        "sourceId": source_id,
        "content": content,
        "contentHash": sha256_text(content),
        "authorityRank": 100,
    }

    with platform_server(payload) as (base_url, request):
        result = SourceClient(base_url, "test-service-token").fetch(
            "workflow/with spaces",
            manifest_item(source_id, content),
        )

    assert request == {
        "path": (
            "/internal/v1/workflow-executions/workflow%2Fwith%20spaces/"
            f"memory-sources/{source_id}"
        ),
        "authorization": "Bearer test-service-token",
    }
    assert result.content == content
    assert result.authority_rank == 80
    assert result.source_type == "project_document"
    assert result.logical_path == "docs/architecture.md"


def test_source_client_rejects_manifest_hash_mismatch() -> None:
    source_id = str(uuid4())
    content = "changed"
    payload = {
        "sourceId": source_id,
        "content": content,
        "contentHash": sha256_text(content),
    }

    with platform_server(payload) as (base_url, _):
        with pytest.raises(SourceHashMismatch) as error:
            SourceClient(base_url, "test-service-token").fetch(
                "workflow-1",
                manifest_item(
                    source_id,
                    content,
                    content_hash="sha256:" + ("a" * 64),
                ),
            )

    assert error.value.code == "source_hash_mismatch"
    assert error.value.retryable is False


def test_source_client_rejects_claimed_hash_that_does_not_match_content() -> None:
    source_id = str(uuid4())
    content = "changed"
    payload = {
        "sourceId": source_id,
        "content": content,
        "contentHash": "sha256:" + ("b" * 64),
    }

    with platform_server(payload) as (base_url, _):
        with pytest.raises(SourceHashMismatch):
            SourceClient(base_url, "test-service-token").fetch(
                "workflow-1",
                manifest_item(
                    source_id,
                    content,
                    content_hash="sha256:" + ("b" * 64),
                ),
            )


def test_source_client_rejects_size_mismatch() -> None:
    source_id = str(uuid4())
    content = "PostgreSQL"
    payload = {
        "sourceId": source_id,
        "content": content,
        "contentHash": sha256_text(content),
    }

    with platform_server(payload) as (base_url, _):
        with pytest.raises(SourceSizeMismatch) as error:
            SourceClient(base_url, "test-service-token").fetch(
                "workflow-1",
                manifest_item(
                    source_id,
                    content,
                    content_size_bytes=len(content.encode("utf-8")) + 1,
                ),
            )

    assert error.value.code == "source_size_mismatch"
    assert error.value.retryable is False


def test_source_client_rejects_non_json_content_type() -> None:
    source_id = str(uuid4())
    content = "PostgreSQL"
    payload = {
        "sourceId": source_id,
        "content": content,
        "contentHash": sha256_text(content),
    }

    with platform_server(payload, content_type="text/plain") as (base_url, _):
        with pytest.raises(SourceResponseInvalid) as error:
            SourceClient(base_url, "test-service-token").fetch(
                "workflow-1",
                manifest_item(source_id, content),
            )

    assert error.value.code == "source_response_invalid"
    assert error.value.retryable is False


def test_source_client_accepts_json_content_type_with_charset() -> None:
    source_id = str(uuid4())
    content = "PostgreSQL"
    payload = {
        "sourceId": source_id,
        "content": content,
        "contentHash": sha256_text(content),
    }

    with platform_server(
        payload,
        content_type="application/json; charset=utf-8",
    ) as (base_url, _):
        result = SourceClient(base_url, "test-service-token").fetch(
            "workflow-1",
            manifest_item(source_id, content),
        )

    assert result.content == content


def test_source_client_rejects_redirect_without_forwarding_service_token() -> None:
    source_id = str(uuid4())
    content = "PostgreSQL"
    payload = {
        "sourceId": source_id,
        "content": content,
        "contentHash": sha256_text(content),
    }

    with platform_server(payload) as (target_url, target_request):
        with platform_server(
            {},
            status=302,
            location=f"{target_url}/captured",
        ) as (redirect_url, redirect_request):
            with pytest.raises(SourceResponseInvalid):
                SourceClient(redirect_url, "test-service-token").fetch(
                    "workflow-1",
                    manifest_item(source_id, content),
                )

    assert redirect_request["authorization"] == "Bearer test-service-token"
    assert target_request == {}
