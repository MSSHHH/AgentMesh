"""Authenticated, bounded retrieval of Workflow-completion sources."""

from __future__ import annotations

from datetime import datetime
import json
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import (
    HTTPRedirectHandler,
    Request,
    build_opener,
)

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

from shrimpcrab.memory.contracts import (
    ContentHash,
    MAX_SOURCE_CONTENT_BYTES,
    SourceManifestItem,
    SourceType,
)
from shrimpcrab.memory.curation.evidence import sha256_text

MAX_SOURCE_RESPONSE_BYTES = MAX_SOURCE_CONTENT_BYTES * 6 + 65_536


class SourceClientError(RuntimeError):
    code = "source_client_error"
    retryable = False

    def __init__(self, source_id: str) -> None:
        self.source_id = source_id
        super().__init__(f"{self.code}: {source_id}")


class SourceAuthorizationError(SourceClientError):
    code = "source_authorization_error"


class SourceNotFound(SourceClientError):
    code = "source_not_found"


class SourceHashMismatch(SourceClientError):
    code = "source_hash_mismatch"


class SourceSizeMismatch(SourceClientError):
    code = "source_size_mismatch"


class SourceTooLarge(SourceClientError):
    code = "source_too_large"


class SourceFetchTransientError(SourceClientError):
    code = "source_fetch_transient_error"
    retryable = True


class SourceResponseInvalid(SourceClientError):
    code = "source_response_invalid"


class SourceContent(BaseModel):
    """Fetched source plus authority copied from the accepted manifest."""

    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="ignore",
    )

    source_id: str = Field(min_length=1)
    content: str
    content_hash: ContentHash
    source_type: SourceType = "agent_output"
    logical_path: str | None = None
    authority_rank: int = Field(default=0, ge=0, le=100)
    observed_at: datetime | None = None
    execution_id: str | None = None


class _SourceResponse(BaseModel):
    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="ignore",
    )

    source_id: str = Field(min_length=1)
    content: str
    content_hash: ContentHash


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(
        self,
        request: Request,
        file_pointer: Any,
        code: int,
        message: str,
        headers: Any,
        new_url: str,
    ) -> None:
        return None


class SourceClient:
    """Fetch sources from the Platform without resolving arbitrary paths."""

    def __init__(
        self,
        base_url: str,
        service_token: str,
        *,
        timeout_seconds: float = 10.0,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._token = service_token
        self._timeout_seconds = timeout_seconds
        self._opener = build_opener(_NoRedirectHandler)

    def fetch(
        self,
        execution_id: str,
        item: SourceManifestItem,
    ) -> SourceContent:
        execution_path = quote(execution_id, safe="")
        source_path = quote(item.source_id, safe="")
        url = (
            f"{self._base_url}/internal/v1/workflow-executions/"
            f"{execution_path}/memory-sources/{source_path}"
        )
        request = Request(
            url,
            method="GET",
            headers={
                "Authorization": f"Bearer {self._token}",
                "Accept": "application/json",
            },
        )
        try:
            with self._opener.open(
                request,
                timeout=self._timeout_seconds,
            ) as response:
                if response.headers.get_content_type() != "application/json":
                    raise SourceResponseInvalid(item.source_id)
                raw = response.read(MAX_SOURCE_RESPONSE_BYTES + 1)
                if len(raw) > MAX_SOURCE_RESPONSE_BYTES:
                    raise SourceTooLarge(item.source_id)
        except SourceClientError:
            raise
        except HTTPError as error:
            if error.code in {401, 403}:
                raise SourceAuthorizationError(item.source_id) from None
            if error.code == 404:
                raise SourceNotFound(item.source_id) from None
            if error.code >= 500 or error.code == 429:
                raise SourceFetchTransientError(item.source_id) from None
            raise SourceResponseInvalid(item.source_id) from None
        except (TimeoutError, URLError):
            raise SourceFetchTransientError(item.source_id) from None

        try:
            payload: Any = json.loads(raw)
            response_source = _SourceResponse.model_validate(payload)
        except (ValueError, TypeError):
            raise SourceResponseInvalid(item.source_id) from None

        if response_source.source_id != item.source_id:
            raise SourceResponseInvalid(item.source_id)
        actual_hash = sha256_text(response_source.content)
        if (
            response_source.content_hash != item.content_hash
            or actual_hash != response_source.content_hash
        ):
            raise SourceHashMismatch(item.source_id)

        actual_size = len(response_source.content.encode("utf-8"))
        if actual_size > MAX_SOURCE_CONTENT_BYTES:
            raise SourceTooLarge(item.source_id)
        if actual_size != item.content_size_bytes:
            raise SourceSizeMismatch(item.source_id)

        return SourceContent(
            source_id=item.source_id,
            content=response_source.content,
            content_hash=response_source.content_hash,
            source_type=item.source_type,
            logical_path=item.logical_path,
            authority_rank=item.authority_rank,
            observed_at=item.observed_at,
            execution_id=execution_id,
        )
