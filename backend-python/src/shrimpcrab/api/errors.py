"""Uniform request limits and safe HTTP error mapping."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import IntegrityError
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from shrimpcrab.api.models import ApiError
from shrimpcrab.observability import current_correlation_id


class RequestBodyTooLargeError(ValueError):
    """The request body exceeded its configured byte limit."""


class RequestBodyLimitMiddleware:
    def __init__(
        self,
        app: ASGIApp,
        *,
        max_bytes: int,
        path_limits: dict[str, int] | None = None,
    ) -> None:
        self.app = app
        self.max_bytes = max_bytes
        self.path_limits = path_limits or {}

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request_path = str(scope.get("path", ""))
        max_bytes = next(
            (
                limit
                for prefix, limit in self.path_limits.items()
                if request_path == prefix or request_path.startswith(prefix + "/")
            ),
            self.max_bytes,
        )
        content_length = next(
            (
                int(value)
                for name, value in scope.get("headers", [])
                if name.lower() == b"content-length" and value.isdigit()
            ),
            None,
        )
        if content_length is not None and content_length > max_bytes:
            await _too_large(scope, receive, send)
            return
        consumed = 0

        async def limited_receive() -> Message:
            nonlocal consumed
            message = await receive()
            if message["type"] == "http.request":
                consumed += len(message.get("body", b""))
                if consumed > max_bytes:
                    raise RequestBodyTooLargeError
            return message

        try:
            await self.app(scope, limited_receive, send)
        except RequestBodyTooLargeError:
            await _too_large(scope, receive, send)


async def _too_large(scope: Scope, receive: Receive, send: Send) -> None:
    response = JSONResponse(
        status_code=413,
        content=ApiError(
            message="Request body is too large",
            code="request_body_too_large",
            correlation_id=current_correlation_id(),
        ).model_dump(by_alias=True, exclude_none=True),
    )
    await response(scope, receive, send)


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(RequestValidationError)
    async def validation_error(
        _request: Request, error: RequestValidationError
    ) -> JSONResponse:
        return _error_response(
            422,
            "Request validation failed",
            "validation_error",
            details={"issues": _safe_validation_issues(error.errors())},
        )

    @app.exception_handler(HTTPException)
    async def http_error(_request: Request, error: HTTPException) -> JSONResponse:
        detail = error.detail if isinstance(error.detail, str) else "Request failed"
        return _error_response(error.status_code, detail, "http_error")

    @app.exception_handler(IntegrityError)
    async def integrity_error(
        _request: Request, _error: IntegrityError
    ) -> JSONResponse:
        return _error_response(
            409,
            "名称已被占用, 请换一个名称",
            "conflict",
        )

    @app.exception_handler(Exception)
    async def internal_error(_request: Request, _error: Exception) -> JSONResponse:
        return _error_response(
            500,
            "Internal server error",
            "internal_error",
        )


def _error_response(
    status: int,
    message: str,
    code: str,
    *,
    details: dict[str, object] | None = None,
) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content=ApiError(
            message=message,
            code=code,
            correlation_id=current_correlation_id(),
            details=details,
        ).model_dump(by_alias=True, exclude_none=True),
    )


def _safe_validation_issues(errors: Sequence[Any]) -> list[dict[str, object]]:
    return [
        {
            "location": [str(part) for part in error.get("loc", ())],
            "type": str(error.get("type", "invalid")),
            "message": str(error.get("msg", "Invalid value")),
        }
        for error in errors
    ]
