"""Run normalized requests against isolated legacy and Python services."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

import httpx

_VOLATILE_KEY = re.compile(r"(^id$|Id$|At$|Path$|token$)", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class DifferentialCase:
    name: str
    method: str
    path: str
    headers: Mapping[str, str] | None = None
    json: Any | None = None


@dataclass(frozen=True, slots=True)
class NormalizedResponse:
    status_code: int
    content_type: str
    body: Any


@dataclass(frozen=True, slots=True)
class DifferentialResult:
    case: DifferentialCase
    legacy: NormalizedResponse
    python: NormalizedResponse
    legacy_side_effects: Any
    python_side_effects: Any

    @property
    def matches(self) -> bool:
        return (
            self.legacy == self.python
            and self.legacy_side_effects == self.python_side_effects
        )


SideEffectReader = Callable[[str, DifferentialCase], Awaitable[Any]]


class DifferentialRunner:
    def __init__(
        self,
        legacy: httpx.AsyncClient,
        python: httpx.AsyncClient,
        *,
        read_side_effects: SideEffectReader,
    ) -> None:
        self.legacy = legacy
        self.python = python
        self.read_side_effects = read_side_effects

    async def run(self, case: DifferentialCase) -> DifferentialResult:
        legacy_response = await self.legacy.request(
            case.method, case.path, headers=case.headers, json=case.json
        )
        python_response = await self.python.request(
            case.method, case.path, headers=case.headers, json=case.json
        )
        return DifferentialResult(
            case=case,
            legacy=normalize_response(legacy_response),
            python=normalize_response(python_response),
            legacy_side_effects=_normalize(
                await self.read_side_effects("legacy", case)
            ),
            python_side_effects=_normalize(
                await self.read_side_effects("python", case)
            ),
        )


def normalize_response(response: httpx.Response) -> NormalizedResponse:
    content_type = response.headers.get("content-type", "").split(";")[0]
    try:
        body = response.json()
    except ValueError:
        body = response.text
    return NormalizedResponse(
        status_code=response.status_code,
        content_type=content_type,
        body=_normalize(body),
    )


def _normalize(value: Any, *, key: str = "") -> Any:
    if _VOLATILE_KEY.search(key):
        return "<VOLATILE>"
    if isinstance(value, dict):
        return {
            child_key: _normalize(child_value, key=child_key)
            for child_key, child_value in sorted(value.items())
        }
    if isinstance(value, list):
        return [_normalize(item) for item in value]
    return value
