"""Small async adapter for Mem0 Platform and the self-hosted REST server."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import quote

import httpx


Mem0Mode = Literal["platform", "oss"]


@dataclass(frozen=True, slots=True)
class Mem0Memory:
    id: str
    text: str
    score: float | None = None
    created_at: str | None = None
    updated_at: str | None = None


def project_memory_app_id(
    tenant_id: str,
    project_id: str,
    *,
    prefix: str = "agentmesh",
) -> str:
    """Build the only long-term-memory namespace used by AgentMesh."""

    if not tenant_id or not project_id or not prefix.strip():
        raise ValueError("tenant, project, and app prefix are required")
    return f"{prefix.strip()}:{tenant_id}:{project_id}"


class Mem0Client:
    """HTTP boundary that keeps Mem0 API differences out of workflow code.

    Mem0 Platform supports ``app_id`` directly. The current self-hosted REST
    server exposes user/agent/run scopes, so the OSS adapter maps AgentMesh's
    project ``app_id`` to ``agent_id`` without changing product semantics.
    """

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        mode: Mem0Mode = "platform",
        timeout_seconds: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if mode not in {"platform", "oss"}:
            raise ValueError("unsupported Mem0 API mode")
        if not base_url.startswith(("http://", "https://")):
            raise ValueError("Mem0 base URL must use HTTP or HTTPS")
        self.mode = mode
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            timeout=timeout_seconds,
            headers=self._headers(api_key),
            transport=transport,
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def search_project(
        self,
        *,
        app_id: str,
        query: str,
        limit: int,
    ) -> list[Mem0Memory]:
        if not query.strip():
            return []
        if self.mode == "platform":
            response = await self._client.post(
                "/v3/memories/search/",
                json={
                    "query": query,
                    "filters": {"app_id": app_id},
                    "top_k": limit,
                    "rerank": False,
                },
            )
        else:
            response = await self._client.post(
                "/search",
                json={
                    "query": query,
                    "filters": {"agent_id": app_id},
                    "top_k": limit,
                },
            )
        response.raise_for_status()
        return _parse_memories(response.json())[:limit]

    async def add_project_memory(
        self,
        *,
        app_id: str,
        execution_id: str,
        content: str,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "messages": [{"role": "user", "content": content}],
            "run_id": execution_id,
            "infer": True,
        }
        if self.mode == "platform":
            payload["app_id"] = app_id
            path = "/v3/memories/add/"
        else:
            payload["agent_id"] = app_id
            path = "/memories"
        response = await self._client.post(path, json=payload)
        response.raise_for_status()
        value = response.json()
        result = value if isinstance(value, dict) else {"result": value}
        event_id = result.get("event_id")
        if self.mode == "platform" and isinstance(event_id, str) and event_id:
            return await self._wait_for_event(event_id)
        return result

    async def list_project_memories(
        self,
        *,
        app_id: str,
        limit: int = 200,
    ) -> list[Mem0Memory]:
        if self.mode == "platform":
            response = await self._client.post(
                "/v3/memories/",
                params={"page": 1, "page_size": min(limit, 200)},
                json={"filters": {"app_id": app_id}},
            )
        else:
            response = await self._client.get(
                "/memories",
                params={"agent_id": app_id, "top_k": min(limit, 1000)},
            )
        response.raise_for_status()
        return _parse_memories(response.json())[:limit]

    async def update_memory(self, memory_id: str, text: str) -> dict[str, Any]:
        prefix = "/v1" if self.mode == "platform" else ""
        response = await self._client.put(
            f"{prefix}/memories/{quote(memory_id, safe='')}",
            json={"text": text},
        )
        response.raise_for_status()
        value = response.json()
        return value if isinstance(value, dict) else {"result": value}

    async def delete_memory(self, memory_id: str) -> None:
        prefix = "/v1" if self.mode == "platform" else ""
        response = await self._client.delete(
            f"{prefix}/memories/{quote(memory_id, safe='')}"
        )
        response.raise_for_status()

    async def delete_project_memories(self, *, app_id: str) -> None:
        if self.mode == "platform":
            response = await self._client.delete(
                "/v1/memories/",
                params={"app_id": app_id},
            )
        else:
            response = await self._client.delete(
                "/memories",
                params={"agent_id": app_id},
            )
        response.raise_for_status()

    def _headers(self, api_key: str) -> dict[str, str]:
        headers = {"Accept": "application/json", "Content-Type": "application/json"}
        if api_key:
            if self.mode == "platform":
                headers["Authorization"] = f"Token {api_key}"
            else:
                headers["X-API-Key"] = api_key
        return headers

    async def _wait_for_event(self, event_id: str) -> dict[str, Any]:
        for _ in range(120):
            response = await self._client.get(
                f"/v1/event/{quote(event_id, safe='')}/"
            )
            response.raise_for_status()
            value = response.json()
            if not isinstance(value, dict):
                raise ValueError("Mem0 event response is not an object")
            status = str(value.get("status", "")).upper()
            if status == "SUCCEEDED":
                return value
            if status == "FAILED":
                raise RuntimeError(
                    str(value.get("message") or "Mem0 memory extraction failed")
                )
            await asyncio.sleep(0.25)
        raise TimeoutError("Mem0 memory extraction did not complete in time")


def _parse_memories(value: Any) -> list[Mem0Memory]:
    if isinstance(value, dict):
        raw = value.get("results")
        if not isinstance(raw, list):
            raw = value.get("data")
    else:
        raw = value
    if not isinstance(raw, list):
        return []
    memories: list[Mem0Memory] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        memory_id = item.get("id") or item.get("memory_id")
        text = item.get("memory") or item.get("text") or item.get("data")
        if not isinstance(memory_id, str) or not isinstance(text, str) or not text.strip():
            continue
        score = item.get("score")
        memories.append(
            Mem0Memory(
                id=memory_id,
                text=text.strip(),
                score=float(score) if isinstance(score, int | float) else None,
                created_at=_optional_string(item.get("created_at")),
                updated_at=_optional_string(item.get("updated_at")),
            )
        )
    return memories


def _optional_string(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None
