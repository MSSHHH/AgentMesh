"""Minimal Agent2Agent (A2A) HTTP client.

Implements the stable JSON-RPC over HTTP surface of the A2A protocol:
AgentCard discovery (``/.well-known/agentcard.json``) and ``tasks/send``
with task polling. Kept dependency-free (urllib) so it is not coupled to a
specific a2a-sdk release.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any
from urllib import request as urlrequest


@dataclass(frozen=True, slots=True)
class AgentCardInfo:
    name: str
    description: str
    endpoint: str
    capabilities: list[str]


@dataclass(frozen=True, slots=True)
class A2AResponse:
    text: str
    task_id: str | None
    status: str
    context_id: str | None = None


class A2AError(RuntimeError):
    """A remote A2A agent could not be invoked."""


JsonObject = dict[str, Any]


def _decode_object(payload: bytes) -> JsonObject:
    value: object = json.loads(payload.decode("utf-8"))
    if not isinstance(value, dict):
        raise A2AError("A2A response is not a JSON object")
    return value


def _post_json(
    url: str,
    payload: JsonObject,
    *,
    api_key: str | None,
    timeout: float,
) -> JsonObject:
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    request = urlrequest.Request(  # noqa: S310 - caller only permits HTTP(S)
        url,
        data=json.dumps(payload).encode(),
        headers=headers,
        method="POST",
    )
    try:
        with urlrequest.urlopen(request, timeout=timeout) as response:  # noqa: S310
            return _decode_object(response.read())
    except urlrequest.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")[:300]
        raise A2AError(f"A2A HTTP {error.code} on {url}: {detail}") from None


def _get_json(url: str, *, api_key: str | None, timeout: float) -> JsonObject:
    headers = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    request = urlrequest.Request(  # noqa: S310 - caller only permits HTTP(S)
        url, headers=headers, method="GET"
    )
    try:
        with urlrequest.urlopen(request, timeout=timeout) as response:  # noqa: S310
            return _decode_object(response.read())
    except urlrequest.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")[:300]
        raise A2AError(f"A2A HTTP {error.code} on {url}: {detail}") from None


def agentcard_url(endpoint: str) -> str:
    base = validate_endpoint(endpoint)
    if base.endswith("/.well-known/agentcard.json"):
        return base
    return base + "/.well-known/agentcard.json"


def fetch_agent_card(
    endpoint: str,
    *,
    api_key: str | None = None,
    timeout: float = 10.0,
) -> AgentCardInfo:
    document = _get_json(
        agentcard_url(endpoint),
        api_key=api_key,
        timeout=timeout,
    )
    card = document.get("card", document) if isinstance(document, dict) else {}
    if not isinstance(card, dict):
        raise A2AError("AgentCard is invalid")
    name = str(card.get("name") or endpoint)
    description = str(card.get("description") or "")
    skills = card.get("skills") or []
    capabilities = [
        str(skill.get("id") or skill.get("name")) for skill in skills if isinstance(skill, dict)
    ]
    return AgentCardInfo(
        name=name,
        description=description,
        endpoint=endpoint,
        capabilities=capabilities,
    )


def send_message(
    endpoint: str,
    text: str,
    *,
    api_key: str | None = None,
    timeout: float = 60.0,
    poll_interval: float = 1.0,
    context_id: str | None = None,
    agent_config: JsonObject | None = None,
) -> A2AResponse:
    """Send a message to a remote A2A agent and return its final text."""

    if not text.strip():
        raise A2AError("A2A message text is empty")
    url = validate_endpoint(endpoint)
    params: JsonObject = {
        "message": {
            "role": "user",
            "parts": [{"text": text}],
        }
    }
    if context_id:
        # contextId is the A2A-owned continuity handle. sessionId is retained
        # for compatibility with older AgentMesh runtimes speaking tasks/send.
        params["message"]["contextId"] = context_id
        params["sessionId"] = context_id
    if agent_config:
        params["agentConfig"] = agent_config
    payload = {
        "jsonrpc": "2.0",
        "id": "shrimpcrab-1",
        "method": "tasks/send",
        "params": params,
    }
    response = _post_json(url, payload, api_key=api_key, timeout=timeout)
    if "error" in response:
        raise A2AError(f"A2A error: {response['error']}")
    result = response.get("result") or {}
    task_id = result.get("id")
    status = result.get("status", "unknown")
    # Completed responses carry artifacts directly; pending responses need
    # polling via tasks/get.
    if status in {"completed", "success"} or _has_text(result):
        return A2AResponse(
            text=_extract_text(result),
            task_id=str(task_id) if task_id else None,
            status=str(status),
            context_id=_context_id(result) or context_id,
        )
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        time.sleep(poll_interval)
        poll = _post_json(
            url,
            {
                "jsonrpc": "2.0",
                "id": "shrimpcrab-2",
                "method": "tasks/get",
                "params": {"id": task_id},
            },
            api_key=api_key,
            timeout=timeout,
        )
        task = poll.get("result") or {}
        status = task.get("status", "unknown")
        if status in {"completed", "canceled", "failed", "error"} or _has_text(task):
            return A2AResponse(
                text=_extract_text(task),
                task_id=str(task_id) if task_id else None,
                status=str(status),
                context_id=_context_id(task) or context_id,
            )
    raise A2AError(f"A2A task {task_id} timed out")


def _has_text(task: JsonObject) -> bool:
    return bool(_extract_text(task))


def _extract_text(task: JsonObject) -> str:
    parts: list[str] = []
    artifacts = task.get("artifacts") or []
    if isinstance(artifacts, list):
        for artifact in artifacts:
            if not isinstance(artifact, dict):
                continue
            artifact_parts = artifact.get("parts") or []
            for part in artifact_parts:
                if not isinstance(part, dict):
                    continue
                text = part.get("text")
                if isinstance(text, str) and text.strip():
                    parts.append(text)
    if parts:
        return "\n".join(parts).strip()
    message = task.get("message") or {}
    message_parts = message.get("parts") or []
    parts.extend(
        part["text"]
        for part in message_parts
        if isinstance(part, dict) and isinstance(part.get("text"), str)
    )
    return "\n".join(parts).strip()


def _context_id(result: JsonObject) -> str | None:
    candidates = [
        result.get("contextId"),
        result.get("context_id"),
        (result.get("message") or {}).get("contextId")
        if isinstance(result.get("message"), dict)
        else None,
    ]
    for candidate in candidates:
        if isinstance(candidate, str) and candidate:
            return candidate
    return None


def validate_endpoint(endpoint: str) -> str:
    endpoint = (endpoint or "").strip()
    if not endpoint.startswith(("http://", "https://")):
        raise A2AError("A2A endpoint must be an http(s) URL")
    return endpoint.rstrip("/")
