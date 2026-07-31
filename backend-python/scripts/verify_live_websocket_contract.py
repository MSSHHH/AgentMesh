"""Verify captured legacy WebSocket behavior against a live Python deployment."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any

import httpx
import websockets
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed


def _http_json(
    base_url: str,
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    token: str | None = None,
) -> tuple[int, Any]:
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    response = httpx.request(
        method,
        f"{base_url.rstrip('/')}{path}",
        json=body,
        headers=headers,
        timeout=10,
    )
    return response.status_code, response.json() if response.content else None


def _normalize(value: Any) -> Any:
    if isinstance(value, list):
        return [_normalize(item) for item in value]
    if not isinstance(value, dict):
        return value
    result: dict[str, Any] = {}
    for key, raw in value.items():
        if key.lower().endswith("token") or "secret" in key.lower():
            result[key] = "<REDACTED>"
        elif (
            key == "id" or key.endswith("Id") or key in {"sessionId", "conversationId"}
        ) and isinstance(raw, str):
            result[key] = "<ID>"
        else:
            result[key] = _normalize(raw)
    return result


async def _receive_json(socket: ClientConnection) -> Any:
    return json.loads(await asyncio.wait_for(socket.recv(), timeout=5))


async def _record_channel(
    fixtures: list[dict[str, Any]],
    results: list[dict[str, Any]],
    *,
    channel: str,
    url: str,
) -> None:
    expected_by_interaction = {
        fixture["interaction"]: fixture["received"]
        for fixture in fixtures
        if fixture["channel"] == channel
        and fixture["interaction"] not in {"unauthorized-agent-close"}
    }
    async with websockets.connect(url, open_timeout=5) as socket:
        connected = _normalize(await _receive_json(socket))
        _append(results, channel, "connect", expected_by_interaction["connect"], connected)

        await socket.send(json.dumps({"type": "ping"}))
        pong = _normalize(await _receive_json(socket))
        _append(results, channel, "ping-pong", expected_by_interaction["ping-pong"], pong)

        if channel == "chat":
            for interaction, wire in (
                ("unknown-message", json.dumps({"type": "unsupported"})),
                ("malformed-message", "{not-json"),
                ("empty-chat-message", json.dumps({"type": "message", "payload": ""})),
            ):
                await socket.send(wire)
                actual = _normalize(await _receive_json(socket))
                _append(results, channel, interaction, expected_by_interaction[interaction], actual)

        await socket.close(code=1000, reason="fixture complete")
        actual_close = {"code": socket.close_code, "reason": socket.close_reason}
        _append(results, channel, "close", expected_by_interaction["close"], actual_close)

    async with websockets.connect(url, open_timeout=5) as socket:
        reconnected = _normalize(await _receive_json(socket))
        _append(
            results,
            channel,
            "reconnect",
            expected_by_interaction["reconnect"],
            reconnected,
        )


def _append(
    results: list[dict[str, Any]],
    channel: str,
    interaction: str,
    expected: Any,
    actual: Any,
) -> None:
    results.append(
        {
            "channel": channel,
            "interaction": interaction,
            "matched": actual == expected,
            "expected": expected,
            "actual": actual,
        }
    )


async def _closed_socket(url: str) -> dict[str, Any]:
    try:
        async with websockets.connect(url, open_timeout=5) as socket:
            await asyncio.wait_for(socket.recv(), timeout=5)
    except ConnectionClosed as error:
        return {"code": error.code, "reason": error.reason}
    return {"code": None, "reason": "connection unexpectedly remained open"}


async def _verify_chat_lifecycle(url: str) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    async with websockets.connect(url, open_timeout=5) as socket:
        await _receive_json(socket)
        await socket.send(
            json.dumps(
                {
                    "type": "start",
                    "payload": {"title": "Live WebSocket lifecycle"},
                }
            )
        )
        started = await _receive_json(socket)
        payload = started.get("payload", {}) if isinstance(started, dict) else {}
        conversation_id = payload.get("conversationId")
        session_id = payload.get("sessionId")
        checks.append(
            {
                "interaction": "chat-start",
                "matched": started.get("type") == "session_started"
                and isinstance(conversation_id, str)
                and isinstance(session_id, str),
                "actual": _normalize(started),
            }
        )
        await socket.send(json.dumps({"type": "stop"}))
        stopped: dict[str, Any] = {}
        for _ in range(5):
            candidate = await _receive_json(socket)
            if isinstance(candidate, dict) and candidate.get("type") == "session_stopped":
                stopped = candidate
                break
        checks.append(
            {
                "interaction": "chat-stop",
                "matched": stopped.get("type") == "session_stopped"
                and stopped.get("payload", {}).get("sessionId") == session_id,
                "actual": _normalize(stopped),
            }
        )
    reconnect_url = f"{url}&conversationId={urllib.parse.quote(str(conversation_id))}"
    async with websockets.connect(reconnect_url, open_timeout=5) as socket:
        reconnected = await _receive_json(socket)
        checks.append(
            {
                "interaction": "chat-session-reconnect",
                "matched": reconnected.get("type") == "connected"
                and reconnected.get("payload", {}).get("conversationId")
                == conversation_id
                and reconnected.get("payload", {}).get("sessionId") == session_id,
                "actual": _normalize(reconnected),
            }
        )
    return checks


async def _verify(args: argparse.Namespace) -> dict[str, Any]:
    fixture_document = json.loads(args.fixtures.read_text())
    fixtures: list[dict[str, Any]] = fixture_document["fixtures"]
    suffix = f"{time.time_ns()}"
    status, registration = _http_json(
        args.http_base,
        "POST",
        "/auth/register",
        body={
            "email": f"ws-{suffix}@example.test",
            "username": f"ws-{suffix}",
            "password": "Websocket-Pass-123!",
        },
    )
    if status != 201:
        raise RuntimeError(f"registration failed ({status}): {registration}")
    token = registration["accessToken"]
    headers_token = str(token)

    status, agent_response = _http_json(
        args.http_base,
        "POST",
        "/api/agents",
        token=headers_token,
        body={"name": "WebSocket Fixture Agent", "manifest": {"platform": "codex"}},
    )
    if status != 201:
        raise RuntimeError(f"Agent creation failed ({status}): {agent_response}")
    agent_id = agent_response["agent"]["id"]

    status, project_response = _http_json(
        args.http_base,
        "POST",
        "/api/projects",
        token=headers_token,
        body={"name": "WebSocket contract project"},
    )
    if status != 201:
        raise RuntimeError(f"project creation failed ({status}): {project_response}")
    project_id = project_response["project"]["id"]

    encoded_token = urllib.parse.quote(headers_token, safe="")
    results: list[dict[str, Any]] = []
    await _record_channel(
        fixtures,
        results,
        channel="workflow",
        url=(
            f"{args.ws_base.rstrip('/')}/?token={encoded_token}"
            f"&channel=workflow&projectId={project_id}"
        ),
    )
    chat_url = f"{args.ws_base.rstrip('/')}/?token={encoded_token}&agentId={agent_id}"
    await _record_channel(
        fixtures,
        results,
        channel="chat",
        url=chat_url,
    )
    extended_results = await _verify_chat_lifecycle(chat_url)

    expected_unauthorized = next(
        item["received"]
        for item in fixtures
        if item["interaction"] == "unauthorized-agent-close"
    )
    actual_unauthorized = await _closed_socket(
        f"{args.ws_base.rstrip('/')}/?token={encoded_token}&agentId=missing"
    )
    _append(
        results,
        "chat",
        "unauthorized-agent-close",
        expected_unauthorized,
        actual_unauthorized,
    )

    malformed = await _closed_socket(
        f"{args.ws_base.rstrip('/')}/?token=invalid&channel=workflow"
    )
    health_status, health = _http_json(args.http_base, "GET", "/health")
    expected_replacement = {"code": 4002, "reason": "Invalid token", "serverHealthy": True}
    actual_replacement = {
        **malformed,
        "serverHealthy": health_status == 200 and bool(health),
    }
    _append(
        results,
        "authentication",
        "malformed-token-safe-replacement",
        expected_replacement,
        actual_replacement,
    )

    matched = sum(bool(result["matched"]) for result in results)
    return {
        "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "sourceFixtures": str(args.fixtures),
        "summary": {
            "scenarios": len(results),
            "matched": matched,
            "failed": len(results) - matched,
            "knownLegacyDefectReplaced": True,
            "extendedScenarios": len(extended_results),
            "extendedMatched": sum(
                bool(result["matched"]) for result in extended_results
            ),
        },
        "results": results,
        "extendedResults": extended_results,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--http-base", default="http://127.0.0.1:3002")
    parser.add_argument("--ws-base", default="ws://127.0.0.1:3003")
    parser.add_argument(
        "--fixtures",
        type=Path,
        default=Path("../migration/python-adk2/contracts/websocket-fixtures.json"),
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=Path("../migration/python-adk2/evidence/websocket-differential-python.json"),
    )
    args = parser.parse_args()
    report = asyncio.run(_verify(args))
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    sys.stdout.write(json.dumps(report["summary"], indent=2) + "\n")
    summary = report["summary"]
    return 0 if summary["failed"] == 0 and summary["extendedMatched"] == 3 else 1


if __name__ == "__main__":
    raise SystemExit(main())
