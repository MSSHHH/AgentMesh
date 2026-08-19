"""Run two real Workflow executions and verify native Agent session continuity.

The second Workflow input deliberately omits the random passphrase. Success
requires the same Agent to recover it from its provider-native session.
Durable executions, activations, events, and the session binding are retained
as test evidence.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import secrets
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import jwt
import psycopg

from shrimpcrab.config import load_settings

TERMINAL_STATUSES = {"succeeded", "failed", "cancelled", "timed-out"}


def _workflow_dsl(agent_id: str) -> dict[str, Any]:
    return {
        "schemaVersion": "1.0",
        "name": "Native session continuity E2E",
        "description": "Two executions share one conversation and Agent session.",
        "entryNodeId": "start",
        "nodes": [
            {
                "id": "start",
                "type": "start",
                "label": "Input",
                "outputKey": "user_task",
            },
            {
                "id": "session-agent",
                "type": "agent",
                "label": "Session Agent",
                "kind": "worker",
                "role": "assistant",
                "agentInstanceId": agent_id,
                "inputTemplate": "{{upstream_outputs}}",
                "outputKey": "agent_output",
            },
            {
                "id": "end",
                "type": "end",
                "label": "Output",
                "resultKey": "final_output",
            },
        ],
        "edges": [
            {"id": "start-agent", "from": "start", "to": "session-agent"},
            {"id": "agent-end", "from": "session-agent", "to": "end"},
        ],
        "execution": {
            "mode": "dag",
            "maxConcurrency": 1,
            "timeoutSec": 300,
        },
        "metadata": {
            "source": "template",
        },
    }


def _token(user_id: str, email: str) -> str:
    settings = load_settings()
    now = datetime.now(UTC)
    return str(
        jwt.encode(
            {
                "userId": user_id,
                "email": email,
                "iat": int(now.timestamp()),
                "exp": int((now + timedelta(minutes=30)).timestamp()),
            },
            settings.jwt.secret.get_secret_value(),
            algorithm=settings.jwt.algorithm,
        )
    )


async def _execute(
    client: httpx.AsyncClient,
    *,
    dsl: dict[str, Any],
    task: str,
    conversation_id: str,
) -> dict[str, Any]:
    response = await client.post(
        "/api/workflows/execute",
        headers={"Idempotency-Key": f"session-e2e-{uuid.uuid4().hex}"},
        json={
            "workflowDsl": dsl,
            "task": task,
            "conversationId": conversation_id,
            "dryRun": False,
        },
    )
    if response.is_error:
        raise RuntimeError(f"workflow execute HTTP {response.status_code}: {response.text[:1000]}")
    execution_id = str(response.json()["execution"]["id"])
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        current = await client.get(f"/api/workflows/executions/{execution_id}")
        current.raise_for_status()
        execution = dict(current.json()["execution"])
        if execution.get("status") in TERMINAL_STATUSES:
            if execution["status"] != "succeeded":
                raise RuntimeError(
                    f"workflow {execution_id} ended as {execution['status']}: "
                    f"{execution.get('error')}"
                )
            return execution
        await asyncio.sleep(0.5)
    raise TimeoutError(f"workflow {execution_id} did not finish in 300 seconds")


def _database_evidence(
    *,
    user_id: str,
    agent_id: str,
    conversation_id: str,
    execution_ids: tuple[str, str],
) -> dict[str, Any]:
    settings = load_settings()
    dsn = settings.database.dsn.get_secret_value().replace(
        "postgresql+psycopg://", "postgresql://", 1
    )
    with psycopg.connect(dsn) as connection, connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT context_id, provider_session_id, external_context_id,
                   strategy, status, reset_count
            FROM control_plane.agent_session_bindings
            WHERE user_id = %s AND agent_id = %s AND conversation_id = %s
            """,
            (user_id, agent_id, conversation_id),
        )
        binding = cursor.fetchone()
        cursor.execute(
            """
            SELECT execution_id, output
            FROM workflow_runtime.workflow_activations
            WHERE execution_id = ANY(%s) AND node_id = 'session-agent'
            ORDER BY created_at
            """,
            (list(execution_ids),),
        )
        activations = cursor.fetchall()
        cursor.execute(
            """
            SELECT execution_id, count(*)
            FROM workflow_runtime.workflow_events
            WHERE execution_id = ANY(%s)
            GROUP BY execution_id
            ORDER BY execution_id
            """,
            (list(execution_ids),),
        )
        event_counts = cursor.fetchall()
    if binding is None:
        raise AssertionError("no durable Agent session binding was created")
    return {
        "binding": {
            "contextId": binding[0],
            "providerSessionId": binding[1],
            "externalContextId": binding[2],
            "strategy": binding[3],
            "status": binding[4],
            "resetCount": binding[5],
        },
        "activations": [
            {
                "executionId": row[0],
                "text": row[1].get("text"),
                "diagnostics": row[1].get("diagnostics", {}),
            }
            for row in activations
        ],
        "eventCounts": {row[0]: row[1] for row in event_counts},
    }


async def run(args: argparse.Namespace) -> dict[str, Any]:
    passphrase = f"CTX-{secrets.token_hex(6).upper()}"
    conversation_id = f"session-e2e-{uuid.uuid4().hex}"
    first_task = (
        "这是 Agent 原生会话连续性测试的第一轮。请记住暗号 "
        f"{passphrase}。不要把暗号写入文件或工具, 只保留在当前对话上下文中。"
        "只回复 ACK。"
    )
    second_task = "这是同一对话的第二轮。请只回答我上一轮要求你记住的暗号, 不要解释, 不要调用工具。"
    if passphrase in second_task:
        raise AssertionError("second Workflow input unexpectedly contains the passphrase")

    headers = {"Authorization": f"Bearer {_token(args.user_id, args.email)}"}
    async with httpx.AsyncClient(
        base_url=args.base_url,
        headers=headers,
        timeout=30,
    ) as client:
        first = await _execute(
            client,
            dsl=_workflow_dsl(args.agent_id),
            task=first_task,
            conversation_id=conversation_id,
        )
        second = await _execute(
            client,
            dsl=_workflow_dsl(args.agent_id),
            task=second_task,
            conversation_id=conversation_id,
        )

    evidence = _database_evidence(
        user_id=args.user_id,
        agent_id=args.agent_id,
        conversation_id=conversation_id,
        execution_ids=(first["id"], second["id"]),
    )
    activation_by_execution = {item["executionId"]: item for item in evidence["activations"]}
    first_activation = activation_by_execution.get(first["id"])
    second_activation = activation_by_execution.get(second["id"])
    if first_activation is None or second_activation is None:
        raise AssertionError("both Workflow Agent activations must be durable")
    raw_second_output = second_activation["text"] or ""
    if passphrase not in raw_second_output:
        raise AssertionError(
            "second Agent output did not recover the first Workflow passphrase; "
            f"raw output was: {raw_second_output[:500]}"
        )
    if evidence["binding"]["strategy"] != "native_session":
        raise AssertionError(f"unexpected strategy: {evidence['binding']['strategy']}")
    if not evidence["binding"]["providerSessionId"]:
        raise AssertionError("provider session id was not persisted")
    first_diagnostics = first_activation["diagnostics"]
    second_diagnostics = second_activation["diagnostics"]
    if first_diagnostics.get("sessionResumed") is not False:
        raise AssertionError("first Workflow unexpectedly resumed an existing session")
    if second_diagnostics.get("sessionResumed") is not True:
        raise AssertionError("second Workflow did not report a resumed Agent session")
    if first_diagnostics.get("contextId") != second_diagnostics.get("contextId"):
        raise AssertionError("the two Workflows used different Agent contexts")
    if second_diagnostics.get("providerSessionId") != evidence["binding"]["providerSessionId"]:
        raise AssertionError("activation and durable binding disagree on provider session")

    return {
        "passed": True,
        "passphrase": passphrase,
        "conversationId": conversation_id,
        "firstExecutionId": first["id"],
        "secondExecutionId": second["id"],
        "firstFinalOutput": first.get("finalOutput"),
        "secondFinalOutput": second.get("finalOutput"),
        "secondRawAgentOutput": raw_second_output,
        "firstSessionResumed": first_diagnostics["sessionResumed"],
        "secondSessionResumed": second_diagnostics["sessionResumed"],
        "binding": evidence["binding"],
        "eventCounts": evidence["eventCounts"],
        "secondInputSha256": hashlib.sha256(second_task.encode()).hexdigest(),
        "secondInputContainsPassphrase": False,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent-id", required=True)
    parser.add_argument("--user-id", required=True)
    parser.add_argument("--email", default="session-e2e@example.invalid")
    parser.add_argument("--base-url", default="http://127.0.0.1:3001")
    args = parser.parse_args()
    result = asyncio.run(run(args))
    print(  # noqa: T201 - CLI test evidence is intentionally emitted
        json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True)
    )


if __name__ == "__main__":
    main()
