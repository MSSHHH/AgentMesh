"""Exercise tenant isolation across the live control-plane resource families."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any, cast

import httpx


def _register(client: httpx.Client, label: str) -> tuple[str, dict[str, Any]]:
    suffix = time.time_ns()
    response = client.post(
        "/auth/register",
        json={
            "email": f"authz-{label}-{suffix}@example.test",
            "username": f"authz-{label}-{suffix}",
            "password": "Authorization-Pass-123!",
        },
    )
    response.raise_for_status()
    payload = response.json()
    return str(payload["accessToken"]), payload["user"]


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _post(
    client: httpx.Client,
    path: str,
    token: str,
    body: dict[str, Any],
) -> dict[str, Any]:
    response = client.post(path, headers=_headers(token), json=body)
    response.raise_for_status()
    return cast(dict[str, Any], response.json())


def _case(
    client: httpx.Client,
    *,
    family: str,
    path: str,
    owner_token: str,
    outsider_token: str,
) -> dict[str, Any]:
    owner = client.get(path, headers=_headers(owner_token))
    outsider = client.get(path, headers=_headers(outsider_token))
    return {
        "family": family,
        "method": "GET",
        "pathTemplate": path,
        "ownerStatus": owner.status_code,
        "outsiderStatus": outsider.status_code,
        "identifierLeaked": any(
            marker in outsider.text for marker in path.split("/") if len(marker) >= 16
        ),
        "passed": owner.status_code < 400
        and outsider.status_code in {403, 404}
        and not any(marker in outsider.text for marker in path.split("/") if len(marker) >= 16),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:3002")
    parser.add_argument(
        "--report",
        type=Path,
        default=Path("../migration/python-adk2/evidence/authorization-matrix.json"),
    )
    args = parser.parse_args()
    with httpx.Client(base_url=args.base_url, timeout=15) as client:
        owner_token, owner = _register(client, "owner")
        outsider_token, _ = _register(client, "outsider")
        agent = _post(
            client,
            "/api/agents",
            owner_token,
            {
                "name": "Authorization Matrix Agent",
                "manifest": {"entrypoint": {"type": "codex"}},
            },
        )["agent"]
        provider = _post(
            client,
            "/api/providers",
            owner_token,
            {
                "name": "Authorization Matrix Provider",
                "type": "codex",
                "apiKey": "matrix-secret-must-never-leak",
                "models": ["fixture-model"],
            },
        )["provider"]
        project = _post(
            client,
            "/api/projects",
            owner_token,
            {"name": "Authorization Matrix Project", "agentIds": [agent["id"]]},
        )["project"]
        architecture = _post(
            client,
            "/api/architectures",
            owner_token,
            {
                "name": "Authorization Matrix Team",
                "orchestratorAgentId": agent["id"],
                "members": [{"agentId": agent["id"], "role": "orchestrator"}],
            },
        )["architecture"]
        conversation = _post(
            client,
            "/api/conversations",
            owner_token,
            {
                "agentInstanceId": agent["id"],
                "projectId": project["id"],
                "title": "Authorization Matrix Conversation",
            },
        )["conversation"]
        generated = _post(
            client,
            "/api/workflows/generate-dsl",
            owner_token,
            {
                "prompt": "run one owned agent",
                "availableAgents": [{"id": agent["id"], "name": agent["name"]}],
            },
        )["workflowDsl"]
        execution = _post(
            client,
            "/api/workflows/execute",
            owner_token,
            {
                "workflowDsl": generated,
                "task": "authorization matrix",
                "projectId": project["id"],
                "dryRun": True,
            },
        )["execution"]
        _post(
            client,
            "/api/agents/tea-party/sessions/authorization-matrix/messages",
            owner_token,
            {
                "sessionName": "Authorization Matrix Tea Party",
                "userMessage": {
                    "id": "matrix-user-message",
                    "senderId": owner["id"],
                    "senderName": "owner",
                    "content": "start",
                },
                "members": [{"id": agent["id"], "name": agent["name"]}],
            },
        )
        _post(
            client,
            f"/api/integrations/feishu/config/team/{architecture['id']}",
            owner_token,
            {
                "appId": "authorization-matrix-app",
                "appSecret": "authorization-matrix-secret",
            },
        )

        cases = [
            _case(
                client,
                family="agent",
                path=f"/api/agents/{agent['id']}",
                owner_token=owner_token,
                outsider_token=outsider_token,
            ),
            _case(
                client,
                family="provider",
                path=f"/api/providers/{provider['id']}",
                owner_token=owner_token,
                outsider_token=outsider_token,
            ),
            _case(
                client,
                family="project",
                path=f"/api/projects/{project['id']}",
                owner_token=owner_token,
                outsider_token=outsider_token,
            ),
            _case(
                client,
                family="project-snapshot",
                path=f"/api/projects/{project['id']}/files",
                owner_token=owner_token,
                outsider_token=outsider_token,
            ),
            _case(
                client,
                family="architecture",
                path=f"/api/architectures/{architecture['id']}",
                owner_token=owner_token,
                outsider_token=outsider_token,
            ),
            _case(
                client,
                family="conversation-messages",
                path=f"/api/conversations/{conversation['id']}/messages",
                owner_token=owner_token,
                outsider_token=outsider_token,
            ),
            _case(
                client,
                family="workflow-execution",
                path=f"/api/workflows/executions/{execution['id']}",
                owner_token=owner_token,
                outsider_token=outsider_token,
            ),
            _case(
                client,
                family="integration",
                path=f"/api/integrations/feishu/config/team/{architecture['id']}",
                owner_token=owner_token,
                outsider_token=outsider_token,
            ),
        ]
        tea_path = "/api/agents/tea-party/sessions/authorization-matrix"
        owner_tea = client.get(tea_path, headers=_headers(owner_token))
        outsider_tea = client.get(tea_path, headers=_headers(outsider_token))
        owner_tea_body = owner_tea.json()
        outsider_tea_body = outsider_tea.json()
        cases.append(
            {
                "family": "tea-party",
                "method": "GET",
                "pathTemplate": tea_path,
                "ownerStatus": owner_tea.status_code,
                "outsiderStatus": outsider_tea.status_code,
                "identifierLeaked": bool(outsider_tea_body.get("messages")),
                "passed": owner_tea.status_code == 200
                and bool(owner_tea_body.get("messages"))
                and outsider_tea.status_code == 200
                and not outsider_tea_body.get("messages")
                and not outsider_tea_body.get("members"),
            }
        )
    passed = sum(bool(item["passed"]) for item in cases)
    report = {
        "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "summary": {"families": len(cases), "passed": passed, "failed": len(cases) - passed},
        "supplementalAutomatedCoverage": [
            "TenantRepository ownership mutation and deletion",
            "background job lease ownership and stale-owner fencing",
            "ArtifactStore, snapshot, and object identity tenant boundaries",
            "Project Memory search, job, review, evidence, and deletion tenant isolation",
            "WebSocket subscription authorization and malformed-token process safety",
        ],
        "cases": cases,
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    sys.stdout.write(json.dumps(report["summary"], indent=2) + "\n")
    return 0 if passed == len(cases) else 1


if __name__ == "__main__":
    raise SystemExit(main())
