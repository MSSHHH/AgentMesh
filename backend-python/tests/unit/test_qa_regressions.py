"""Regression tests for bugs found by /qa on 2026-08-01.

Report: .gstack/qa-reports/qa-report-localhost-2026-08-01.md
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.exc import IntegrityError

from shrimpcrab.workflow.adapters.google_adk import GoogleAdkRuntimeAdapter
from shrimpcrab.workflow.compiler import NodeInvocation, WorkflowCompiler
from shrimpcrab.workflow.results import NodeMetrics, NodeResultEnvelope
from shrimpcrab.api.errors import install_error_handlers
from shrimpcrab.api.architecture_routes import (
    TeamMemberInput,
    TeamRequest,
    TeamUpdateRequest,
)
from shrimpcrab.api.project_routes import _build_project_file_tree
from shrimpcrab.api.social_routes import (
    CreateCommentRequest,
    CreatePostRequest,
)


class _FakeEntry:
    def __init__(self, path: str, size: int = 0) -> None:
        self.path = path
        self.size = size


def test_project_file_tree_returns_root_with_nested_children() -> None:
    entries = [
        _FakeEntry("docs/design.md", 12),
        _FakeEntry("docs/notes.md", 3),
        _FakeEntry("README.md", 7),
    ]
    tree = _build_project_file_tree(entries, project_id="p1")

    assert tree["projectId"] == "p1"
    assert tree["totalEntries"] == 3
    root = tree["root"]
    assert root["name"] == ""
    assert root["isDirectory"] is True
    children = {node["name"]: node for node in root["children"]}
    assert set(children) == {"docs", "README.md"}
    assert children["README.md"]["isDirectory"] is False
    assert children["README.md"]["size"] == 7
    docs = children["docs"]
    doc_files = {node["name"]: node for node in docs["children"]}
    assert set(doc_files) == {"design.md", "notes.md"}


def test_project_file_tree_ignores_runtime_directories() -> None:
    entries = [
        _FakeEntry("node_modules/pkg/index.js"),
        _FakeEntry(".openclaw/state.json"),
        _FakeEntry(".git/config"),
        _FakeEntry("src/main.ts"),
    ]
    tree = _build_project_file_tree(entries, project_id="p1")
    root_children = {
        node["name"] for node in tree["root"]["children"]
    }
    assert root_children == {"src"}


def test_project_file_tree_subtree_prefix() -> None:
    entries = [
        _FakeEntry("docs/design.md"),
        _FakeEntry("docs/deep/plan.md"),
        _FakeEntry("src/main.ts"),
    ]
    tree = _build_project_file_tree(entries, project_id="p1", prefix="docs")
    assert tree["totalEntries"] == 2
    assert tree["root"]["name"] == "docs"
    names = {node["name"] for node in tree["root"]["children"]}
    assert names == {"design.md", "deep"}


def test_social_post_and_comment_default_to_user_author() -> None:
    # Regression: default author_type was "agent" while author_id falls back to
    # the authenticated user, which made every default post 403 "冒用身份".
    assert CreatePostRequest(content="x", author_id=None).author_type == "user"
    assert CreateCommentRequest(content="x", author_id=None).author_type == "user"


def test_integrity_error_maps_to_409_conflict() -> None:
    app = FastAPI()
    install_error_handlers(app)

    @app.get("/boom")
    async def boom() -> None:
        raise IntegrityError("insert", {}, Exception("duplicate"))

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/boom")
    assert response.status_code == 409
    assert response.json()["code"] == "conflict"


def test_team_requests_tolerate_client_identity_fields() -> None:
    # Regression: the Next.js client sends the full Architecture object
    # (id/createdAt/updatedAt) when creating or saving a team; the strict
    # ApiModel rejected them with 422 "Extra inputs are not permitted".
    payload = {
        "id": "arch-123",
        "userId": "user-1",
        "createdAt": "2026-08-01T03:55:00Z",
        "updatedAt": "2026-08-01T03:55:00Z",
        "status": "idle",
        "runCount": 0,
        "name": "QA 团队",
        "workflowDsl": {
            "schemaVersion": "1.0",
            "name": "QA 团队",
            "entryNodeId": "start",
            "nodes": [],
            "edges": [],
            "execution": {"mode": "dag", "maxConcurrency": 1, "timeoutSec": 60},
        },
    }
    created = TeamRequest.model_validate(payload)
    assert created.name == "QA 团队"
    updated = TeamUpdateRequest.model_validate(payload)
    assert updated.name == "QA 团队"


def test_team_member_input_tolerates_client_row_id() -> None:
    # Regression: saving an architecture with members sent the member row
    # `id` back to the API; strict validation rejected it with 422.
    member = TeamMemberInput.model_validate(
        {
            "id": "468fed6c6f2647a684cf9934d103a687",
            "agentId": "d38edc58d7c9444387438d3e612701b6",
            "role": "orchestrator",
            "sortOrder": 0,
        }
    )
    assert member.agent_id == "d38edc58d7c9444387438d3e612701b6"
    assert member.role == "orchestrator"


def test_team_update_accepts_full_architecture_object() -> None:
    # Regression: the Next.js detail page spreads the whole GET response
    # (id/userId/status/runCount/members...) into the PATCH body.
    payload = {
        "id": "84d5399757144ad98839e19c2e872489",
        "userId": "bc9056548ac64f0bbb308cc5f66dae36",
        "createdAt": "2026-08-01T00:00:00Z",
        "updatedAt": "2026-08-01T00:00:00Z",
        "status": "idle",
        "runCount": 0,
        "name": "Superpowers 软件开发团队",
        "description": "产品、开发和测试组成的软件交付团队",
        "orchestratorAgentId": None,
        "manifest": {"templateId": "tpl-superpowers-dev-3mix"},
        "members": [
            {
                "id": "468fed6c6f2647a684cf9934d103a687",
                "agentId": "d38edc58d7c9444387438d3e612701b6",
                "role": "orchestrator",
                "sortOrder": 0,
            },
            {
                "id": "ab89e921adf747668741d5a91af6565d",
                "agentId": "ad6f4a0e5f4e4c489b5b9a441276f513",
                "role": "member",
                "sortOrder": 1,
            },
        ],
        "agents": [],
        "nodes": [],
        "edges": [],
        "workflowDsl": None,
    }
    updated = TeamUpdateRequest.model_validate(payload)
    assert updated.members is not None
    assert len(updated.members) == 2
    assert updated.members[0].id == "468fed6c6f2647a684cf9934d103a687"


class _RecordingExecutor:
    def __init__(self) -> None:
        self.invocations: list[NodeInvocation] = []

    async def execute(self, invocation: NodeInvocation) -> NodeResultEnvelope:
        self.invocations.append(invocation)
        return NodeResultEnvelope(
            text="ok",
            artifact_references=[],
            metrics=NodeMetrics(duration_ms=1),
        )


@pytest.mark.asyncio
async def test_workflow_task_reaches_first_agent_node() -> None:
    # Regression: the entry node returned the adapter's Content object and
    # ADK 2.5 did not propagate it downstream (the first agent received None,
    # so agents answered with a bootstrap greeting instead of the task).
    dsl = {
        "schemaVersion": "1.0",
        "name": "task-delivery",
        "description": "",
        "entryNodeId": "start",
        "nodes": [
            {"id": "start", "type": "start", "label": "开始"},
            {
                "id": "agent1",
                "type": "agent",
                "label": "写手",
                "agentInstanceId": "a1",
                "inputTemplate": "协作身份：执行者\n\n{{upstream_outputs}}",
            },
            {"id": "end", "type": "end", "label": "结束"},
        ],
        "edges": [
            {"id": "e1", "from": "start", "to": "agent1"},
            {"id": "e2", "from": "agent1", "to": "end"},
        ],
        "execution": {"mode": "dag", "maxConcurrency": 1, "timeoutSec": 60},
    }
    executor = _RecordingExecutor()
    compiler = WorkflowCompiler(executor)
    adapter = GoogleAdkRuntimeAdapter()
    workflow = adapter.compile(compiler.compile(compiler.parse(dsl)))
    async for _ in (
        adapter.run(
            workflow,
            user_id="owner",
            session_id="task-delivery",
            input_value="帮我实现一个图书管理系统",
        )
    ):
        pass
    assert executor.invocations
    assert executor.invocations[0].input_value == "帮我实现一个图书管理系统"


@pytest.mark.contract
def test_agent_input_template_renders_collaboration_identity() -> None:
    from shrimpcrab.workflow.service import _build_agent_input

    rendered = _build_agent_input(
        "上游输出的真实内容",
        "协作身份：执行者\n期望输入：任务\n期望输出：结果\n\n{{upstream_outputs}}",
    )
    assert rendered["text"].startswith("协作身份：执行者")
    assert "期望输入：任务" in rendered["text"]
    assert "期望输出：结果" in rendered["text"]
    # {{upstream_outputs}} is replaced with the real upstream text.
    assert "上游输出的真实内容" in rendered["text"]
    assert "{{upstream_outputs}}" not in rendered["text"]
    assert "【执行要求】" in rendered["text"]

    # Without a template, the raw text is preserved.
    plain = _build_agent_input("普通任务文本", None)
    assert plain["text"].startswith("普通任务文本")
