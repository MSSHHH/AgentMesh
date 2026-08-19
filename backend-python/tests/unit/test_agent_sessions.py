"""Capability routing and provider-native Agent session regression tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

import shrimpcrab.agents.a2a_client as a2a_module
import shrimpcrab.agents.backend as backend_module
from shrimpcrab.agents.a2a_client import A2AResponse
from shrimpcrab.agents.adapters import (
    AgentPlatform,
    ProviderRuntime,
    ProviderSessionRuntime,
    SessionCapability,
    build_invocation,
    session_capability,
)
from shrimpcrab.agents.sessions import _scope, is_missing_session_error
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.compiler import NodeInvocation


def _runtime(
    tmp_path: Path,
    *,
    capability: SessionCapability = SessionCapability.NATIVE_SESSION,
    provider_session_id: str | None = "provider-session",
    external_context_id: str | None = None,
    is_new: bool = False,
) -> ProviderSessionRuntime:
    return ProviderSessionRuntime(
        context_id="context-id",
        user_id="owner",
        agent_id="agent",
        capability=capability,
        state_dir=tmp_path / "state",
        provider_session_id=provider_session_id,
        external_context_id=external_context_id,
        is_new=is_new,
    )


@pytest.mark.unit
def test_session_capabilities_are_explicit() -> None:
    for platform in (
        AgentPlatform.CLAUDE_CODE,
        AgentPlatform.CODEX,
        AgentPlatform.OPENCODE,
        AgentPlatform.HERMES,
    ):
        assert session_capability(platform) is SessionCapability.NATIVE_SESSION
    for platform in (AgentPlatform.A2A, AgentPlatform.OPENCLAW):
        assert session_capability(platform) is SessionCapability.REMOTE_SESSION
    assert session_capability(AgentPlatform.COZE) is SessionCapability.NONE


@pytest.mark.unit
def test_session_scope_prefers_conversation_then_execution_node() -> None:
    conversation = _scope(
        {
            "conversationId": "conversation-1",
            "__workflowExecutionId": "execution-1",
            "__projectId": "project-1",
        },
        "researcher",
    )
    assert conversation is not None
    expected = hashlib.sha256(b"conversation-1").hexdigest()
    assert conversation[0] == f"conversation:{expected}"
    assert conversation[1]["project_id"] == "project-1"

    execution = _scope({"__workflowExecutionId": "execution-1"}, "researcher")
    assert execution is not None
    assert execution[0] == "execution:execution-1:node:researcher"
    assert _scope({}, "researcher") is None


@pytest.mark.unit
@pytest.mark.parametrize(
    ("platform", "resume_token"),
    [
        (AgentPlatform.CLAUDE_CODE, "--resume"),
        (AgentPlatform.CODEX, "resume"),
        (AgentPlatform.OPENCODE, "--session"),
        (AgentPlatform.HERMES, "--resume"),
    ],
)
def test_native_cli_invocation_resumes_provider_session(
    platform: AgentPlatform,
    resume_token: str,
    tmp_path: Path,
) -> None:
    invocation = build_invocation(
        platform=platform,
        invocation_id="resume-test",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="continue",
        provider=ProviderRuntime(api_key="secret"),
        session=_runtime(tmp_path),
    )
    assert resume_token in invocation.argv
    assert "provider-session" in invocation.argv
    environment = dict(invocation.environment)
    expected_state_key = {
        AgentPlatform.CLAUDE_CODE: "CLAUDE_CONFIG_DIR",
        AgentPlatform.CODEX: "CODEX_HOME",
        AgentPlatform.OPENCODE: "XDG_DATA_HOME",
        AgentPlatform.HERMES: "HERMES_HOME",
    }[platform]
    assert environment[expected_state_key].startswith(str(tmp_path / "state"))


@pytest.mark.unit
def test_claude_new_session_uses_explicit_session_id(tmp_path: Path) -> None:
    invocation = build_invocation(
        platform=AgentPlatform.CLAUDE_CODE,
        invocation_id="new-test",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="start",
        session=_runtime(tmp_path, is_new=True),
    )
    assert "--session-id" in invocation.argv
    assert "--resume" not in invocation.argv


@pytest.mark.unit
def test_openclaw_uses_bound_remote_context(tmp_path: Path) -> None:
    invocation = build_invocation(
        platform=AgentPlatform.OPENCLAW,
        invocation_id="openclaw-context",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="continue",
        session=_runtime(
            tmp_path,
            capability=SessionCapability.REMOTE_SESSION,
            provider_session_id=None,
            external_context_id="remote-context",
        ),
    )
    index = invocation.argv.index("--session-id")
    assert invocation.argv[index + 1] == "remote-context"


@pytest.mark.unit
def test_provider_session_and_output_are_extracted_from_jsonl() -> None:
    claude = json.dumps({"type": "result", "result": "claude answer", "session_id": "claude-1"})
    assert (
        backend_module._provider_session_id(claude, AgentPlatform.CLAUDE_CODE, fallback=None)
        == "claude-1"
    )
    assert backend_module._agent_output_text(claude, AgentPlatform.CLAUDE_CODE) == "claude answer"

    codex = "\n".join(
        [
            json.dumps({"type": "thread.started", "thread_id": "thread-1"}),
            json.dumps(
                {
                    "type": "item.completed",
                    "item": {"type": "agent_message", "text": "done"},
                }
            ),
        ]
    )
    assert (
        backend_module._provider_session_id(codex, AgentPlatform.CODEX, fallback=None) == "thread-1"
    )
    assert backend_module._agent_output_text(codex, AgentPlatform.CODEX) == "done"

    opencode = json.dumps(
        {
            "type": "text",
            "sessionID": "session-1",
            "part": {"type": "text", "text": "answer"},
        }
    )
    assert (
        backend_module._provider_session_id(opencode, AgentPlatform.OPENCODE, fallback=None)
        == "session-1"
    )
    assert backend_module._agent_output_text(opencode, AgentPlatform.OPENCODE) == "answer"

    hermes = "hermes answer\nsession_id: hermes-1"
    assert (
        backend_module._provider_session_id(hermes, AgentPlatform.HERMES, fallback=None)
        == "hermes-1"
    )
    assert backend_module._agent_output_text(hermes, AgentPlatform.HERMES) == "hermes answer"


@pytest.mark.unit
def test_a2a_context_id_is_sent_and_returned(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict = {}

    def fake_post(url: str, payload: dict, **_: object) -> dict:
        captured.update(payload)
        return {
            "jsonrpc": "2.0",
            "result": {
                "id": "task-1",
                "contextId": "server-context",
                "status": "completed",
                "artifacts": [{"parts": [{"text": "ok"}]}],
            },
        }

    monkeypatch.setattr(a2a_module, "_post_json", fake_post)
    response = a2a_module.send_message(
        "https://agent.example.com/a2a",
        "hello",
        context_id="client-context",
    )
    params = captured["params"]
    assert params["message"]["contextId"] == "client-context"
    assert params["sessionId"] == "client-context"
    assert response.context_id == "server-context"
    assert response.text == "ok"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a2a_missing_context_rotates_once_then_recovers(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[str | None] = []

    def fake_send(*_: object, context_id: str | None = None, **__: object) -> A2AResponse:
        calls.append(context_id)
        if len(calls) == 1:
            return A2AResponse(
                text="context not found",
                task_id="failed-task",
                status="failed",
                context_id=context_id,
            )
        return A2AResponse(
            text="recovered",
            task_id="new-task",
            status="completed",
            context_id=context_id,
        )

    class Sessions:
        async def reset(self, runtime, *, error):
            assert error == "context not found"
            return ProviderSessionRuntime(
                context_id=runtime.context_id,
                user_id=runtime.user_id,
                agent_id=runtime.agent_id,
                capability=runtime.capability,
                state_dir=runtime.state_dir,
                external_context_id="rotated-context",
                is_new=True,
            )

        async def record_success(self, runtime, **kwargs):
            return runtime

    monkeypatch.setattr(backend_module, "send_message", fake_send)
    backend = backend_module.ProcessAgentBackend.__new__(backend_module.ProcessAgentBackend)
    backend._sessions = Sessions()
    invocation = NodeInvocation(
        node_id="remote",
        label="Remote",
        kind="worker",
        role="assistant",
        input_template=None,
        input_value="continue",
        state={},
    )
    result = await backend._invoke_a2a(
        Principal("owner"),
        {"endpoint": "https://agent.example.com/a2a"},
        invocation,
        agent_session=_runtime(
            tmp_path,
            capability=SessionCapability.REMOTE_SESSION,
            provider_session_id=None,
            external_context_id="stale-context",
        ),
    )
    assert result.text == "recovered"
    assert calls == ["stale-context", "rotated-context"]


@pytest.mark.unit
def test_only_explicit_missing_session_errors_trigger_reset() -> None:
    assert is_missing_session_error("session not found")
    assert is_missing_session_error("Unknown context: abc")
    assert not is_missing_session_error("rate limit exceeded")
