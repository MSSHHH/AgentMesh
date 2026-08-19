"""Cloud A2A runtime persists native CLI session identities by contextId."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from scripts import cloud_agent_runtime as runtime


@pytest.mark.unit
def test_codex_cloud_runtime_resumes_thread_for_same_context(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("RUNTIME_SESSION_ROOT", str(tmp_path / "sessions"))
    invocations: list[list[str]] = []

    def fake_run(args: list[str], *_: object, **__: object) -> str:
        invocations.append(args)
        if len(invocations) == 1:
            return "\n".join(
                [
                    json.dumps({"type": "thread.started", "thread_id": "thread-1"}),
                    json.dumps(
                        {
                            "type": "item.completed",
                            "item": {
                                "type": "agent_message",
                                "text": "first",
                            },
                        }
                    ),
                ]
            )
        return json.dumps(
            {
                "type": "item.completed",
                "item": {"type": "agent_message", "text": "second"},
            }
        )

    monkeypatch.setattr(runtime, "_run", fake_run)
    config = runtime.PlatformConfig(
        platform="codex",
        api_key="secret",
        base_url="",
        model="",
    )
    first = runtime.invoke_platform(config, "one", context_id="context-1")
    second = runtime.invoke_platform(config, "two", context_id="context-1")

    assert first.text == "first"
    assert second.text == "second"
    assert "resume" not in invocations[0]
    resume_index = invocations[1].index("resume")
    assert invocations[1][resume_index + 1] == "thread-1"
    assert invocations[1][resume_index + 2] == "two"


@pytest.mark.unit
def test_cloud_context_path_is_hash_isolated(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("RUNTIME_SESSION_ROOT", str(tmp_path / "sessions"))
    directory = runtime._session_directory("claude-code", "../../escape")
    assert directory.is_relative_to((tmp_path / "sessions").resolve())
    assert "escape" not in directory.parts
