"""Common Agent harness compatibility and platform invocation tests."""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import pytest

import shrimpcrab.agents.backend as backend_module
from shrimpcrab.agents.adapters import (
    AgentPlatform,
    ProviderRuntime,
    build_invocation,
    health_invocation,
    stable_session_id,
)
from shrimpcrab.agents.harness import (
    AgentProcessHarness,
    InvocationExitClass,
    InvocationLimits,
    InvocationSpec,
    InvocationValidationError,
    StreamChunk,
    _windows_force_kill_argv,
)
from shrimpcrab.agents.materialization import materialize_openclaw_config
from shrimpcrab.principal import Principal
from shrimpcrab.storage.local import LocalStore

FIXTURE = Path(__file__).parents[1] / "fixtures" / "fake_agent.py"


def _spec(
    workspace: Path,
    *args: str,
    environment: dict[str, str] | None = None,
    redactions: tuple[str, ...] = (),
    limits: InvocationLimits | None = None,
) -> InvocationSpec:
    env = environment or {}
    return InvocationSpec(
        invocation_id="fixture-invocation",
        executable=sys.executable,
        argv=(str(FIXTURE), *args),
        cwd=workspace,
        authorized_cwd_root=workspace,
        environment=env,
        allowed_environment_keys=frozenset(env),
        redaction_values=redactions,
        limits=limits or InvocationLimits(timeout_seconds=3),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_harness_streams_in_order_and_redacts_split_secrets(tmp_path: Path) -> None:
    chunks: list[StreamChunk] = []

    async def collect(chunk: StreamChunk) -> None:
        chunks.append(chunk)

    result = await AgentProcessHarness().invoke(
        Principal("owner"),
        _spec(
            tmp_path,
            "stream",
            environment={"FIXTURE_SECRET": "super-secret"},
            redactions=("super-secret",),
        ),
        stream_sink=collect,
    )
    assert result.classification is InvocationExitClass.SUCCEEDED
    assert "super-secret" not in result.stdout
    assert "[redacted]" in result.stdout
    assert "super-secret" not in "".join(chunk.text for chunk in chunks)
    assert [chunk.sequence for chunk in chunks] == list(range(1, len(chunks) + 1))


@pytest.mark.unit
@pytest.mark.asyncio
async def test_harness_classifies_failure_and_externalizes_large_output(
    tmp_path: Path,
) -> None:
    principal = Principal("owner")
    failed = await AgentProcessHarness().invoke(
        principal,
        _spec(tmp_path, "failure"),
    )
    assert failed.classification is InvocationExitClass.FAILED
    assert failed.exit_code == 7

    store = LocalStore(tmp_path / "objects")
    large = await AgentProcessHarness(artifact_store=store).invoke(
        principal,
        _spec(
            tmp_path,
            "large",
            "5000",
            limits=InvocationLimits(
                timeout_seconds=3,
                max_inline_output_bytes=1024,
            ),
        ),
    )
    assert large.classification is InvocationExitClass.SUCCEEDED
    assert large.output_artifact is not None
    assert large.output_artifact.size > 5000
    assert len(large.stdout.encode()) <= 512


@pytest.mark.unit
@pytest.mark.asyncio
async def test_harness_timeout_and_cancellation_terminate_process_group(
    tmp_path: Path,
) -> None:
    timed_out = await AgentProcessHarness().invoke(
        Principal("owner"),
        _spec(
            tmp_path,
            "hang",
            "--descendant",
            limits=InvocationLimits(
                timeout_seconds=0.15,
                terminate_grace_seconds=0.2,
            ),
        ),
    )
    assert timed_out.classification is InvocationExitClass.TIMED_OUT
    assert not timed_out.orphaned

    cancellation = asyncio.Event()
    task = asyncio.create_task(
        AgentProcessHarness().invoke(
            Principal("owner"),
            _spec(tmp_path, "hang"),
            cancellation=cancellation,
        )
    )
    await asyncio.sleep(0.05)
    cancellation.set()
    cancelled = await task
    assert cancelled.classification is InvocationExitClass.CANCELLED


@pytest.mark.unit
def test_invocation_rejects_workspace_and_environment_escalation(tmp_path: Path) -> None:
    outside = tmp_path.parent
    with pytest.raises(InvocationValidationError, match="outside"):
        InvocationSpec(
            invocation_id="bad-cwd",
            executable=sys.executable,
            argv=(),
            cwd=outside,
            authorized_cwd_root=tmp_path,
        ).validate()
    with pytest.raises(InvocationValidationError, match="non-allowlisted"):
        InvocationSpec(
            invocation_id="bad-env",
            executable=sys.executable,
            argv=(),
            cwd=tmp_path,
            authorized_cwd_root=tmp_path,
            environment={"SECRET": "value"},
        ).validate()


@pytest.mark.unit
@pytest.mark.parametrize("platform", list(AgentPlatform))
def test_every_agent_adapter_passes_common_invocation_contract(
    platform: AgentPlatform,
    tmp_path: Path,
) -> None:
    invocation = build_invocation(
        platform=platform,
        invocation_id=f"fixture-{platform}",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="build safely",
        provider=ProviderRuntime(
            api_key="fixture-secret",
            base_url="https://provider.example.com",
            model="fixture-model",
        ),
    )
    invocation.validate()
    assert invocation.argv
    assert "fixture-secret" not in invocation.argv
    assert invocation.redaction_values == ("fixture-secret",)
    command, args, timeout = health_invocation(platform)
    assert command
    assert args
    assert timeout >= 5


@pytest.mark.unit
def test_deepseek_provider_exports_provider_specific_key_env(tmp_path: Path) -> None:
    # Regression: hermes resolves the model's provider and requires
    # DEEPSEEK_API_KEY for a deepseek endpoint even when the platform-default
    # key name (HERMES_API_KEY) is already set.
    invocation = build_invocation(
        platform=AgentPlatform.HERMES,
        invocation_id="deepseek-fixture",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="use deepseek",
        provider=ProviderRuntime(
            api_key="deepseek-secret",
            base_url="https://api.deepseek.com",
            model="deepseek-v4-pro",
        ),
    )
    env = dict(invocation.environment)
    assert env["DEEPSEEK_API_KEY"] == "deepseek-secret"
    assert env["HERMES_API_KEY"] == "deepseek-secret"


@pytest.mark.unit
def test_claude_code_uses_deepseek_anthropic_endpoint_and_auth_token(
    tmp_path: Path,
) -> None:
    invocation = build_invocation(
        platform=AgentPlatform.CLAUDE_CODE,
        invocation_id="claude-deepseek-fixture",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="use deepseek",
        provider=ProviderRuntime(
            api_key="deepseek-secret",
            base_url="https://api.deepseek.com/",
            model="deepseek-v4-flash",
        ),
    )
    env = dict(invocation.environment)
    assert env["ANTHROPIC_BASE_URL"] == "https://api.deepseek.com/anthropic"
    assert env["ANTHROPIC_AUTH_TOKEN"] == "deepseek-secret"
    assert env["ANTHROPIC_API_KEY"] == "deepseek-secret"


@pytest.mark.unit
def test_opencode_uses_provider_prefixed_model_for_deepseek(tmp_path: Path) -> None:
    invocation = build_invocation(
        platform=AgentPlatform.OPENCODE,
        invocation_id="oc-deepseek",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="use deepseek",
        provider=ProviderRuntime(
            api_key="deepseek-secret",
            base_url="https://api.deepseek.com",
            model="deepseek-v4-pro",
        ),
    )
    assert "-m" in invocation.argv
    assert "deepseek/deepseek-v4-pro" in invocation.argv
    assert "openai/deepseek-v4-pro" not in invocation.argv


@pytest.mark.unit
def test_opencode_message_leading_dash_is_escaped(tmp_path: Path) -> None:
    # Regression: upstream workflow output may begin with "---", which the
    # opencode CLI parsed as an option, dropping the positional message.
    invocation = build_invocation(
        platform=AgentPlatform.OPENCODE,
        invocation_id="oc-dash",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="---\n图书管理系统已完成",
        provider=ProviderRuntime(
            api_key="deepseek-secret",
            base_url="https://api.deepseek.com",
            model="deepseek-v4-pro",
        ),
    )
    message_arg = invocation.argv[1]
    assert message_arg.startswith("\n---")
    assert "图书管理系统已完成" in message_arg


@pytest.mark.unit
def test_openclaw_runs_local_with_materialized_proxy_config(tmp_path: Path) -> None:
    invocation = build_invocation(
        platform=AgentPlatform.OPENCLAW,
        invocation_id="oc-local",
        workspace=tmp_path,
        authorized_workspace_root=tmp_path,
        message="use deepseek",
        provider=ProviderRuntime(
            api_key="deepseek-secret",
            base_url="https://api.deepseek.com",
            model="deepseek-v4-pro",
        ),
    )
    assert "--local" in invocation.argv
    assert "--json" in invocation.argv
    assert "openclaw_proxy/deepseek-v4-pro" in invocation.argv
    env = dict(invocation.environment)
    assert "OPENCLAW_CONFIG_PATH" in env
    config_path = Path(env["OPENCLAW_CONFIG_PATH"])
    assert config_path.exists()
    # Regression: relative workspace/config paths break openclaw --local
    # because the CLI resolves them against its own cwd (the workspace).
    assert invocation.cwd.is_absolute()
    assert config_path.is_absolute()
    assert "OPENAI_API_KEY" in env
    assert env["OPENAI_API_KEY"] == "deepseek-secret"


@pytest.mark.unit
def test_openclaw_session_identity_is_stable_and_platform_independent() -> None:
    assert stable_session_id("agent", "session") == stable_session_id("agent", "session")
    assert stable_session_id("agent", "session").startswith("agent-")
    assert os.sep not in stable_session_id("agent", "session")
    assert _windows_force_kill_argv(42) == (
        "taskkill",
        "/PID",
        "42",
        "/T",
        "/F",
    )


@pytest.mark.unit
def test_openclaw_config_is_versioned_and_keeps_secret_out_of_disk(
    tmp_path: Path,
) -> None:
    config = materialize_openclaw_config(
        workspace=tmp_path,
        invocation_id="fixture-invocation",
        provider=ProviderRuntime(
            api_key="must-not-be-written",
            base_url="https://provider.example.com",
            model="fixture-model",
        ),
    )
    assert config == tmp_path / ".openclaw" / "generated" / "fixture-invocation.json"
    content = config.read_text(encoding="utf-8")
    assert "must-not-be-written" not in content
    assert '"source": "env"' in content


def test_chat_url_normalizes_openai_compatible_endpoints() -> None:
    assert (
        backend_module._chat_url("https://api.deepseek.com")
        == "https://api.deepseek.com/chat/completions"
    )
    assert (
        backend_module._chat_url("https://api.openai.com/v1")
        == "https://api.openai.com/v1/chat/completions"
    )
    assert (
        backend_module._chat_url("https://x.example/v1/chat/completions")
        == "https://x.example/v1/chat/completions"
    )
    assert backend_module._chat_url("") == ""


@pytest.mark.asyncio
async def test_chat_completion_returns_content(monkeypatch) -> None:
    class FakeResponse:
        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return {"choices": [{"message": {"content": "整理后的结果"}}]}

    class FakeClient:
        def __init__(self, *args, **kwargs) -> None:
            self._request = None

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args) -> None:
            return None

        async def post(self, url, **kwargs) -> FakeResponse:
            self._request = (url, kwargs)
            return FakeResponse()

    class FakeAsyncClient:
        def __init__(self, *args, **kwargs) -> None:
            self.client = FakeClient()

        async def __aenter__(self):
            return self.client

        async def __aexit__(self, *args) -> None:
            return None

    monkeypatch.setattr(backend_module.httpx, "AsyncClient", FakeAsyncClient)
    text = await backend_module._chat_completion(
        base_url="https://api.deepseek.com",
        api_key="sk-test",
        model="deepseek-chat",
        messages=[{"role": "user", "content": "hi"}],
    )
    assert text == "整理后的结果"
