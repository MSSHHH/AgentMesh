"""Legacy-compatible CLI invocation builders behind one harness contract."""

from __future__ import annotations

import hashlib
import os
import sys
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from shrimpcrab.agents.harness import InvocationLimits, InvocationSpec


class AgentPlatform(StrEnum):
    CLAUDE_CODE = "claude-code"
    OPENCLAW = "openclaw"
    CODEX = "codex"
    HERMES = "hermes"
    OPENCODE = "opencode"
    COZE = "coze"
    A2A = "a2a"


@dataclass(frozen=True, slots=True)
class ProviderRuntime:
    api_key: str
    base_url: str | None = None
    model: str | None = None
    state_dir: Path | None = None


def build_invocation(
    *,
    platform: AgentPlatform,
    invocation_id: str,
    workspace: Path,
    authorized_workspace_root: Path,
    message: str,
    provider: ProviderRuntime | None = None,
    limits: InvocationLimits | None = None,
) -> InvocationSpec:
    # Resolve the workspace eagerly so subprocess cwd, the materialized
    # openclaw config, and the generated config's workspace field are all
    # absolute; openclaw resolves relative OPENCLAW_CONFIG_PATH values against
    # its own cwd (the workspace) and silently ignores them otherwise.
    workspace = Path(workspace).resolve()
    executable, argv = _command(platform, workspace, message, provider)
    environment = _provider_environment(platform, workspace, provider)
    if platform is AgentPlatform.OPENCLAW and provider is not None:
        # The openclaw embedded agent (--local) resolves custom models through
        # a merged config file; materialize one from the configured provider.
        from shrimpcrab.agents.materialization import materialize_openclaw_config  # noqa: PLC0415

        config_path = materialize_openclaw_config(
            workspace=workspace,
            invocation_id=invocation_id,
            provider=provider,
        )
        environment["OPENCLAW_CONFIG_PATH"] = str(config_path)
    return InvocationSpec(
        invocation_id=invocation_id,
        executable=executable,
        argv=tuple(argv),
        cwd=workspace,
        authorized_cwd_root=authorized_workspace_root,
        environment=environment,
        allowed_environment_keys=frozenset(environment),
        redaction_values=(provider.api_key,) if provider and provider.api_key else (),
        limits=limits or InvocationLimits(),
    )


def health_invocation(platform: AgentPlatform) -> tuple[str, tuple[str, ...], float]:
    executable = _executable(platform)
    args = ("version", "--help") if platform is AgentPlatform.HERMES else ("--version",)
    timeout = 30.0 if platform is AgentPlatform.HERMES else 5.0
    return executable, args, timeout


def stable_session_id(agent_id: str, session_id: str) -> str:
    digest = hashlib.sha256(f"{agent_id}:{session_id}".encode()).hexdigest()[:32]
    return f"agent-{digest}"


def _command(
    platform: AgentPlatform,
    workspace: Path,
    message: str,
    provider: ProviderRuntime | None,
) -> tuple[str, list[str]]:
    model = provider.model if provider else None
    if platform is AgentPlatform.CLAUDE_CODE:
        args = [
            "-p",
            message,
            f"--add-dir={workspace}",
            "--output-format=json",
            "--no-chrome",
        ]
        if model:
            args.extend(["--model", model])
        return _executable(platform), args
    if platform is AgentPlatform.CODEX:
        args = ["-y", "@openai/codex", "--print"]
        if model:
            args.extend(["--model", model])
        args.append(message)
        return _executable(platform), args
    if platform is AgentPlatform.OPENCODE:
        if message.startswith("-"):
            # opencode's CLI parses a leading dash as an option and then
            # rejects the run as missing its positional message.
            message = f"\n{message}"
        args = ["run", message]
        if model:
            args.extend(["-m", f"{_provider_prefix(provider)}/{model}"])
        return _executable(platform), args
    if platform is AgentPlatform.HERMES:
        args = ["-z", message]
        if model:
            args.extend(["-m", model])
        return _executable(platform), args
    if platform is AgentPlatform.OPENCLAW:
        args = [
            "agent",
            "--session-id",
            stable_session_id("workflow", "default"),
        ]
        if provider is not None:
            # Emit machine-readable JSON so diagnostics (tool policy, transport
            # logs) stay out of the node result text.
            args.append("--json")
        if model:
            args.extend(["--model", f"openclaw_proxy/{model}"])
        args.extend(["--message", message])
        if provider is not None:
            args.append("--local")
        return _executable(platform), args
    return _executable(platform), [
        "-m",
        "shrimpcrab.agents.coze_bridge",
        "--message",
        message,
    ]


def _executable(platform: AgentPlatform) -> str:
    commands = {
        AgentPlatform.CLAUDE_CODE: "claude.exe" if os.name == "nt" else "claude",
        AgentPlatform.OPENCLAW: "openclaw.cmd" if os.name == "nt" else "openclaw",
        AgentPlatform.CODEX: "npx.cmd" if os.name == "nt" else "npx",
        AgentPlatform.HERMES: "hermes.cmd" if os.name == "nt" else "hermes",
        AgentPlatform.OPENCODE: "opencode.cmd" if os.name == "nt" else "opencode",
        AgentPlatform.COZE: sys.executable,
        AgentPlatform.A2A: sys.executable,
    }
    return commands[platform]


def _provider_environment(
    platform: AgentPlatform,
    workspace: Path,
    provider: ProviderRuntime | None,
) -> dict[str, str]:
    if provider is None:
        return {}
    key_names = {
        AgentPlatform.CLAUDE_CODE: "ANTHROPIC_API_KEY",
        AgentPlatform.OPENCLAW: "OPENCLAW_API_KEY",
        AgentPlatform.CODEX: "OPENAI_API_KEY",
        AgentPlatform.HERMES: "HERMES_API_KEY",
        AgentPlatform.OPENCODE: "OPENAI_API_KEY",
        AgentPlatform.COZE: "COZE_API_KEY",
        AgentPlatform.A2A: "A2A_API_KEY",
    }
    env = {key_names[platform]: provider.api_key}
    if provider.base_url:
        base_names = {
            AgentPlatform.CLAUDE_CODE: "ANTHROPIC_BASE_URL",
            AgentPlatform.OPENCLAW: "OPENCLAW_BASE_URL",
            AgentPlatform.CODEX: "OPENAI_BASE_URL",
            AgentPlatform.HERMES: "OPENAI_BASE_URL",
            AgentPlatform.OPENCODE: "OPENAI_BASE_URL",
            AgentPlatform.COZE: "COZE_BASE_URL",
            AgentPlatform.A2A: "A2A_BASE_URL",
        }
        env[base_names[platform]] = provider.base_url
    # Provider-specific credential names recognized by external CLIs: hermes
    # resolves the model's provider and requires e.g. DEEPSEEK_API_KEY for a
    # deepseek model even when the platform-default key name is already set.
    endpoint = (provider.base_url or "").lower()
    model = (provider.model or "").lower()
    if "deepseek" in endpoint or "deepseek" in model:
        env["DEEPSEEK_API_KEY"] = provider.api_key
    if platform is AgentPlatform.OPENCLAW:
        # The materialized openclaw_proxy provider reads its key from
        # OPENAI_API_KEY even when pointed at an OpenAI-compatible relay.
        env["OPENAI_API_KEY"] = provider.api_key
        state_dir = provider.state_dir or workspace / ".openclaw"
        env.update(
            {
                "OPENCLAW_WORKSPACE_DIR": str(workspace),
                "OPENCLAW_WORKSPACE": str(workspace),
                "OPENCLAW_STATE_DIR": str(state_dir),
                "OPENCLAW_CONFIG_PATH": str(state_dir / "openclaw.json"),
            }
        )
    return env


def _provider_prefix(provider: ProviderRuntime | None) -> str:
    endpoint = (provider.base_url or "").lower() if provider else ""
    model = (provider.model or "").lower() if provider else ""
    if "deepseek" in endpoint or "deepseek" in model:
        return "deepseek"
    return "openai"
