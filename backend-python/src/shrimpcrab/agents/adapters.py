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


class SessionCapability(StrEnum):
    NONE = "none"
    NATIVE_SESSION = "native_session"
    REMOTE_SESSION = "remote_session"


@dataclass(frozen=True, slots=True)
class ProviderSessionRuntime:
    """Resolved provider session passed to one Agent invocation."""

    context_id: str
    user_id: str
    agent_id: str
    capability: SessionCapability
    state_dir: Path | None = None
    provider_session_id: str | None = None
    external_context_id: str | None = None
    is_new: bool = False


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
    session: ProviderSessionRuntime | None = None,
    limits: InvocationLimits | None = None,
) -> InvocationSpec:
    # Resolve the workspace eagerly so subprocess cwd, the materialized
    # openclaw config, and the generated config's workspace field are all
    # absolute; openclaw resolves relative OPENCLAW_CONFIG_PATH values against
    # its own cwd (the workspace) and silently ignores them otherwise.
    workspace = Path(workspace).resolve()
    executable, argv = _command(platform, workspace, message, provider, session)
    environment = _provider_environment(platform, workspace, provider, session)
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


def session_capability(platform: AgentPlatform) -> SessionCapability:
    if platform in {
        AgentPlatform.CLAUDE_CODE,
        AgentPlatform.CODEX,
        AgentPlatform.HERMES,
        AgentPlatform.OPENCODE,
    }:
        return SessionCapability.NATIVE_SESSION
    if platform in {AgentPlatform.A2A, AgentPlatform.OPENCLAW}:
        return SessionCapability.REMOTE_SESSION
    return SessionCapability.NONE


def _command(
    platform: AgentPlatform,
    workspace: Path,
    message: str,
    provider: ProviderRuntime | None,
    session: ProviderSessionRuntime | None,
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
        if session and session.provider_session_id:
            session_option = "--session-id" if session.is_new else "--resume"
            args.extend([session_option, session.provider_session_id])
        return _executable(platform), args
    if platform is AgentPlatform.CODEX:
        args = ["-y", "@openai/codex", "exec", "--json"]
        if model:
            args.extend(["--model", model])
        if session and not session.is_new and session.provider_session_id:
            args.extend(["resume", session.provider_session_id, message])
        else:
            args.append(message)
        return _executable(platform), args
    if platform is AgentPlatform.OPENCODE:
        if message.startswith("-"):
            # opencode's CLI parses a leading dash as an option and then
            # rejects the run as missing its positional message.
            message = f"\n{message}"
        args = ["run", message, "--format", "json"]
        if session and not session.is_new and session.provider_session_id:
            args.extend(["--session", session.provider_session_id])
        if model:
            args.extend(["-m", f"{_provider_prefix(provider)}/{model}"])
        return _executable(platform), args
    if platform is AgentPlatform.HERMES:
        args = ["chat", "--quiet", "--query", message, "--source", "tool"]
        if session and not session.is_new and session.provider_session_id:
            args.extend(["--resume", session.provider_session_id])
        if model:
            args.extend(["-m", model])
        return _executable(platform), args
    if platform is AgentPlatform.OPENCLAW:
        args = [
            "agent",
            "--session-id",
            (
                session.external_context_id
                if session and session.external_context_id
                else stable_session_id("workflow", "isolated")
            ),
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
    session: ProviderSessionRuntime | None,
) -> dict[str, str]:
    env: dict[str, str] = {}
    if session and session.state_dir:
        state_dir = session.state_dir
        if platform is AgentPlatform.CLAUDE_CODE:
            env["CLAUDE_CONFIG_DIR"] = str(state_dir / "claude")
        elif platform is AgentPlatform.CODEX:
            env["CODEX_HOME"] = str(state_dir / "codex")
        elif platform is AgentPlatform.HERMES:
            env["HERMES_HOME"] = str(state_dir / "hermes")
        elif platform is AgentPlatform.OPENCODE:
            env.update(
                {
                    "XDG_CONFIG_HOME": str(state_dir / "xdg-config"),
                    "XDG_DATA_HOME": str(state_dir / "xdg-data"),
                    "XDG_CACHE_HOME": str(state_dir / "xdg-cache"),
                }
            )
        elif platform is AgentPlatform.OPENCLAW:
            env.update(
                {
                    "OPENCLAW_WORKSPACE_DIR": str(workspace),
                    "OPENCLAW_WORKSPACE": str(workspace),
                    "OPENCLAW_STATE_DIR": str(state_dir / "openclaw"),
                }
            )
    if provider is None:
        return env
    key_names = {
        AgentPlatform.CLAUDE_CODE: "ANTHROPIC_API_KEY",
        AgentPlatform.OPENCLAW: "OPENCLAW_API_KEY",
        AgentPlatform.CODEX: "OPENAI_API_KEY",
        AgentPlatform.HERMES: "HERMES_API_KEY",
        AgentPlatform.OPENCODE: "OPENAI_API_KEY",
        AgentPlatform.COZE: "COZE_API_KEY",
        AgentPlatform.A2A: "A2A_API_KEY",
    }
    env[key_names[platform]] = provider.api_key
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
        base_url = provider.base_url
        if platform is AgentPlatform.CLAUDE_CODE and _is_deepseek_provider(provider):
            base_url = f"{base_url.rstrip('/')}/anthropic"
        env[base_names[platform]] = base_url
    # Provider-specific credential names recognized by external CLIs: hermes
    # resolves the model's provider and requires e.g. DEEPSEEK_API_KEY for a
    # deepseek model even when the platform-default key name is already set.
    if _is_deepseek_provider(provider):
        env["DEEPSEEK_API_KEY"] = provider.api_key
        if platform is AgentPlatform.CLAUDE_CODE:
            # DeepSeek's Anthropic-compatible Claude Code integration uses a
            # bearer token instead of Claude's regular x-api-key credential.
            env["ANTHROPIC_AUTH_TOKEN"] = provider.api_key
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


def _is_deepseek_provider(provider: ProviderRuntime) -> bool:
    endpoint = (provider.base_url or "").lower()
    model = (provider.model or "").lower()
    return "deepseek" in endpoint or "deepseek" in model
