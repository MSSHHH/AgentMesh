"""Cloud Agent Runtime: server-side CLI agents exposed over A2A.

One process hosts multiple agent platforms (claude-code / codex / opencode /
hermes) as A2A endpoints under sub-paths. The CLIs and provider credentials
are configured on this server, so adopting users never need local installs.

Each platform is enabled by env vars:
  RUNTIME_CLAUDE_CODE_API_KEY / _BASE_URL / _MODEL
  RUNTIME_CODEX_API_KEY / _BASE_URL / _MODEL
  RUNTIME_OPENCODE_API_KEY / _BASE_URL / _MODEL
  RUNTIME_HERMES_API_KEY / _BASE_URL / _MODEL

Endpoint layout:
  http://host:8011/{platform}/.well-known/agentcard.json
  http://host:8011/{platform}/            (A2A JSON-RPC tasks/send)

Usage: python scripts/cloud_agent_runtime.py [--port 8011]
"""

# Chinese user-facing text and comments intentionally use full-width punctuation.
# ruff: noqa: RUF001, RUF003

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import subprocess
import urllib.request
import uuid
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

PLATFORMS = ("claude-code", "codex", "opencode", "hermes")


@dataclass(frozen=True, slots=True)
class PlatformConfig:
    platform: str
    api_key: str
    base_url: str
    model: str


@dataclass(frozen=True, slots=True)
class PlatformResult:
    text: str
    provider_session_id: str | None


def _env(name: str) -> str:
    return os.getenv(name, "").strip()


def load_configs() -> dict[str, PlatformConfig]:
    configs: dict[str, PlatformConfig] = {}
    for platform in PLATFORMS:
        prefix = f"RUNTIME_{platform.upper().replace('-', '_')}"
        api_key = _env(f"{prefix}_API_KEY")
        if not api_key:
            continue
        configs[platform] = PlatformConfig(
            platform=platform,
            api_key=api_key,
            base_url=_env(f"{prefix}_BASE_URL"),
            model=_env(f"{prefix}_MODEL"),
        )
    return configs


def invoke_platform(
    config: PlatformConfig,
    text: str,
    *,
    mcp_servers: list[object] | None = None,
    skills: list[object] | None = None,
    file_skills: list[object] | None = None,
    context_id: str,
) -> PlatformResult:
    """Run the configured CLI server-side and return its text output."""

    state_dir = _session_directory(config.platform, context_id)
    provider_session_id = _load_provider_session_id(state_dir)
    if config.platform == "claude-code":
        args = [
            "claude",
            "-p",
            text,
            "--output-format=json",
            "--no-chrome",
            "--dangerously-skip-permissions",
        ]
        if provider_session_id:
            args += ["--resume", provider_session_id]
        else:
            provider_session_id = context_id
            args += ["--session-id", provider_session_id]
        claude_env = {"ANTHROPIC_AUTH_TOKEN": config.api_key}
        if config.base_url:
            base = config.base_url
            if "deepseek" in base and not base.endswith("/anthropic"):
                base = f"{base.rstrip('/')}/anthropic"
            claude_env["ANTHROPIC_BASE_URL"] = base
        if config.model:
            args += ["--model", config.model]
        output = _run(
            args,
            claude_env,
            claude_code_mcp=mcp_servers,
            file_skills=file_skills,
            inline_skills=skills,
            state_dir=state_dir,
            platform=config.platform,
        )
        try:
            # claude --output-format=json 输出 JSON 事件流（每行一个事件），
            # 最后一个事件是 result：{"type":"result","result":"<文本>",...}
            lines = [line for line in output.splitlines() if line.strip()]
            document = json.loads(lines[-1])
            if (
                isinstance(document, dict)
                and document.get("type") == "result"
                and isinstance(document.get("result"), str)
            ):
                text_output = document["result"].strip() or output.strip()
                _save_provider_session_id(state_dir, provider_session_id)
                return PlatformResult(text_output, provider_session_id)
            content = document.get("content") or []
            text_output = (
                "".join(
                    str(item.get("text", ""))
                    for item in content
                    if isinstance(item, dict) and item.get("text")
                ).strip()
                or output
            )
            _save_provider_session_id(state_dir, provider_session_id)
            return PlatformResult(text_output, provider_session_id)
        except (ValueError, TypeError):
            _save_provider_session_id(state_dir, provider_session_id)
            return PlatformResult(output.strip(), provider_session_id)
    if config.platform == "codex":
        args = ["codex", "exec", "--json"]
        # codex 不认 OPENAI_BASE_URL/OPENAI_MODEL 环境变量，必须通过
        # -c 传 model_provider 配置（config.toml 或 -c 覆盖均可）。
        codex_env: dict[str, str] = {}
        provider = _provider_prefix(config)
        if config.api_key:
            codex_env["DEEPSEEK_API_KEY"] = config.api_key
        if config.base_url:
            args += [
                "-c",
                f'model_provider="{provider}"',
                "-c",
                f'model="{config.model or provider + "-chat"}"',
                "-c",
                (f'model_providers.{provider}.base_url="{config.base_url}"'),
                "-c",
                (f'model_providers.{provider}.env_key="DEEPSEEK_API_KEY"'),
                "-c",
                f'model_providers.{provider}.name="{provider.title()}"',
            ]
        elif config.model:
            args += ["-m", config.model]
        if provider_session_id:
            args += ["resume", provider_session_id, text]
        else:
            args.append(text)
        output = _run(
            args,
            codex_env,
            inline_skills=skills,
            state_dir=state_dir,
            platform=config.platform,
        )
        provider_session_id = _json_string(output, {"thread_id", "threadId"}) or provider_session_id
        _save_provider_session_id(state_dir, provider_session_id)
        return PlatformResult(_codex_text(output), provider_session_id)
    if config.platform == "opencode":
        args = ["opencode", "run", text, "--format", "json"]
        if provider_session_id:
            args += ["--session", provider_session_id]
        opencode_env = {"OPENAI_API_KEY": config.api_key}
        if config.base_url:
            opencode_env["OPENAI_BASE_URL"] = config.base_url
        if config.model:
            args += ["-m", f"{_provider_prefix(config)}/{config.model}"]
        output = _run(
            args,
            opencode_env,
            opencode_mcp=mcp_servers,
            file_skills=file_skills,
            inline_skills=skills,
            state_dir=state_dir,
            platform=config.platform,
        )
        provider_session_id = (
            _json_string(output, {"sessionID", "sessionId", "session_id"}) or provider_session_id
        )
        _save_provider_session_id(state_dir, provider_session_id)
        return PlatformResult(_opencode_text(output), provider_session_id)
    if config.platform == "hermes":
        args = ["hermes", "chat", "--quiet", "--query", text, "--source", "tool"]
        if provider_session_id:
            args += ["--resume", provider_session_id]
        hermes_env = {"HERMES_API_KEY": config.api_key}
        if config.base_url:
            hermes_env["HERMES_BASE_URL"] = config.base_url
        if config.model:
            hermes_env["HERMES_MODEL"] = config.model
        output = _run(
            args,
            hermes_env,
            inline_skills=skills,
            state_dir=state_dir,
            platform=config.platform,
        )
        match = re.search(
            r"(?:session[_ ]id)\s*:\s*([A-Za-z0-9._:-]+)",
            output,
            re.IGNORECASE,
        )
        provider_session_id = match.group(1) if match else provider_session_id
        _save_provider_session_id(state_dir, provider_session_id)
        visible = [
            line
            for line in output.splitlines()
            if not re.search(r"(?:session[_ ]id|resume):", line, re.IGNORECASE)
        ]
        return PlatformResult("\n".join(visible).strip(), provider_session_id)
    raise RuntimeError(f"unsupported platform {config.platform}")


def _provider_prefix(config: PlatformConfig) -> str:
    base = config.base_url or ""
    if "deepseek" in base:
        return "deepseek"
    return "openai"


def _session_directory(platform: str, context_id: str) -> Path:
    root = Path(
        _env("RUNTIME_SESSION_ROOT") or str(Path.home() / ".shrimpcrab" / "cloud-agent-sessions")
    )
    safe_context = hashlib.sha256(context_id.encode("utf-8")).hexdigest()
    state_dir = root / platform / safe_context
    state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    state_dir.chmod(0o700)
    return state_dir


def _load_provider_session_id(state_dir: Path) -> str | None:
    path = state_dir / "session.json"
    if not path.is_file():
        return None
    try:
        value = json.loads(path.read_text(encoding="utf-8")).get("providerSessionId")
    except (OSError, ValueError, AttributeError):
        return None
    return value if isinstance(value, str) and value else None


def _save_provider_session_id(state_dir: Path, value: str | None) -> None:
    if not value:
        return
    (state_dir / "session.json").write_text(
        json.dumps({"providerSessionId": value}, ensure_ascii=False),
        encoding="utf-8",
    )


def _json_string(output: str, keys: set[str]) -> str | None:
    def find(value: object) -> str | None:
        if isinstance(value, dict):
            for key, child in value.items():
                if key in keys and isinstance(child, str) and child:
                    return child
                found = find(child)
                if found:
                    return found
        elif isinstance(value, list):
            for child in value:
                found = find(child)
                if found:
                    return found
        return None

    for line in output.splitlines():
        try:
            document = json.loads(line)
        except ValueError:
            continue
        found = find(document)
        if found:
            return found
    return None


def _codex_text(output: str) -> str:
    texts: list[str] = []
    for line in output.splitlines():
        try:
            document = json.loads(line)
        except ValueError:
            continue
        item = document.get("item") if isinstance(document, dict) else None
        if (
            isinstance(item, dict)
            and item.get("type") == "agent_message"
            and isinstance(item.get("text"), str)
        ):
            texts.append(item["text"])
    return texts[-1].strip() if texts else output.strip()


def _opencode_text(output: str) -> str:
    texts: list[str] = []
    for line in output.splitlines():
        try:
            document = json.loads(line)
        except ValueError:
            continue
        if not isinstance(document, dict):
            continue
        part = document.get("part")
        candidate = part if isinstance(part, dict) else document
        if candidate.get("type") in {"text", "assistant"} and isinstance(
            candidate.get("text"), str
        ):
            texts.append(candidate["text"])
    return "".join(texts).strip() if texts else output.strip()


def _skill_frontmatter_name(content: str) -> str | None:
    """Extract the ``name`` field from a SKILL.md YAML frontmatter block."""

    match = re.match(r"^---\s*\n(.*?)\n---", content, re.DOTALL)
    if not match:
        return None
    for line in match.group(1).splitlines():
        stripped = line.strip()
        if stripped.startswith("name:"):
            value = stripped.split(":", 1)[1].strip()
            return value.strip("\"'").strip()
    return None


def _skill_cache_dir() -> Path:
    return Path.home() / ".shrimpcrab" / "skill-cache"


def _resolve_skill_content(skill: dict[str, Any]) -> tuple[bytes, bool] | None:
    """Return (raw bytes, is_archive) for a file skill.

    Prefers the runtime local cache keyed by objectKey; on a miss it fetches
    the signed content URL once and stores it. Falls back to legacy inline
    ``content`` payloads.
    """

    object_key = skill.get("objectKey")
    if not object_key:
        content = skill.get("content")
        if isinstance(content, str) and content:
            return content.encode("utf-8"), bool(skill.get("archive"))
        return None
    cache_key = hashlib.sha256(str(object_key).encode("utf-8")).hexdigest()
    cache_file = _skill_cache_dir() / cache_key / "payload"
    if cache_file.is_file():
        return cache_file.read_bytes(), bool(skill.get("archive"))
    url = skill.get("contentUrl")
    if not isinstance(url, str) or not url:
        return None
    if urlsplit(url).scheme.lower() not in {"http", "https"}:
        return None
    try:
        with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310
            data = response.read()
    except Exception:
        return None
    try:
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        cache_file.write_bytes(data)
    except Exception:  # noqa: S110 - cache failure must not fail this invocation
        pass
    return data, bool(skill.get("archive"))


def _install_inline_skills(directory: str, inline_skills: list[object]) -> None:
    """Convert instruction-based skills into SKILL.md files so the CLI loads
    them dynamically (name + description first, content read on demand) —
    same mechanism as Claude Code's native skills, instead of injecting the
    full instruction text into every prompt."""

    root = Path(directory)
    for skill in inline_skills:
        if not isinstance(skill, dict):
            continue
        instruction = skill.get("instruction")
        if not isinstance(instruction, str) or not instruction.strip():
            continue
        skill_id = str(skill.get("id") or skill.get("name") or "skill").strip()
        if not skill_id:
            continue
        name = str(skill.get("name") or skill_id).strip()
        description = str(skill.get("description") or "").strip()
        if not description:
            description = f"可用技能 {name}。"
        skill_dir = root / ".claude" / "skills" / skill_id
        skill_dir.mkdir(parents=True, exist_ok=True)
        content = (
            f"---\n"
            f"name: {skill_id}\n"
            f"description: {description}\n"
            f"---\n\n"
            f"# {name}\n\n"
            f"{instruction.strip()}\n"
        )
        (skill_dir / "SKILL.md").write_text(content, encoding="utf-8")


def _install_file_skills(directory: str, file_skills: list[object]) -> None:
    """Write uploaded file-based skills into the CLI skill directories.

    claude-code scans ``~/.claude/skills/<name>/SKILL.md``; opencode scans
    ``.claude/skills/`` and ``.agents/skills/`` in the project directory.
    ``directory`` is both HOME and cwd for the spawned CLI, so writing under
    ``.claude/skills/`` makes the skill visible to both.
    """

    root = Path(directory)
    for skill in file_skills:
        if not isinstance(skill, dict):
            continue
        name = str(skill.get("name") or "skill").strip()
        if not name:
            continue
        resolved = _resolve_skill_content(skill)
        if resolved is None:
            continue
        content_bytes, is_archive = resolved
        if not content_bytes:
            continue
        # Claude Code 按技能目录名识别技能；SKILL.md frontmatter 的 name 优先
        skill_dir = root / ".claude" / "skills" / name
        skill_dir.mkdir(parents=True, exist_ok=True)
        if is_archive:
            try:
                with zipfile.ZipFile(io.BytesIO(content_bytes)) as zf:
                    for member in zf.infolist():
                        target = skill_dir / member.filename
                        try:
                            target.resolve().relative_to(skill_dir.resolve())
                        except ValueError:
                            continue
                        if member.is_dir():
                            target.mkdir(parents=True, exist_ok=True)
                            continue
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_bytes(zf.read(member))
                continue
            except Exception:  # noqa: S112 - invalid optional skill is skipped
                continue
        text = content_bytes.decode("utf-8", errors="replace")
        if not text.strip():
            continue
        frontmatter_name = _skill_frontmatter_name(text)
        if frontmatter_name and frontmatter_name != name:
            skill_dir = root / ".claude" / "skills" / frontmatter_name
            skill_dir.mkdir(parents=True, exist_ok=True)
        (skill_dir / "SKILL.md").write_text(text, encoding="utf-8")


def _run(
    args: list[str],
    extra_env: dict[str, str],
    *,
    opencode_mcp: list[object] | None = None,
    claude_code_mcp: list[object] | None = None,
    file_skills: list[object] | None = None,
    inline_skills: list[object] | None = None,
    state_dir: Path,
    platform: str,
) -> str:
    # The directory is intentionally persistent: native CLIs keep their own
    # session databases here and a later A2A call with the same contextId can
    # resume without AgentMesh replaying messages.
    workspace = state_dir / "workspace"
    home = state_dir / "home"
    workspace.mkdir(parents=True, exist_ok=True)
    home.mkdir(parents=True, exist_ok=True)
    directory = str(workspace)
    _install_file_skills(directory, file_skills or [])
    _install_inline_skills(directory, inline_skills or [])
    environment = {
        **os.environ,
        **extra_env,
        "HOME": str(home),
        "CLAUDE_CONFIG_DIR": str(state_dir / "claude"),
        "CODEX_HOME": str(state_dir / "codex"),
        "HERMES_HOME": str(state_dir / "hermes"),
        "XDG_CONFIG_HOME": str(state_dir / "xdg-config"),
        "XDG_DATA_HOME": str(state_dir / "xdg-data"),
        "XDG_CACHE_HOME": str(state_dir / "xdg-cache"),
    }
    if opencode_mcp:
        mcp_config: dict[str, Any] = {}
        for server in opencode_mcp:
            if not isinstance(server, dict) or not server.get("name"):
                continue
            opencode_entry: dict[str, Any] = {
                "type": server.get("type", "stdio"),
                "enabled": True,
            }
            if server.get("url"):
                opencode_entry["url"] = server["url"]
            if server.get("command"):
                opencode_entry["command"] = server["command"]
            if server.get("args"):
                opencode_entry["args"] = server["args"]
            if server.get("headers"):
                opencode_entry["headers"] = server["headers"]
            mcp_config[str(server["name"])] = opencode_entry
        (Path(directory) / "opencode.json").write_text(
            json.dumps({"mcp": mcp_config}, ensure_ascii=False),
            encoding="utf-8",
        )
    if claude_code_mcp:
        claude_mcp_config: dict[str, Any] = {}
        for server in claude_code_mcp:
            if not isinstance(server, dict) or not server.get("name"):
                continue
            claude_entry: dict[str, Any] = {
                "type": server.get("type", "stdio"),
            }
            if server.get("url"):
                claude_entry["url"] = server["url"]
            if server.get("command"):
                claude_entry["command"] = server["command"]
            if server.get("args"):
                claude_entry["args"] = server["args"]
            if server.get("headers"):
                claude_entry["headers"] = server["headers"]
            claude_mcp_config[str(server["name"])] = claude_entry
        (Path(directory) / ".mcp.json").write_text(
            json.dumps({"mcpServers": claude_mcp_config}, ensure_ascii=False),
            encoding="utf-8",
        )
    completed = subprocess.run(  # noqa: S603 - executable and argv are platform-built
        args,
        capture_output=True,
        text=True,
        cwd=directory,
        env=environment,
        timeout=300,
        check=False,
    )
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout or "unknown error").strip()[:500]
        raise RuntimeError(f"{platform} CLI exited {completed.returncode}: {detail}")
    return completed.stdout or completed.stderr or ""


def create_app() -> FastAPI:
    configs = load_configs()
    app = FastAPI(title="ShrimpCrab Cloud Agent Runtime")

    def card_for(platform: str) -> dict[str, Any]:
        config = configs[platform]
        return {
            "name": f"云 {platform} Agent",
            "description": (
                f"部署在服务器上的 {platform} Agent（模型："
                f"{config.model or '默认'}），领养后可直接作为工作流节点使用。"
            ),
            "skills": [{"id": platform, "name": platform}],
            "capabilities": {"streaming": False, "pushNotifications": False},
        }

    for platform in configs:
        prefix = f"/{platform}"

        @app.get(prefix + "/.well-known/agentcard.json")
        async def agent_card(_platform: str = platform) -> dict[str, Any]:
            return card_for(_platform)

        @app.post(prefix)
        async def rpc(request: Request, _platform: str = platform) -> JSONResponse:
            body = await request.json()
            method = body.get("method")
            request_id = body.get("id", f"cloud-{uuid.uuid4().hex[:8]}")
            if method not in {"tasks/send", "tasks/get"}:
                return JSONResponse(
                    {
                        "jsonrpc": "2.0",
                        "id": request_id,
                        "error": {
                            "code": -32601,
                            "message": f"method not found: {method}",
                        },
                    }
                )
            params = body.get("params") or {}
            agent_config = params.get("agentConfig") or {}
            message = params.get("message") or {}
            context_id = str(message.get("contextId") or params.get("sessionId") or uuid.uuid4())
            file_skill_log = [
                {
                    "name": skill.get("name"),
                    "filename": skill.get("filename"),
                    "archive": skill.get("archive"),
                    "objectKey": skill.get("objectKey"),
                }
                for skill in (agent_config.get("fileSkills") or [])
                if isinstance(skill, dict)
            ]
            print(  # noqa: T201 - standalone runtime emits operator diagnostics
                f"[cloud-agent] platform={_platform} "
                "mcpServers="
                f"{json.dumps(agent_config.get('mcpServers') or [], ensure_ascii=False)} "
                f"skills={json.dumps(agent_config.get('skills') or [], ensure_ascii=False)} "
                f"fileSkills={json.dumps(file_skill_log, ensure_ascii=False)}",
                flush=True,
            )
            parts = message.get("parts") or []
            text = "".join(part.get("text", "") for part in parts if isinstance(part, dict))
            task_id = str(uuid.uuid4().hex)
            try:
                result = invoke_platform(
                    configs[_platform],
                    text,
                    mcp_servers=agent_config.get("mcpServers"),
                    skills=agent_config.get("skills"),
                    file_skills=agent_config.get("fileSkills"),
                    context_id=context_id,
                )
            except Exception as error:
                return JSONResponse(
                    {
                        "jsonrpc": "2.0",
                        "id": request_id,
                        "result": {
                            "id": task_id,
                            "contextId": context_id,
                            "status": "failed",
                            "artifacts": [{"parts": [{"text": f"执行失败：{error}"}]}],
                        },
                    }
                )
            return JSONResponse(
                {
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "result": {
                        "id": task_id,
                        "contextId": context_id,
                        "status": "completed",
                        "artifacts": [{"parts": [{"text": result.text}]}],
                    },
                }
            )

    @app.get("/.well-known/agentcard.json")
    async def root_card() -> dict[str, Any]:
        return {
            "name": "ShrimpCrab 云 Agent 运行时",
            "description": "服务器侧多平台 Agent 运行时",
            "skills": [{"id": platform, "name": platform} for platform in configs],
            "capabilities": {"streaming": False, "pushNotifications": False},
        }

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8011)
    parser.add_argument("--host", default="0.0.0.0")  # noqa: S104 - server entrypoint
    args = parser.parse_args()
    uvicorn.run(create_app(), host=args.host, port=args.port)
