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

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import tempfile
import urllib.request
import uuid
import zipfile
from dataclasses import dataclass
from pathlib import Path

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
    mcp_servers: list[dict] | None = None,
    skills: list[dict] | None = None,
    file_skills: list[dict] | None = None,
) -> str:
    """Run the configured CLI server-side and return its text output."""

    if config.platform == "claude-code":
        args = [
            "claude",
            "-p",
            text,
            "--output-format=json",
            "--no-chrome",
            "--dangerously-skip-permissions",
        ]
        env = {"ANTHROPIC_AUTH_TOKEN": config.api_key}
        if config.base_url:
            base = config.base_url
            if "deepseek" in base and not base.endswith("/anthropic"):
                base = f"{base.rstrip('/')}/anthropic"
            env["ANTHROPIC_BASE_URL"] = base
        if config.model:
            args += ["--model", config.model]
        output = _run(
            args,
            env,
            claude_code_mcp=mcp_servers,
            file_skills=file_skills,
            inline_skills=skills,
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
                return document["result"].strip() or output.strip()
            content = document.get("content") or []
            return "".join(
                str(item.get("text", ""))
                for item in content
                if isinstance(item, dict) and item.get("text")
            ).strip() or output
        except (ValueError, TypeError):
            return output.strip()
    if config.platform == "codex":
        args = ["codex", "exec", text]
        # codex 不认 OPENAI_BASE_URL/OPENAI_MODEL 环境变量，必须通过
        # -c 传 model_provider 配置（config.toml 或 -c 覆盖均可）。
        env: dict[str, str] = {}
        provider = _provider_prefix(config)
        if config.api_key:
            env["DEEPSEEK_API_KEY"] = config.api_key
        if config.base_url:
            args += [
                "-c", f'model_provider="{provider}"',
                "-c", f'model="{config.model or provider + "-chat"}"',
                "-c", (
                    f'model_providers.{provider}.base_url="{config.base_url}"'
                ),
                "-c", (
                    f'model_providers.{provider}.env_key="DEEPSEEK_API_KEY"'
                ),
                "-c", f'model_providers.{provider}.name="{provider.title()}"',
            ]
        elif config.model:
            args += ["-m", config.model]
        return _run(
            args,
            env,
            inline_skills=skills,
        ).strip()
    if config.platform == "opencode":
        args = ["opencode", "run", text]
        env = {"OPENAI_API_KEY": config.api_key}
        if config.base_url:
            env["OPENAI_BASE_URL"] = config.base_url
        if config.model:
            args += ["-m", f"{_provider_prefix(config)}/{config.model}"]
        return _run(
            args,
            env,
            opencode_mcp=mcp_servers,
            file_skills=file_skills,
            inline_skills=skills,
        ).strip()
    if config.platform == "hermes":
        args = ["hermes", "-z", text]
        env = {"HERMES_API_KEY": config.api_key}
        if config.base_url:
            env["HERMES_BASE_URL"] = config.base_url
        if config.model:
            env["HERMES_MODEL"] = config.model
        return _run(
            args,
            env,
            inline_skills=skills,
        ).strip()
    raise RuntimeError(f"unsupported platform {config.platform}")


def _provider_prefix(config: PlatformConfig) -> str:
    base = config.base_url or ""
    if "deepseek" in base:
        return "deepseek"
    return "openai"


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


def _resolve_skill_content(skill: dict) -> tuple[bytes, bool] | None:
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
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            data = response.read()
    except Exception:  # noqa: BLE001 - 下载失败则跳过该技能
        return None
    try:
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        cache_file.write_bytes(data)
    except Exception:  # noqa: BLE001 - 缓存写入失败不影响本次使用
        pass
    return data, bool(skill.get("archive"))


def _install_inline_skills(directory: str, inline_skills: list[dict]) -> None:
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


def _install_file_skills(directory: str, file_skills: list[dict]) -> None:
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
            except Exception:  # noqa: BLE001 - 解压失败不阻塞调用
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
    opencode_mcp: list[dict] | None = None,
    claude_code_mcp: list[dict] | None = None,
    file_skills: list[dict] | None = None,
    inline_skills: list[dict] | None = None,
) -> str:
    # 不要用系统临时目录作为 HOME：codex CLI 会拒绝在 /tmp 或 /var/folders/...
    # 下创建 helper binaries。改用固定工作根目录 + 每次独立子目录。
    work_root = Path.home() / ".shrimpcrab" / "runtime-workdirs"
    try:
        work_root.mkdir(parents=True, exist_ok=True)
        directory = tempfile.mkdtemp(prefix="cloud-agent-", dir=str(work_root))
    except OSError:
        directory = tempfile.mkdtemp(prefix="cloud-agent-runtime-")
    try:
        _install_file_skills(directory, file_skills or [])
        _install_inline_skills(directory, inline_skills or [])
        environment = {
            **os.environ,
            **extra_env,
            "HOME": directory,
            "CLAUDE_CONFIG_DIR": str(Path(directory) / ".claude"),
        }
        if opencode_mcp:
            mcp_config: dict = {}
            for server in opencode_mcp:
                if not isinstance(server, dict) or not server.get("name"):
                    continue
                entry: dict = {
                    "type": server.get("type", "stdio"),
                    "enabled": True,
                }
                if server.get("url"):
                    entry["url"] = server["url"]
                if server.get("command"):
                    entry["command"] = server["command"]
                if server.get("args"):
                    entry["args"] = server["args"]
                if server.get("headers"):
                    entry["headers"] = server["headers"]
                mcp_config[server["name"]] = entry
            (Path(directory) / "opencode.json").write_text(
                json.dumps({"mcp": mcp_config}, ensure_ascii=False),
                encoding="utf-8",
            )
        if claude_code_mcp:
            claude_mcp_config: dict = {}
            for server in claude_code_mcp:
                if not isinstance(server, dict) or not server.get("name"):
                    continue
                entry: dict = {
                    "type": server.get("type", "stdio"),
                }
                if server.get("url"):
                    entry["url"] = server["url"]
                if server.get("command"):
                    entry["command"] = server["command"]
                if server.get("args"):
                    entry["args"] = server["args"]
                if server.get("headers"):
                    entry["headers"] = server["headers"]
                claude_mcp_config[server["name"]] = entry
            (Path(directory) / ".mcp.json").write_text(
                json.dumps({"mcpServers": claude_mcp_config}, ensure_ascii=False),
                encoding="utf-8",
            )
        completed = subprocess.run(
            args,
            capture_output=True,
            text=True,
            cwd=directory,
            env=environment,
            timeout=300,
        )
        if completed.returncode != 0:
            detail = (
                completed.stderr or completed.stdout or "unknown error"
            ).strip()[:500]
            raise RuntimeError(
                f"CLI exited {completed.returncode}: {detail}"
            )
        return completed.stdout or completed.stderr or ""
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def create_app() -> FastAPI:
    configs = load_configs()
    app = FastAPI(title="ShrimpCrab Cloud Agent Runtime")

    def card_for(platform: str) -> dict:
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
        async def agent_card(_platform: str = platform) -> dict:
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
            print(
                f"[cloud-agent] platform={_platform} "
                f"mcpServers={json.dumps(agent_config.get('mcpServers') or [], ensure_ascii=False)} "
                f"skills={json.dumps(agent_config.get('skills') or [], ensure_ascii=False)} "
                f"fileSkills={json.dumps([{'name': s.get('name'), 'filename': s.get('filename'), 'archive': s.get('archive'), 'objectKey': s.get('objectKey')} for s in (agent_config.get('fileSkills') or []) if isinstance(s, dict)], ensure_ascii=False)}",
                flush=True,
            )
            parts = message.get("parts") or []
            text = "".join(
                part.get("text", "")
                for part in parts
                if isinstance(part, dict)
            )
            task_id = str(uuid.uuid4().hex)
            try:
                output = invoke_platform(
                    configs[_platform],
                    text,
                    mcp_servers=agent_config.get("mcpServers"),
                    skills=agent_config.get("skills"),
                    file_skills=agent_config.get("fileSkills"),
                )
            except Exception as error:  # noqa: BLE001 - surface to caller
                return JSONResponse(
                    {
                        "jsonrpc": "2.0",
                        "id": request_id,
                        "result": {
                            "id": task_id,
                            "status": "failed",
                            "artifacts": [
                                {"parts": [{"text": f"执行失败：{error}"}]}
                            ],
                        },
                    }
                )
            return JSONResponse(
                {
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "result": {
                        "id": task_id,
                        "status": "completed",
                        "artifacts": [{"parts": [{"text": output}]}],
                    },
                }
            )

    @app.get("/.well-known/agentcard.json")
    async def root_card() -> dict:
        return {
            "name": "ShrimpCrab 云 Agent 运行时",
            "description": "服务器侧多平台 Agent 运行时",
            "skills": [
                {"id": platform, "name": platform}
                for platform in configs
            ],
            "capabilities": {"streaming": False, "pushNotifications": False},
        }

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8011)
    parser.add_argument("--host", default="0.0.0.0")
    args = parser.parse_args()
    uvicorn.run(create_app(), host=args.host, port=args.port)
