"""Database-backed production Agent backend using the common process harness."""

import asyncio
import base64
import hashlib
import json
import uuid
from pathlib import Path
from time import monotonic

import httpx
from sqlalchemy import select

from shrimpcrab.agents.adapters import (
    AgentPlatform,
    ProviderRuntime,
    build_invocation,
)
from shrimpcrab.agents.a2a_client import A2AError, send_message, validate_endpoint
from shrimpcrab.agents.harness import (
    AgentProcessHarness,
    InvocationExitClass,
    InvocationLimits,
    InvocationResult,
)
from shrimpcrab.config import AgentRuntimeSettings, EncryptionSettings
from shrimpcrab.persistence.control_plane import Agent, Project, Provider, Skill
from shrimpcrab.persistence.crypto import EncryptedEnvelope, EnvelopeCipher
from shrimpcrab.persistence.database import Database
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore, ObjectIdentity
from shrimpcrab.storage.paths import private_directory
from shrimpcrab.storage.workspace import DurableWorkspaceStore, HydratedWorkspace
from shrimpcrab.workflow.compiler import NodeInvocation
from shrimpcrab.workflow.results import ArtifactReference, NodeMetrics, NodeResultEnvelope
from shrimpcrab.workflow.service import WorkflowCancelledError


class ProcessAgentBackend:
    """Resolve owned Agent configuration, hydrate a snapshot, then invoke its CLI."""

    def __init__(
        self,
        database: Database,
        artifacts: ArtifactStore,
        *,
        runtime_settings: AgentRuntimeSettings,
        encryption_settings: EncryptionSettings,
    ) -> None:
        self._database = database
        self._artifacts = artifacts
        self._settings = runtime_settings
        self._cipher = _cipher(encryption_settings)
        self._workspaces = DurableWorkspaceStore(
            artifacts, runtime_root=runtime_settings.temp_root
        )
        self._harness = AgentProcessHarness(artifact_store=artifacts)

    async def invoke(
        self,
        invocation: NodeInvocation,
        *,
        cancellation: asyncio.Event | None = None,
    ) -> NodeResultEnvelope:
        agent_id = invocation.agent_instance_id
        if not agent_id:
            raise ValueError("Agent node is missing agentInstanceId")
        expected_user_id = invocation.state.get("__principalUserId")
        if not isinstance(expected_user_id, str) or not expected_user_id:
            raise ValueError("Agent invocation is missing its tenant principal")
        async with self._database.session() as session:
            agent = await session.scalar(
                select(Agent).where(
                    Agent.id == agent_id,
                    Agent.user_id == expected_user_id,
                )
            )
            if agent is None or agent.status == "archived":
                raise ValueError("Agent is unavailable")
            principal = Principal(agent.user_id)
            provider = (
                await session.scalar(
                    select(Provider).where(
                        Provider.id == agent.provider_id,
                        Provider.user_id == agent.user_id,
                        Provider.is_archived.is_(False),
                    )
                )
                if agent.provider_id
                else None
            )
            agent_manifest = dict(agent.manifest)
            snapshot_id = agent.workspace_snapshot_id
            project_id = invocation.state.get("__projectId")
            if isinstance(project_id, str) and project_id:
                project = await session.scalar(
                    select(Project).where(
                        Project.id == project_id,
                        Project.user_id == expected_user_id,
                        Project.status != "archived",
                    )
                )
                if project is None:
                    raise ValueError("Project is unavailable")
                if project.workspace_snapshot_id is not None:
                    snapshot_id = project.workspace_snapshot_id
        workspace, hydrated = await self._workspace(principal, snapshot_id)
        envelope: NodeResultEnvelope | None = None
        try:
            envelope = await self._invoke(
                principal,
                agent,
                agent_manifest,
                provider,
                invocation,
                workspace,
                cancellation=cancellation,
            )
        finally:
            if hydrated is not None:
                retained = hydrated.retain()
                if retained is not None and envelope is not None:
                    diagnostics = dict(envelope.diagnostics)
                    diagnostics["workspacePath"] = str(retained)
                    envelope.diagnostics = diagnostics
        if envelope is None:
            raise RuntimeError("agent invocation produced no result")
        return envelope

    async def _invoke(
        self,
        principal: Principal,
        agent: Agent,
        manifest: dict[str, object],
        provider: Provider | None,
        invocation: NodeInvocation,
        workspace: Path,
        *,
        cancellation: asyncio.Event | None = None,
    ) -> NodeResultEnvelope:
        platform = _platform(manifest.get("platform"))
        config = manifest.get("config")
        if platform is AgentPlatform.A2A:
            return await self._invoke_a2a(
                principal,
                config,
                invocation,
                cancellation=cancellation,
            )
        model = (
            str(config.get("model"))
            if isinstance(config, dict) and config.get("model")
            else None
        )
        started = monotonic()
        if provider is None:
            result = await self._run(
                principal,
                platform,
                invocation,
                workspace,
                provider_runtime=None,
                cancellation=cancellation,
            )
        else:
            envelope = EncryptedEnvelope.from_bytes(provider.encrypted_api_key)
            with self._cipher.decrypt(
                envelope, context=f"provider:{agent.user_id}:{provider.id}"
            ) as secret:
                result = await self._run(
                    principal,
                    platform,
                    invocation,
                    workspace,
                    provider_runtime=ProviderRuntime(
                        api_key=bytes(secret.buffer).decode(),
                        base_url=provider.base_url,
                        model=model,
                    ),
                    cancellation=cancellation,
                )
        if result.classification is InvocationExitClass.CANCELLED:
            raise WorkflowCancelledError("agent invocation cancelled")
        if result.classification is not InvocationExitClass.SUCCEEDED:
            detail = result.stderr or result.classification.value
            raise RuntimeError(f"Agent invocation failed: {detail[:1000]}")
        result_text = _agent_output_text(result.stdout, platform)
        references = (
            [
                ArtifactReference(
                    object_id=result.output_artifact.identity.object_id,
                    name="agent-output.txt",
                    media_type=result.output_artifact.content_type,
                    sha256=result.output_artifact.sha256,
                )
            ]
            if result.output_artifact is not None
            else []
        )
        return NodeResultEnvelope(
            text=result_text,
            artifact_references=references,
            metrics=NodeMetrics(duration_ms=int((monotonic() - started) * 1000)),
            diagnostics={
                "backend": "process",
                "platform": platform.value,
                "exitCode": result.exit_code,
                "workspacePath": str(workspace),
            },
        )

    async def _invoke_a2a(
        self,
        principal: Principal,
        config: object,
        invocation: NodeInvocation,
        *,
        cancellation: asyncio.Event | None = None,
    ) -> NodeResultEnvelope:
        """Invoke a remote A2A agent over the standard JSON-RPC protocol."""

        if cancellation is not None and cancellation.is_set():
            raise WorkflowCancelledError("agent invocation cancelled")
        raw_config = config if isinstance(config, dict) else {}
        endpoint = str(raw_config.get("endpoint") or "")
        api_key = raw_config.get("apiKey")
        if not isinstance(api_key, str) or not api_key:
            api_key = None
        agent_config: dict[str, object] = {}
        # 项目级 MCP：能力由团队/项目提供，Agent 自身不再持有 MCP 配置
        project_mcp = [
            entry
            for entry in (
            (invocation.state or {}).get("__projectMcpServers") or []
            )
            if isinstance(entry, dict)
        ]
        if project_mcp:
            agent_config["mcpServers"] = project_mcp
        # 团队级技能（__teamSkills，已按节点过滤）；Agent 自身不再持有技能
        team_skills = list(
            (invocation.state or {}).get("__teamSkills") or []
        )
        skill_entries: list[dict[str, object]] = [
            entry for entry in team_skills if isinstance(entry, dict)
        ]
        if skill_entries:
            file_skills: list[dict[str, object]] = []
            for skill in skill_entries:
                if not isinstance(skill, dict):
                    continue
                # 技能库引用：manifest entry {skillId} → 查技能库记录
                if skill.get("skillId") and not skill.get("objectKey"):
                    async with self._database.session() as session:
                        record = await session.scalar(
                            select(Skill).where(
                                Skill.id == str(skill["skillId"]),
                                Skill.user_id == principal.user_id,
                            )
                        )
                    if record is None:
                        continue
                    skill = {
                        "id": record.id,
                        "name": record.name,
                        "description": record.description,
                        "filename": record.filename,
                        "objectKey": record.object_key,
                        "archive": record.archive,
                    }
                if not skill.get("objectKey"):
                    continue
                try:
                    identity = self._identity_from_key(str(skill["objectKey"]))
                    # 只传元数据 + 短期签名下载 URL；内容由运行时按需拉取并缓存
                    content_url = await self._artifacts.signed_download(
                        principal,
                        identity,
                        expires_seconds=600,
                    )
                    file_skills.append(
                        {
                            "id": skill.get("id") or "",
                            "name": skill.get("name") or "skill",
                            "description": skill.get("description") or "",
                            "filename": skill.get("filename") or "SKILL.md",
                            "archive": bool(skill.get("archive")),
                            "objectKey": str(skill["objectKey"]),
                            "contentUrl": content_url,
                            "expiresIn": 600,
                        }
                    )
                except Exception:  # noqa: BLE001 - 单个技能下载失败不阻塞调用
                    continue
            if file_skills:
                agent_config["fileSkills"] = file_skills
        try:
            endpoint = validate_endpoint(endpoint)
        except A2AError as error:
            raise RuntimeError(f"Agent invocation failed: {error}") from None
        started = monotonic()
        try:
            response = await asyncio.to_thread(
                send_message,
                endpoint,
                _input_text(invocation.input_value),
                api_key=api_key,
                session_id=invocation.node_id,
                agent_config=agent_config or None,
            )
        except A2AError as error:
            raise RuntimeError(f"Agent invocation failed: {error}") from None
        return NodeResultEnvelope(
            text=response.text,
            metrics=NodeMetrics(
                duration_ms=int((monotonic() - started) * 1000)
            ),
            diagnostics={
                "backend": "a2a",
                "endpoint": endpoint,
                "taskId": response.task_id,
                "status": response.status,
            },
        )

    @staticmethod
    def _identity_from_key(value: str) -> ObjectIdentity:
        parts = value.split("/")
        if len(parts) != 4 or not parts[3].startswith("v"):
            raise ValueError("invalid object key")
        try:
            version = int(parts[3][1:])
        except ValueError as error:
            raise ValueError("invalid object key") from error
        return ObjectIdentity(
            tenant_id=parts[0],
            namespace=parts[1],
            object_id=parts[2],
            version=version,
        )

    async def finalize_output(
        self,
        principal: Principal,
        *,
        task: str,
        raw_output: str,
    ) -> str | None:
        """Polish the raw final output into a user-facing reply.

        Uses the tenant's default provider as a lightweight chat model and
        fails open: any error returns None so the caller keeps the raw text.
        """

        try:
            async with self._database.session() as session:
                provider = await session.scalar(
                    select(Provider)
                    .where(
                        Provider.user_id == principal.user_id,
                        Provider.is_archived.is_(False),
                    )
                    .order_by(
                        Provider.is_default.desc(),
                        Provider.created_at,
                        Provider.id,
                    )
                    .limit(1)
                )
                if provider is None:
                    return None
                models = list(provider.models or [])
                if not models:
                    return None
                envelope = EncryptedEnvelope.from_bytes(
                    provider.encrypted_api_key
                )
                with self._cipher.decrypt(
                    envelope,
                    context=(
                        f"provider:{provider.user_id}:{provider.id}"
                    ),
                ) as secret:
                    api_key = bytes(secret.buffer).decode()
                base_url = provider.base_url or ""
                model = models[0]
        except Exception:
            return None


    async def _run(
        self,
        principal: Principal,
        platform: AgentPlatform,
        invocation: NodeInvocation,
        workspace: Path,
        *,
        provider_runtime: ProviderRuntime | None,
        cancellation: asyncio.Event | None = None,
    ) -> InvocationResult:
        spec = build_invocation(
            platform=platform,
            invocation_id=uuid.uuid4().hex,
            workspace=workspace,
            authorized_workspace_root=self._settings.temp_root,
            message=_input_text(invocation.input_value),
            provider=provider_runtime,
            limits=InvocationLimits(
                timeout_seconds=self._settings.invocation_timeout_seconds,
                terminate_grace_seconds=self._settings.termination_grace_seconds,
                max_inline_output_bytes=self._settings.max_output_bytes,
            ),
        )
        return await self._harness.invoke(
            principal, spec, cancellation=cancellation
        )

    async def _workspace(
        self, principal: Principal, snapshot_id: str | None
    ) -> tuple[Path, HydratedWorkspace | None]:
        if snapshot_id:
            hydrated = await self._workspaces.hydrate(principal, snapshot_id)
            return hydrated.path, hydrated
        workspace = self._settings.temp_root / f"workspace-{uuid.uuid4().hex}"
        private_directory(workspace)
        return workspace, None


def _platform(value: object) -> AgentPlatform:
    try:
        return AgentPlatform(str(value or "openclaw"))
    except ValueError:
        return AgentPlatform.OPENCLAW


def _input_text(value: object) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, dict) and isinstance(value.get("text"), str):
        memory = value.get("memoryContext")
        suffix = f"\n\n{memory}" if isinstance(memory, str) and memory else ""
        return f"{value['text']}{suffix}"
    return str(value)


def _agent_output_text(stdout: str, platform: AgentPlatform) -> str:
    """Extract the agent reply from structured CLI output when available."""

    if platform is AgentPlatform.OPENCLAW:
        try:
            document = json.loads(stdout)
        except (ValueError, TypeError):
            document = None
        if isinstance(document, dict):
            payloads = document.get("payloads") or []
            texts = [
                str(payload["text"])
                for payload in payloads
                if isinstance(payload, dict) and payload.get("text")
            ]
            if texts:
                return "\n".join(texts).strip()
    return stdout.strip() or ""


def _cipher(settings: EncryptionSettings) -> EnvelopeCipher:
    key = hashlib.sha256(settings.master_key.get_secret_value().encode()).digest()
    return EnvelopeCipher({settings.active_key_id: key}, active_key_id=settings.active_key_id)


def _chat_url(base_url: str) -> str:
    """Normalize an OpenAI-compatible base URL to the chat endpoint."""

    base = (base_url or "").strip().rstrip("/")
    if not base:
        return ""
    if base.endswith("/chat/completions"):
        return base
    if base.endswith("/v1"):
        return base + "/chat/completions"
    return base + "/chat/completions"


async def _chat_completion(
    *,
    base_url: str,
    api_key: str,
    model: str,
    messages: list[dict[str, str]],
    timeout_seconds: float = 30.0,
) -> str:
    """Call an OpenAI-compatible chat completions endpoint and return text."""

    url = _chat_url(base_url)
    if not url:
        raise ValueError("provider base URL is empty")
    async with httpx.AsyncClient(timeout=timeout_seconds) as client:
        response = await client.post(
            url,
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": model,
                "messages": messages,
                "temperature": 0.2,
            },
        )
        response.raise_for_status()
        payload = response.json()
    try:
        content = payload["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError):
        raise ValueError("chat completion response is invalid") from None
    if not isinstance(content, str) or not content.strip():
        raise ValueError("chat completion returned no text")
    return content.strip()
