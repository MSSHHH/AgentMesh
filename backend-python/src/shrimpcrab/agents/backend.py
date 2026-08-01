"""Database-backed production Agent backend using the common process harness."""

import asyncio
import hashlib
import json
import uuid
from pathlib import Path
from time import monotonic

from sqlalchemy import select

from shrimpcrab.agents.adapters import (
    AgentPlatform,
    ProviderRuntime,
    build_invocation,
)
from shrimpcrab.agents.harness import (
    AgentProcessHarness,
    InvocationExitClass,
    InvocationLimits,
    InvocationResult,
)
from shrimpcrab.config import AgentRuntimeSettings, EncryptionSettings
from shrimpcrab.persistence.control_plane import Agent, Provider
from shrimpcrab.persistence.crypto import EncryptedEnvelope, EnvelopeCipher
from shrimpcrab.persistence.database import Database
from shrimpcrab.principal import Principal
from shrimpcrab.storage.contracts import ArtifactStore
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
