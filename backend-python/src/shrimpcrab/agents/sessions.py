"""Capability-based Agent session binding and same-machine serialization."""

from __future__ import annotations

import asyncio
import hashlib
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import select

from shrimpcrab.agents.adapters import (
    AgentPlatform,
    ProviderSessionRuntime,
    SessionCapability,
    session_capability,
    stable_session_id,
)
from shrimpcrab.persistence.control_plane import Agent, AgentSessionBinding
from shrimpcrab.persistence.database import Database
from shrimpcrab.storage.paths import private_directory
from shrimpcrab.workflow.compiler import NodeInvocation


class AgentSessionService:
    """Resolve one durable binding without implementing transcript replay."""

    def __init__(self, database: Database, *, session_root: Path) -> None:
        self._database = database
        self._session_root = session_root.resolve()
        self._locks: dict[str, asyncio.Lock] = {}
        self._locks_guard = asyncio.Lock()

    @asynccontextmanager
    async def acquire(
        self,
        *,
        agent: Agent,
        platform: AgentPlatform,
        invocation: NodeInvocation,
    ) -> AsyncIterator[ProviderSessionRuntime | None]:
        capability = session_capability(platform)
        scope = _scope(invocation.state, invocation.node_id)
        if capability is SessionCapability.NONE or scope is None:
            yield None
            return
        scope_key, details = scope
        lock_key = f"{agent.user_id}:{agent.id}:{scope_key}"
        lock = await self._lock(lock_key)
        async with lock:
            runtime = await self._get_or_create(
                agent=agent,
                platform=platform,
                capability=capability,
                scope_key=scope_key,
                details=details,
            )
            yield runtime

    async def record_success(
        self,
        runtime: ProviderSessionRuntime,
        *,
        provider_session_id: str | None = None,
        external_context_id: str | None = None,
    ) -> ProviderSessionRuntime:
        now = datetime.now(UTC)
        async with self._database.session() as session:
            binding = await session.scalar(
                select(AgentSessionBinding).where(
                    AgentSessionBinding.context_id == runtime.context_id,
                    AgentSessionBinding.user_id == runtime.user_id,
                    AgentSessionBinding.agent_id == runtime.agent_id,
                )
            )
            if binding is None:
                return runtime
            if provider_session_id:
                binding.provider_session_id = provider_session_id
            if external_context_id:
                binding.external_context_id = external_context_id
            binding.status = "active"
            binding.last_error = None
            binding.updated_at = now
        return replace(
            runtime,
            provider_session_id=provider_session_id or runtime.provider_session_id,
            external_context_id=external_context_id or runtime.external_context_id,
            is_new=runtime.is_new,
        )

    async def reset(
        self,
        runtime: ProviderSessionRuntime,
        *,
        error: str,
    ) -> ProviderSessionRuntime:
        """Rotate provider identity after an explicit missing-session error."""

        new_context = str(uuid.uuid4())
        now = datetime.now(UTC)
        async with self._database.session() as session:
            binding = await session.scalar(
                select(AgentSessionBinding).where(
                    AgentSessionBinding.context_id == runtime.context_id,
                    AgentSessionBinding.user_id == runtime.user_id,
                    AgentSessionBinding.agent_id == runtime.agent_id,
                )
            )
            if binding is None:
                return runtime
            # Keep the AgentMesh context stable; rotate only provider-owned IDs.
            binding.provider_session_id = (
                None
                if runtime.capability is SessionCapability.NATIVE_SESSION
                else binding.provider_session_id
            )
            binding.external_context_id = (
                new_context if runtime.capability is SessionCapability.REMOTE_SESSION else None
            )
            binding.status = "reset"
            binding.reset_count += 1
            binding.last_error = error[:4000]
            binding.updated_at = now
        return replace(
            runtime,
            provider_session_id=(
                None
                if runtime.capability is SessionCapability.NATIVE_SESSION
                else runtime.provider_session_id
            ),
            external_context_id=(
                new_context if runtime.capability is SessionCapability.REMOTE_SESSION else None
            ),
            is_new=True,
        )

    async def _get_or_create(
        self,
        *,
        agent: Agent,
        platform: AgentPlatform,
        capability: SessionCapability,
        scope_key: str,
        details: Mapping[str, str | None],
    ) -> ProviderSessionRuntime:
        now = datetime.now(UTC)
        created = False
        async with self._database.session() as session:
            binding = await session.scalar(
                select(AgentSessionBinding).where(
                    AgentSessionBinding.user_id == agent.user_id,
                    AgentSessionBinding.agent_id == agent.id,
                    AgentSessionBinding.scope_key == scope_key,
                )
            )
            if binding is None:
                created = True
                context_id = str(uuid.uuid4())
                state_path = self._session_root / agent.user_id / agent.id / context_id
                provider_id = context_id if platform is AgentPlatform.CLAUDE_CODE else None
                external_id = (
                    stable_session_id(agent.id, context_id)
                    if platform is AgentPlatform.OPENCLAW
                    else context_id
                    if capability is SessionCapability.REMOTE_SESSION
                    else None
                )
                binding = AgentSessionBinding(
                    id=uuid.uuid4().hex,
                    context_id=context_id,
                    user_id=agent.user_id,
                    agent_id=agent.id,
                    project_id=details.get("project_id"),
                    conversation_id=details.get("conversation_id"),
                    workflow_execution_id=details.get("workflow_execution_id"),
                    node_id=details.get("node_id"),
                    scope_key=scope_key,
                    strategy=capability.value,
                    provider_session_id=provider_id,
                    external_context_id=external_id,
                    provider_state_path=str(state_path),
                    status="active",
                    reset_count=0,
                    created_at=now,
                    updated_at=now,
                )
                session.add(binding)
            state_dir = Path(binding.provider_state_path) if binding.provider_state_path else None
        if state_dir is not None:
            private_directory(state_dir)
        return ProviderSessionRuntime(
            context_id=binding.context_id,
            user_id=binding.user_id,
            agent_id=binding.agent_id,
            capability=capability,
            state_dir=state_dir,
            provider_session_id=binding.provider_session_id,
            external_context_id=binding.external_context_id,
            is_new=created or binding.status == "reset",
        )

    async def _lock(self, key: str) -> asyncio.Lock:
        async with self._locks_guard:
            return self._locks.setdefault(key, asyncio.Lock())


def _scope(state: Mapping[str, Any], node_id: str) -> tuple[str, dict[str, str | None]] | None:
    conversation_id = _string(state.get("conversationId"))
    project_id = _string(state.get("__projectId"))
    execution_id = _string(state.get("__workflowExecutionId"))
    if conversation_id:
        digest = hashlib.sha256(conversation_id.encode("utf-8")).hexdigest()
        return (
            f"conversation:{digest}",
            {
                "project_id": project_id,
                "conversation_id": conversation_id,
                "workflow_execution_id": execution_id,
                "node_id": node_id,
            },
        )
    if execution_id:
        return (
            f"execution:{execution_id}:node:{node_id}",
            {
                "project_id": project_id,
                "conversation_id": None,
                "workflow_execution_id": execution_id,
                "node_id": node_id,
            },
        )
    return None


def _string(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def is_missing_session_error(detail: str) -> bool:
    normalized = detail.lower()
    return any(
        marker in normalized
        for marker in (
            "session not found",
            "unknown session",
            "invalid session id",
            "context not found",
            "unknown context",
            "no session found",
        )
    )
