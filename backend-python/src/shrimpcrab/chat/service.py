"""Worker-side execution of durable chat Agent jobs."""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Protocol

from shrimpcrab.chat.runtime import ChatRuntimeRepository
from shrimpcrab.memory.gateway import MemoryGateway, curation_request_from_outcome
from shrimpcrab.persistence.database import Database
from shrimpcrab.persistence.durability_models import BackgroundJob
from shrimpcrab.persistence.jobs import JobLease
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.compiler import NodeInvocation
from shrimpcrab.workflow.results import NodeResultEnvelope


class ChatAgentBackend(Protocol):
    async def invoke(self, invocation: NodeInvocation) -> NodeResultEnvelope: ...


class ChatAgentJobHandler:
    """Load job state, invoke one Agent, and durably project its result."""

    def __init__(
        self,
        database: Database,
        backend: ChatAgentBackend,
        *,
        memory_gateway: MemoryGateway | None = None,
    ) -> None:
        self._database = database
        self._backend = backend
        self._memory_gateway = memory_gateway

    async def __call__(self, lease: JobLease) -> dict[str, Any]:
        async with self._database.session() as session:
            job = await session.get(BackgroundJob, lease.job_id)
            if job is None or job.kind != "chat-agent-invocation":
                raise ValueError("chat invocation job is unavailable")
            payload = dict(job.payload)
            principal = Principal(job.tenant_id)
        invocation = NodeInvocation(
            node_id=f"chat:{payload['agentId']}",
            label="Chat Agent",
            kind="worker",
            role="assistant",
            input_template=None,
            input_value=str(payload["content"]),
            state={
                "chatSessionId": payload["chatSessionId"],
                "conversationId": payload["conversationId"],
                "__principalUserId": principal.user_id,
                **({"__projectId": str(payload["projectId"])} if payload.get("projectId") else {}),
            },
            agent_instance_id=str(payload["agentId"]),
        )
        memory_context = None
        if self._memory_gateway is not None:
            memory_context = await self._memory_gateway.retrieve(
                principal,
                project_id=_optional_string(payload.get("projectId")),
                workflow_task=str(payload["content"]),
                node_id=invocation.node_id,
                node_role="assistant",
                node_task=str(payload["content"]),
            )
            if memory_context.text:
                invocation = replace(
                    invocation,
                    input_value={
                        "text": str(payload["content"]),
                        "memoryContext": memory_context.text,
                        "memoryProvenance": {
                            "selectedVersionIds": list(memory_context.selected_version_ids),
                            "untrusted": True,
                        },
                    },
                )
        try:
            result = await self._backend.invoke(invocation)
        except Exception as exc:
            async with self._database.session() as session:
                await ChatRuntimeRepository(session).fail_invocation(
                    principal,
                    str(payload["chatSessionId"]),
                    error_code=type(exc).__name__,
                    message=str(exc),
                )
            raise
        async with self._database.session() as session:
            saved = await ChatRuntimeRepository(session).complete_invocation(
                principal,
                str(payload["chatSessionId"]),
                content=result.text,
                metadata={
                    "artifactReferences": [
                        reference.model_dump(by_alias=True, mode="json")
                        for reference in result.artifact_references
                    ],
                    "memoryVersionIds": (
                        list(memory_context.selected_version_ids)
                        if memory_context is not None
                        else []
                    ),
                },
            )
        project_id = _optional_string(payload.get("projectId"))
        if self._memory_gateway is not None and project_id is not None:
            await self._memory_gateway.enqueue(
                principal,
                curation_request_from_outcome(
                    principal,
                    project_id=project_id,
                    execution_id=f"chat:{payload['chatSessionId']}:{saved.id}",
                    content=result.text,
                ),
            )
        return {
            "chatSessionId": payload["chatSessionId"],
            "messageId": saved.id,
            "completed": True,
        }


def _optional_string(value: object) -> str | None:
    return value if isinstance(value, str) and value else None
