"""Database-backed workflow WebSocket replay and ordered live polling."""

from __future__ import annotations

import asyncio
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from sqlalchemy import select

from shrimpcrab.auth import AuthenticationError, JwtCodec
from shrimpcrab.chat.runtime import ChatAccessError, ChatRuntimeRepository
from shrimpcrab.config import JwtSettings
from shrimpcrab.persistence.control_plane import Agent, Conversation, Project
from shrimpcrab.persistence.database import Database
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.projection import WorkflowEventProjector
from shrimpcrab.workflow.retention import EventRetentionRepository
from shrimpcrab.workflow.runtime import WorkflowAccessError, WorkflowRuntimeRepository


@dataclass(frozen=True, slots=True)
class WorkflowSubscription:
    principal: Principal
    execution_id: str
    project_id: str | None
    conversation_id: str | None
    channel: str
    subscriber_id: str
    after_sequence: int


def create_workflow_socket_router(
    database: Database,
    *,
    jwt_settings: JwtSettings,
    poll_interval_seconds: float = 0.2,
) -> APIRouter:
    router = APIRouter()
    codec = JwtCodec(jwt_settings)

    @router.websocket("/ws")
    async def workflow_socket(websocket: WebSocket) -> None:
        channel = websocket.query_params.get("channel")
        if channel not in {None, "chat", "workflow"}:
            await _reject(websocket, code=4003, reason="Missing agent ID")
            return
        token = websocket.query_params.get("token")
        if token is None:
            await _reject(
                websocket,
                code=4001,
                reason="Missing authentication token",
            )
            return
        try:
            principal = codec.principal(token)
        except AuthenticationError:
            await _reject(websocket, code=4002, reason="Invalid token")
            return
        if channel != "workflow":
            await _chat_socket(database, websocket, principal)
            return
        execution_id = websocket.query_params.get("executionId")
        project_id = websocket.query_params.get("projectId")
        conversation_id = websocket.query_params.get("conversationId")
        cursor = _cursor(websocket.query_params.get("afterSequence"))
        subscription = WorkflowSubscription(
            principal=principal,
            execution_id=execution_id or "",
            project_id=project_id,
            conversation_id=conversation_id,
            channel=channel,
            subscriber_id=websocket.query_params.get("subscriberId") or uuid.uuid4().hex,
            after_sequence=cursor,
        )
        if execution_id or project_id or conversation_id:
            try:
                await _authorize(database, subscription)
            except WorkflowAccessError:
                await _reject(
                    websocket,
                    code=4004,
                    reason="Workflow not found or unauthorized",
                )
                return
        try:
            await websocket.accept()
        except RuntimeError:
            # The client aborted the handshake (e.g. dev StrictMode double
            # mount closes the first socket before the server accepts).
            return
        await websocket.send_json(
            {
                "type": "connected",
                "payload": {
                        "channel": subscription.channel,
                    "projectId": project_id,
                    "status": "ready",
                },
            }
        )
        last_sequence = cursor
        try:
            while True:
                if execution_id:
                    last_sequence = await _deliver(
                        database,
                        websocket,
                        subscription,
                        after_sequence=last_sequence,
                    )
                try:
                    text = await asyncio.wait_for(
                        websocket.receive_text(),
                        timeout=poll_interval_seconds,
                    )
                except TimeoutError:
                    continue
                try:
                    message = json.loads(text)
                except json.JSONDecodeError:
                    continue
                if isinstance(message, dict) and message.get("type") == "ping":
                    await websocket.send_json({"type": "pong"})
        except WebSocketDisconnect:
            return

    return router


async def _chat_socket(
    database: Database,
    websocket: WebSocket,
    principal: Principal,
) -> None:
    agent_id = websocket.query_params.get("agentId")
    if not agent_id:
        await _reject(websocket, code=4003, reason="Missing agent ID")
        return
    conversation_id = websocket.query_params.get("conversationId")
    async with database.session() as session:
        agent = await session.scalar(
            select(Agent).where(
                Agent.id == agent_id,
                Agent.user_id == principal.user_id,
            )
        )
        if agent is None:
            await _reject(
                websocket,
                code=4004,
                reason="Agent not found or unauthorized",
            )
            return
        conversation = None
        if conversation_id is not None:
            conversation = await session.scalar(
                select(Conversation).where(
                    Conversation.id == conversation_id,
                    Conversation.user_id == principal.user_id,
                    Conversation.agent_id == agent_id,
                )
            )
            if conversation is None:
                await _reject(
                    websocket,
                    code=4005,
                    reason="Conversation not found or unauthorized",
                )
                return
        agent_name = agent.name
        entrypoint = agent.manifest.get("entrypoint")
        entrypoint_type = (
            entrypoint.get("type") if isinstance(entrypoint, dict) else None
        )
        platform = (
            entrypoint_type
            if entrypoint_type
            in {"openclaw", "codex", "claude-code", "opencode", "hermes"}
            else None
        )
        session_id = conversation.session_id if conversation is not None else None
    await websocket.accept()
    await websocket.send_json(
        {
            "type": "connected",
            "payload": {
                "agentId": agent_id,
                "agentName": agent_name,
                "platform": platform,
                "conversationId": conversation_id,
                "sessionId": session_id,
                "status": "ready",
            },
        }
    )
    replay_cursor = _cursor(websocket.query_params.get("afterSequence"))
    if session_id:
        replay_cursor = await _replay_chat(
            database,
            websocket,
            principal,
            session_id,
            after_sequence=replay_cursor,
        )
    try:
        while True:
            if session_id:
                replay_cursor = await _replay_chat(
                    database,
                    websocket,
                    principal,
                    session_id,
                    after_sequence=replay_cursor,
                )
            try:
                text = await asyncio.wait_for(
                    websocket.receive_text(),
                    timeout=0.2,
                )
            except TimeoutError:
                continue
            try:
                message = json.loads(text)
            except json.JSONDecodeError:
                await websocket.send_json(
                    {"type": "error", "payload": "Invalid message format"}
                )
                continue
            if not isinstance(message, dict):
                await websocket.send_json(
                    {"type": "error", "payload": "Invalid message format"}
                )
                continue
            message_type = message.get("type")
            payload = message.get("payload")
            if message_type == "ping":
                await websocket.send_json({"type": "pong"})
                continue
            try:
                if message_type == "start":
                    conversation_id, session_id = await _start_chat(
                        database,
                        principal,
                        agent_id=agent_id,
                        conversation_id=conversation_id,
                        payload=payload,
                    )
                    await websocket.send_json(
                        {
                            "type": "session_started",
                            "payload": {
                                "sessionId": session_id,
                                "conversationId": conversation_id,
                                "agentId": agent_id,
                            },
                        }
                    )
                elif message_type == "message":
                    if session_id is None:
                        conversation_id, session_id = await _start_chat(
                            database,
                            principal,
                            agent_id=agent_id,
                            conversation_id=conversation_id,
                            payload=payload,
                        )
                    content = _chat_content(payload)
                    if not content.strip():
                        raise ValueError("Empty message")
                    async with database.session() as session:
                        saved, job_id = await ChatRuntimeRepository(
                            session
                        ).submit_message(
                            principal,
                            session_id,
                            content=content,
                        )
                    await websocket.send_json(
                        {
                            "type": "message_saved",
                            "payload": {
                                "messageId": saved.id,
                                "conversationId": conversation_id,
                                "sessionId": session_id,
                                "jobId": job_id,
                            },
                        }
                    )
                elif message_type == "stop":
                    if session_id is not None:
                        async with database.session() as session:
                            await ChatRuntimeRepository(session).stop(
                                principal,
                                session_id,
                            )
                    await websocket.send_json(
                        {
                            "type": "session_stopped",
                            "payload": {
                                "agentId": agent_id,
                                "conversationId": conversation_id,
                                "sessionId": session_id,
                            },
                        }
                    )
                else:
                    await websocket.send_json(
                        {"type": "error", "payload": "Unknown message type"}
                    )
            except (ChatAccessError, ValueError) as exc:
                await websocket.send_json({"type": "error", "payload": str(exc)})
    except WebSocketDisconnect:
        return


async def _reject(websocket: WebSocket, *, code: int, reason: str) -> None:
    """Complete the handshake so legacy clients receive the application close code."""
    await websocket.accept()
    await websocket.close(code=code, reason=reason)


async def _start_chat(
    database: Database,
    principal: Principal,
    *,
    agent_id: str,
    conversation_id: str | None,
    payload: object,
) -> tuple[str, str]:
    payload_record = payload if isinstance(payload, dict) else {}
    requested = payload_record.get("conversationId")
    resolved_id = requested if isinstance(requested, str) and requested else conversation_id
    async with database.session() as session:
        conversation = None
        if resolved_id is not None:
            conversation = await session.scalar(
                select(Conversation).where(
                    Conversation.id == resolved_id,
                    Conversation.user_id == principal.user_id,
                    Conversation.agent_id == agent_id,
                )
            )
        if resolved_id is not None and conversation is None:
            raise ChatAccessError("Conversation not found or unauthorized")
        if conversation is None:
            now = datetime.now(UTC)
            title = payload_record.get("title")
            conversation = Conversation(
                id=uuid.uuid4().hex,
                user_id=principal.user_id,
                agent_id=agent_id,
                project_id=(
                    payload_record.get("projectId")
                    if isinstance(payload_record.get("projectId"), str)
                    else None
                ),
                title=(
                    title[:80]
                    if isinstance(title, str) and title.strip()
                    else "新对话"
                ),
                last_message="",
                message_count=0,
                is_pinned=False,
                is_archived=False,
                created_at=now,
                updated_at=now,
            )
            session.add(conversation)
            await session.flush()
        chat = await ChatRuntimeRepository(session).start(principal, conversation)
        return conversation.id, chat.id


async def _replay_chat(
    database: Database,
    websocket: WebSocket,
    principal: Principal,
    session_id: str,
    *,
    after_sequence: int,
) -> int:
    current = after_sequence
    async with database.session() as session:
        events = await ChatRuntimeRepository(session).replay(
            principal,
            session_id,
            after_sequence=after_sequence,
        )
        for event in events:
            event_type = {
                "agent.output": "agent_output",
                "invocation.completed": "agent_complete",
                "invocation.error": "error",
            }.get(event.type, "chat_event")
            await websocket.send_json(
                {
                    "type": event_type,
                    "payload": {
                        "id": event.id,
                        "type": event.type,
                        "conversationId": event.conversation_id,
                        "sequence": event.sequence,
                        "data": event.payload,
                    },
                    "cursor": {
                        "conversationId": event.conversation_id,
                        "afterSequence": event.sequence,
                    },
                }
            )
            current = event.sequence
    return current


def _chat_content(payload: object) -> str:
    if isinstance(payload, str):
        return payload
    if isinstance(payload, dict):
        content = payload.get("content")
        if isinstance(content, str):
            return content
    return ""


async def _authorize(database: Database, subscription: WorkflowSubscription) -> None:
    async with database.session() as session:
        if subscription.channel != "workflow":
            raise WorkflowAccessError("unsupported subscription channel")
        if subscription.project_id is not None:
            project = await session.scalar(
                select(Project).where(
                    Project.id == subscription.project_id,
                    Project.user_id == subscription.principal.user_id,
                )
            )
            if project is None:
                raise WorkflowAccessError("workflow project is not authorized")
        conversation = None
        if subscription.conversation_id is not None:
            conversation = await session.scalar(
                select(Conversation).where(
                    Conversation.id == subscription.conversation_id,
                    Conversation.user_id == subscription.principal.user_id,
                )
            )
            if conversation is None:
                raise WorkflowAccessError("workflow conversation is not authorized")
            if (
                subscription.project_id is not None
                and conversation.project_id != subscription.project_id
            ):
                raise WorkflowAccessError("conversation project does not match subscription")
        if subscription.execution_id:
            execution = await WorkflowRuntimeRepository(session).get_execution(
                subscription.principal,
                subscription.execution_id,
            )
            if (
                subscription.project_id is not None
                and execution.project_id != subscription.project_id
            ):
                raise WorkflowAccessError("workflow project does not match subscription")
            execution_conversation = execution.input.get("conversationId")
            if (
                subscription.conversation_id is not None
                and execution_conversation != subscription.conversation_id
            ):
                raise WorkflowAccessError(
                    "workflow conversation does not match subscription"
                )
            await EventRetentionRepository(session).register(
                subscription.principal,
                channel=subscription.channel,
                stream_id=subscription.execution_id,
                subscriber_id=subscription.subscriber_id,
                after_sequence=subscription.after_sequence,
                project_id=execution.project_id,
                conversation_id=subscription.conversation_id,
            )


async def _deliver(
    database: Database,
    websocket: WebSocket,
    subscription: WorkflowSubscription,
    *,
    after_sequence: int,
) -> int:
    current = after_sequence
    async with database.session() as session:
        runtime = WorkflowRuntimeRepository(session)
        projector = WorkflowEventProjector(session)
        events = await runtime.replay_events(
            subscription.principal,
            subscription.execution_id,
            after_sequence=after_sequence,
        )
        for event in events:
            delta = await projector.project(subscription.principal, event)
            await websocket.send_json(
                {
                    "type": "workflow_event",
                    "payload": delta.model_dump(by_alias=True, mode="json"),
                    "cursor": {
                        "executionId": subscription.execution_id,
                        "afterSequence": event.sequence,
                    },
                }
            )
            current = event.sequence
        if events:
            await EventRetentionRepository(session).register(
                subscription.principal,
                channel=subscription.channel,
                stream_id=subscription.execution_id,
                subscriber_id=subscription.subscriber_id,
                after_sequence=current,
                project_id=subscription.project_id,
                conversation_id=subscription.conversation_id,
            )
    return current


def _cursor(raw: str | None) -> int:
    if raw is None:
        return 0
    try:
        return max(0, int(raw))
    except ValueError:
        return 0
