"""Durable Feishu event bridge for Agent and Team Workflows.

The HTTP callback only authenticates and enqueues durable work.  Workflow
execution and Feishu replies are handled by the workflow worker so a web
process restart cannot lose an accepted Feishu event.
"""

# Chinese user-facing reply strings intentionally use full-width punctuation.
# ruff's ambiguous-unicode rule is not useful for these localized messages.
# ruff: noqa: RUF001

from __future__ import annotations

import hashlib
import hmac
import json
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from shrimpcrab.config import EncryptionSettings
from shrimpcrab.persistence.control_plane import Agent, Integration, Team
from shrimpcrab.persistence.crypto import EncryptedEnvelope, EnvelopeCipher
from shrimpcrab.persistence.jobs import JobRepository
from shrimpcrab.persistence.workflow_models import WorkflowExecution, WorkflowInterrupt
from shrimpcrab.principal import Principal
from shrimpcrab.workflow.compiler import WorkflowCompiler
from shrimpcrab.workflow.dsl_validation import DslValidationError
from shrimpcrab.workflow.results import NodeResultEnvelope
from shrimpcrab.workflow.runtime import (
    TERMINAL_STATUSES,
    ExecutionStatus,
    WorkflowRuntimeRepository,
)

Scope = Literal["agent", "team"]
FEISHU_QUEUE = "workflow"
_TOKEN_CACHE: dict[str, tuple[str, float]] = {}


class _NoopExecutor:
    async def execute(self, _invocation: Any) -> NodeResultEnvelope:
        raise RuntimeError("DSL validation only")


@dataclass(frozen=True, slots=True)
class FeishuEvent:
    event_id: str
    message_id: str
    chat_id: str
    sender_id: str
    text: str
    thread_id: str | None = None


class FeishuWorkflowBridge:
    """Own callback verification, workflow creation, and reply jobs."""

    def __init__(self, database: Any, encryption_settings: EncryptionSettings) -> None:
        self.database = database
        key = hashlib.sha256(encryption_settings.master_key.get_secret_value().encode()).digest()
        self.cipher = EnvelopeCipher(
            {encryption_settings.active_key_id: key},
            active_key_id=encryption_settings.active_key_id,
        )

    async def accept_callback(
        self,
        session: AsyncSession,
        *,
        scope: str,
        subject_id: str,
        token: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        normalized_scope = self._scope(scope)
        row = await self._integration(session, normalized_scope, subject_id, lock=True)
        if row is None or not row.enabled:
            raise ValueError("飞书接入不存在或已禁用")
        expected = (
            self._optional_secret(
                row.encrypted_verification_token,
                row,
                "verification-token",
            )
            or row.id
        )
        if not hmac.compare_digest(expected, token):
            raise PermissionError("无效的飞书回调令牌")
        if isinstance(payload.get("encrypt"), str) and payload["encrypt"].strip():
            raise ValueError("当前接入暂不启用飞书事件加密，请在飞书后台将 Encrypt Key 留空")
        header = payload.get("header")
        if isinstance(header, dict):
            configured_verification = self._optional_secret(
                row.encrypted_verification_token,
                row,
                "verification-token",
            )
            received_verification = _string(header.get("token")) or _string(payload.get("token"))
            if configured_verification and received_verification != configured_verification:
                raise PermissionError("飞书 Verification Token 校验失败")
        challenge = payload.get("challenge")
        if isinstance(challenge, str) and challenge:
            return {"challenge": challenge}
        event = _parse_event(payload)
        if event is None:
            return {"ok": True, "accepted": True, "ignored": True, "reason": "非文本消息事件"}
        return await self._accept_event(session, row, event)

    async def accept_event(
        self,
        session: AsyncSession,
        *,
        integration_id: str,
        event: FeishuEvent,
    ) -> dict[str, Any]:
        """Accept a normalized event from the WebSocket channel gateway.

        The gateway deliberately shares this path with the HTTP callback.  It
        means transport-specific concerns (WebSocket reconnects and webhook
        challenge verification) do not duplicate Workflow creation logic.
        """

        row = await session.scalar(
            select(Integration).where(
                Integration.id == integration_id,
                Integration.provider == "feishu",
            )
        )
        if row is None or not row.enabled:
            return {"ok": True, "accepted": True, "ignored": True, "reason": "接入已禁用"}
        return await self._accept_event(session, row, event)

    async def _accept_event(
        self,
        session: AsyncSession,
        row: Integration,
        event: FeishuEvent,
    ) -> dict[str, Any]:
        if row.chat_id and row.chat_id != event.chat_id:
            return {"ok": True, "accepted": True, "ignored": True, "reason": "chatId 不匹配"}
        principal = Principal(row.user_id)
        command = _approval_command(event.text)
        normalized_scope = self._scope(row.scope)
        if normalized_scope == "team" and command is not None:
            handled = await self._respond_to_pending(
                session,
                principal,
                event,
                command,
            )
            if handled is not None:
                return handled

        dsl = await self._resolve_dsl(session, normalized_scope, row.subject_id, row)
        if dsl is None:
            await self._enqueue_reply(
                session,
                principal,
                row.id,
                event.message_id,
                "当前接入没有可执行的 Workflow DSL，请先在平台保存团队工作流。",
            )
            return {
                "ok": True,
                "accepted": True,
                "ignored": True,
                "reason": "workflow_not_configured",
            }
        try:
            graph = WorkflowCompiler(_NoopExecutor()).parse(dsl)
        except (DslValidationError, ValueError) as exc:
            await self._enqueue_reply(
                session,
                principal,
                row.id,
                event.message_id,
                f"Workflow DSL 校验失败：{str(exc)[:500]}",
            )
            return {"ok": True, "accepted": True, "ignored": True, "reason": "invalid_workflow"}

        canonical_ir = json.loads(graph.canonical_json())
        idempotency_key = f"feishu:{row.id}:{event.event_id}"
        architecture_id = row.subject_id if normalized_scope == "team" else None
        creation = await WorkflowRuntimeRepository(session).create_execution(
            principal,
            dsl=dsl,
            normalized_ir=canonical_ir,
            input_value={
                "task": event.text,
                "architectureId": architecture_id,
                "conversationId": _conversation_id(row.id, event),
                "feishu": {
                    "integrationId": row.id,
                    "eventId": event.event_id,
                    "messageId": event.message_id,
                    "chatId": event.chat_id,
                    "senderId": event.sender_id,
                    "threadId": event.thread_id,
                },
            },
            idempotency_key=idempotency_key,
            timeout_seconds=graph.timeout_sec,
        )
        if creation.created:
            await self._enqueue_reply(
                session,
                principal,
                row.id,
                event.message_id,
                f"已收到，Workflow 已开始执行。执行 ID：{creation.execution.id}",
            )
            await JobRepository(session).enqueue(
                principal,
                queue=FEISHU_QUEUE,
                kind="feishu.workflow.reply",
                payload={
                    "integrationId": row.id,
                    "executionId": creation.execution.id,
                    "messageId": event.message_id,
                },
                max_attempts=3,
                available_at=datetime.now(UTC) + timedelta(seconds=1),
            )
        return {
            "ok": True,
            "accepted": True,
            "executionId": creation.execution.id,
            "duplicate": not creation.created,
        }

    async def handle_job(self, principal: Principal, payload: dict[str, Any]) -> dict[str, Any]:
        kind = str(payload.get("kind") or "")
        if kind == "feishu.reply":
            text = str(payload.get("text") or "")
            await self._send_reply_for_job(principal, payload, text)
            return {"replied": True}
        if kind != "feishu.workflow.reply":
            raise ValueError(f"unsupported Feishu job kind: {kind}")
        async with self.database.session() as session:
            execution = await session.scalar(
                select(WorkflowExecution).where(
                    WorkflowExecution.id == str(payload["executionId"]),
                    WorkflowExecution.tenant_id == principal.user_id,
                )
            )
            if execution is None:
                return {"replied": False, "reason": "execution_missing"}
            if (
                execution.status not in TERMINAL_STATUSES
                and execution.status != ExecutionStatus.INTERRUPTED
            ):
                await JobRepository(session).enqueue(
                    principal,
                    queue=FEISHU_QUEUE,
                    kind="feishu.workflow.reply",
                    payload=dict(payload),
                    max_attempts=3,
                    available_at=datetime.now(UTC) + timedelta(seconds=2),
                )
                return {"replied": False, "rescheduled": True}
            text = await self._execution_reply(session, execution)
            await self._send_reply_for_job(principal, payload, text)
            return {"replied": True, "status": str(execution.status)}

    async def _send_reply_for_job(
        self,
        principal: Principal,
        payload: dict[str, Any],
        text: str,
    ) -> None:
        message_id = str(payload.get("messageId") or "")
        if not message_id:
            return
        async with self.database.session() as session:
            row = await session.scalar(
                select(Integration).where(
                    Integration.id == str(payload["integrationId"]),
                    Integration.user_id == principal.user_id,
                    Integration.provider == "feishu",
                    Integration.enabled.is_(True),
                )
            )
            if row is None:
                return
            app_secret = self._decrypt(row.encrypted_app_secret, row, "app-secret")
            app_id = row.app_id
        token = await self._tenant_access_token(app_id, app_secret)
        body = {
            "msg_type": "text",
            "content": json.dumps({"text": _truncate(text)}, ensure_ascii=False),
        }
        async with httpx.AsyncClient(timeout=15) as client:
            response = await client.post(
                f"https://open.feishu.cn/open-apis/im/v1/messages/{message_id}/reply",
                headers={"Authorization": f"Bearer {token}"},
                json=body,
            )
        data = response.json()
        if response.status_code >= 400 or int(data.get("code", 0) or 0) != 0:
            raise RuntimeError(
                f"飞书回复失败：HTTP {response.status_code}, code={data.get('code')}"
            )

    async def _tenant_access_token(self, app_id: str, app_secret: str) -> str:
        now = time.time()
        cached = _TOKEN_CACHE.get(app_id)
        if cached and cached[1] > now + 60:
            return cached[0]
        async with httpx.AsyncClient(timeout=15) as client:
            response = await client.post(
                "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal",
                json={"app_id": app_id, "app_secret": app_secret},
            )
        data = response.json()
        token = _string(data.get("tenant_access_token"))
        if response.status_code >= 400 or int(data.get("code", 0) or 0) != 0 or not token:
            raise RuntimeError(
                "获取飞书 tenant_access_token 失败："
                f"HTTP {response.status_code}, code={data.get('code')}"
            )
        expire = int(data.get("expire") or 7200)
        _TOKEN_CACHE[app_id] = (token, now + max(60, expire - 60))
        return token

    async def _execution_reply(self, session: AsyncSession, execution: WorkflowExecution) -> str:
        if execution.status == ExecutionStatus.INTERRUPTED:
            interrupt = await session.scalar(
                select(WorkflowInterrupt).where(
                    WorkflowInterrupt.execution_id == execution.id,
                    WorkflowInterrupt.status == "pending",
                )
            )
            prompt = interrupt.prompt if interrupt else "需要人工审批"
            return (
                f"Workflow 需要人工审批：{prompt}\n"
                f"执行 ID：{execution.id}\n回复“批准”或“拒绝”继续。"
            )
        if execution.status == ExecutionStatus.SUCCEEDED:
            result = execution.final_result or {}
            text = result.get("text") or result.get("output") or "Workflow 已完成。"
            return f"Workflow 执行完成：\n{text!s}\n\n执行 ID：{execution.id}"
        return (
            f"Workflow 执行失败（{execution.status}）："
            f"{execution.error_detail or '未知错误'}\n执行 ID：{execution.id}"
        )

    async def _respond_to_pending(
        self,
        session: AsyncSession,
        principal: Principal,
        event: FeishuEvent,
        approved: bool,
    ) -> dict[str, Any] | None:
        executions = list(
            (
                await session.scalars(
                    select(WorkflowExecution)
                    .where(
                        WorkflowExecution.tenant_id == principal.user_id,
                        WorkflowExecution.status == ExecutionStatus.INTERRUPTED,
                    )
                    .order_by(WorkflowExecution.created_at.desc())
                    .limit(25)
                )
            ).all()
        )
        for execution in executions:
            metadata = execution.input.get("feishu") if isinstance(execution.input, dict) else None
            if not isinstance(metadata, dict) or metadata.get("chatId") != event.chat_id:
                continue
            interrupt = await session.scalar(
                select(WorkflowInterrupt).where(
                    WorkflowInterrupt.execution_id == execution.id,
                    WorkflowInterrupt.status == "pending",
                )
            )
            if interrupt is None:
                continue
            await WorkflowRuntimeRepository(session).respond_interrupt(
                principal,
                interrupt.id,
                response={
                    "approved": approved,
                    "comment": f"Feishu: {'批准' if approved else '拒绝'}",
                },
            )
            await JobRepository(session).enqueue(
                principal,
                queue=FEISHU_QUEUE,
                kind="feishu.workflow.reply",
                payload={
                    "integrationId": metadata.get("integrationId"),
                    "executionId": execution.id,
                    "messageId": event.message_id,
                },
                max_attempts=3,
                available_at=datetime.now(UTC) + timedelta(seconds=1),
            )
            return {"ok": True, "accepted": True, "executionId": execution.id, "approval": approved}
        return None

    async def _resolve_dsl(
        self,
        session: AsyncSession,
        scope: Scope,
        subject_id: str,
        row: Integration,
    ) -> dict[str, Any] | None:
        if scope == "agent":
            agent = await session.scalar(
                select(Agent).where(
                    Agent.id == subject_id,
                    Agent.user_id == row.user_id,
                    Agent.status != "archived",
                )
            )
            if agent is None:
                return None
            return {
                "schemaVersion": "1.0",
                "name": f"Feishu Agent: {agent.name}",
                "entryNodeId": "start",
                "nodes": [
                    {"id": "start", "type": "start", "label": "Feishu Input"},
                    {
                        "id": "agent",
                        "type": "agent",
                        "label": agent.name,
                        "kind": "worker",
                        "agentInstanceId": agent.id,
                        "inputTemplate": "{{upstream_outputs}}",
                    },
                    {"id": "end", "type": "end", "label": "Feishu Output"},
                ],
                "edges": [
                    {"id": "e1", "from": "start", "to": "agent"},
                    {"id": "e2", "from": "agent", "to": "end"},
                ],
                "execution": {"mode": "dag", "maxConcurrency": 1, "timeoutSec": 600},
            }
        team = await session.scalar(
            select(Team).where(
                Team.id == subject_id,
                Team.user_id == row.user_id,
                Team.status != "archived",
            )
        )
        if team is None:
            return None
        manifest = team.manifest if isinstance(team.manifest, dict) else {}
        dsl = manifest.get("workflowDsl") or manifest.get("workflow_dsl")
        return dict(dsl) if isinstance(dsl, dict) else None

    async def _enqueue_reply(
        self,
        session: AsyncSession,
        principal: Principal,
        integration_id: str,
        message_id: str,
        text: str,
    ) -> None:
        await JobRepository(session).enqueue(
            principal,
            queue=FEISHU_QUEUE,
            kind="feishu.reply",
            payload={
                "kind": "feishu.reply",
                "integrationId": integration_id,
                "messageId": message_id,
                "text": text,
            },
            max_attempts=3,
        )

    async def _integration(
        self,
        session: AsyncSession,
        scope: Scope,
        subject_id: str,
        *,
        lock: bool = False,
    ) -> Integration | None:
        statement = select(Integration).where(
            Integration.provider == "feishu",
            Integration.scope == scope,
            Integration.subject_id == subject_id,
        )
        if lock:
            statement = statement.with_for_update()
        return cast("Integration | None", await session.scalar(statement))

    def _optional_secret(self, value: bytes | None, row: Integration, field: str) -> str | None:
        return self._decrypt(value, row, field) if value else None

    def _decrypt(self, value: bytes, row: Integration, field: str) -> str:
        with self.cipher.decrypt(
            EncryptedEnvelope.from_bytes(value),
            context=f"integration:{row.user_id}:{row.id}:{field}",
        ) as secret:
            return bytes(secret.buffer).decode()

    @staticmethod
    def _scope(value: str) -> Scope:
        if value not in {"agent", "team"}:
            raise ValueError("scope 必须是 agent 或 team")
        return value  # type: ignore[return-value]


def _parse_event(payload: dict[str, Any]) -> FeishuEvent | None:
    header = _as_dict(payload.get("header"))
    event = _as_dict(payload.get("event"))
    message = _as_dict(event.get("message"))
    event_type = _string(header.get("event_type")) or _string(payload.get("type"))
    if event_type and event_type != "im.message.receive_v1":
        return None
    if not message:
        return None
    raw_content = _string(message.get("content"))
    if not raw_content:
        return None
    try:
        content = json.loads(raw_content)
        text = _string(content.get("text")) if isinstance(content, dict) else raw_content
    except json.JSONDecodeError:
        text = raw_content
    text = " ".join(text.split())
    if not text:
        return None
    sender = _as_dict(event.get("sender"))
    sender_id = _as_dict(sender.get("sender_id"))
    return FeishuEvent(
        event_id=_string(header.get("event_id"))
        or _string(message.get("message_id"))
        or uuid.uuid4().hex,
        message_id=_string(message.get("message_id")),
        chat_id=_string(message.get("chat_id"))
        or _string(sender_id.get("open_id"))
        or "feishu-chat",
        sender_id=_string(sender_id.get("open_id")) or _string(sender_id.get("user_id")),
        text=text,
        thread_id=_string(message.get("thread_id")) or None,
    )


def _approval_command(text: str) -> bool | None:
    normalized = text.strip().lower()
    if normalized in {"批准", "同意", "approve", "approved", "/approve"}:
        return True
    if normalized in {"拒绝", "不同意", "reject", "rejected", "/reject"}:
        return False
    return None


def _string(value: Any) -> str:
    return value.strip() if isinstance(value, str) else ""


def _as_dict(value: Any) -> dict[str, Any]:
    return cast("dict[str, Any]", value) if isinstance(value, dict) else {}


def _truncate(value: str, limit: int = 5000) -> str:
    return value if len(value) <= limit else value[: limit - 3] + "..."


def _conversation_id(integration_id: str, event: FeishuEvent) -> str:
    """Build an OpenClaw-style stable session key for a Feishu thread."""

    thread = event.thread_id or event.chat_id
    return f"feishu:{integration_id}:{event.chat_id}:{thread}"
