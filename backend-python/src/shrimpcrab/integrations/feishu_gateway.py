"""Feishu WebSocket channel gateway.

This role follows the OpenClaw shape: a long-lived channel process owns the
Feishu connection, normalizes inbound messages, and hands them to the durable
Workflow bridge.  It intentionally does not execute a Workflow in the
WebSocket callback, so reconnects and worker restarts cannot lose accepted
events.
"""

from __future__ import annotations

import asyncio
import logging
import multiprocessing as mp
import queue
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from lark_channel import (  # type: ignore[import-untyped]
    FeishuChannel,
    InboundMessage,
    TransportConfig,
)
from sqlalchemy import select

from shrimpcrab.config import EncryptionSettings, FeishuSettings
from shrimpcrab.integrations.feishu import FeishuEvent, FeishuWorkflowBridge
from shrimpcrab.persistence.control_plane import Integration
from shrimpcrab.persistence.database import Database

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class FeishuConnectionSpec:
    """Decrypted connection material needed by one channel instance."""

    integration_id: str
    app_id: str
    app_secret: str
    encrypt_key: str | None
    verification_token: str | None
    updated_at: datetime


@dataclass(slots=True)
class _ChannelHandle:
    spec: FeishuConnectionSpec
    process: Any
    events: Any
    stop: asyncio.Event
    task: asyncio.Task[None]
    ready: bool = False
    last_error: str | None = None


class FeishuGatewayService:
    """Reconcile enabled integrations into resilient Feishu WS channels."""

    def __init__(
        self,
        database: Database,
        *,
        encryption_settings: EncryptionSettings,
        feishu_settings: FeishuSettings,
        bridge: FeishuWorkflowBridge | None = None,
    ) -> None:
        self.database = database
        self.settings = feishu_settings
        self.bridge = bridge or FeishuWorkflowBridge(database, encryption_settings)
        self._stop = asyncio.Event()
        self._handles: dict[str, _ChannelHandle] = {}

    async def run(self) -> None:
        """Keep the channel set in sync with durable integration settings."""

        if not self.settings.websocket_enabled:
            logger.info("feishu websocket gateway disabled by configuration")
            return
        while not self._stop.is_set():
            try:
                await self._reconcile()
            except asyncio.CancelledError:
                raise
            except Exception:
                # A transient database outage must not take down the workflow
                # worker. The next reconciliation will retry safely.
                logger.exception("feishu websocket reconciliation failed")
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=self.settings.reconcile_seconds)

    def stop(self) -> None:
        self._stop.set()

    async def close(self) -> None:
        """Stop every SDK client and wait for its reconnect task to exit."""

        self.stop()
        handles = list(self._handles.values())
        self._handles.clear()
        for handle in handles:
            handle.stop.set()
        for handle in handles:
            handle.task.cancel()
        for handle in handles:
            await asyncio.to_thread(_stop_process, handle.process)
        for handle in handles:
            with suppress(asyncio.CancelledError):
                await handle.task

    async def snapshot(self) -> dict[str, Any]:
        """Return safe operational status without exposing app credentials."""

        return {
            "enabled": self.settings.websocket_enabled,
            "connections": [
                {
                    "integrationId": integration_id,
                    "appId": handle.spec.app_id,
                    "status": (
                        "stopping"
                        if handle.stop.is_set()
                        else "running"
                        if handle.process.is_alive()
                        else "failed"
                    ),
                    "ready": handle.ready,
                    "lastError": handle.last_error,
                }
                for integration_id, handle in self._handles.items()
            ],
        }

    async def _reconcile(self) -> None:
        specs = await self._load_specs()
        desired = {spec.integration_id: spec for spec in specs}

        for integration_id in tuple(self._handles):
            handle = self._handles[integration_id]
            spec = desired.get(integration_id)
            if (
                spec is None
                or spec.updated_at != handle.spec.updated_at
                or not handle.process.is_alive()
            ):
                await self._remove(integration_id)

        for spec in specs:
            if spec.integration_id not in self._handles:
                await self._add(spec)

    async def _load_specs(self) -> list[FeishuConnectionSpec]:
        async with self.database.session() as session:
            rows = list(
                (
                    await session.scalars(
                        select(Integration)
                        .where(
                            Integration.provider == "feishu",
                            Integration.enabled.is_(True),
                        )
                        .order_by(Integration.updated_at.asc())
                    )
                ).all()
            )
            specs: list[FeishuConnectionSpec] = []
            for row in rows:
                try:
                    app_secret = self.bridge._decrypt(row.encrypted_app_secret, row, "app-secret")
                    verification_token = self.bridge._optional_secret(
                        row.encrypted_verification_token, row, "verification-token"
                    )
                    # The legacy field is named webhook_secret. It is also the
                    # encrypted Encrypt Key used by Feishu WS subscriptions.
                    encrypt_key = self.bridge._optional_secret(
                        row.encrypted_webhook_secret, row, "webhook-secret"
                    )
                except Exception:
                    logger.exception(
                        "feishu integration credentials could not be decrypted",
                        extra={"integration_id": row.id},
                    )
                    continue
                specs.append(
                    FeishuConnectionSpec(
                        integration_id=row.id,
                        app_id=row.app_id,
                        app_secret=app_secret,
                        encrypt_key=encrypt_key,
                        verification_token=verification_token,
                        updated_at=row.updated_at,
                    )
                )
            return specs

    async def _add(self, spec: FeishuConnectionSpec) -> None:
        stop = asyncio.Event()
        context = mp.get_context("spawn")
        events = context.Queue(maxsize=1000)
        process = context.Process(
            target=_run_channel_process,
            args=(spec, events),
            name=f"feishu-ws-{spec.integration_id}",
            daemon=True,
        )
        process.start()
        task = asyncio.create_task(
            self._consume_events(spec.integration_id, events, stop),
            name=f"feishu-ws-{spec.integration_id}",
        )
        self._handles[spec.integration_id] = _ChannelHandle(spec, process, events, stop, task)
        logger.info(
            "feishu websocket channel starting",
            extra={"integration_id": spec.integration_id, "app_id": spec.app_id},
        )

    async def _remove(self, integration_id: str) -> None:
        handle = self._handles.pop(integration_id, None)
        if handle is None:
            return
        handle.stop.set()
        handle.task.cancel()
        with suppress(asyncio.CancelledError):
            await handle.task
        await asyncio.to_thread(_stop_process, handle.process)
        logger.info(
            "feishu websocket channel stopped",
            extra={"integration_id": integration_id},
        )

    async def _consume_events(
        self,
        integration_id: str,
        events: Any,
        stop: asyncio.Event,
    ) -> None:
        while not stop.is_set():
            try:
                payload = await asyncio.to_thread(events.get, True, 1.0)
                if not isinstance(payload, dict):
                    continue
                if payload.get("type") == "ready":
                    handle = self._handles.get(integration_id)
                    if handle is not None:
                        handle.ready = True
                        handle.last_error = None
                    continue
                if payload.get("type") == "error":
                    handle = self._handles.get(integration_id)
                    error_text = str(payload.get("error") or "unknown")
                    if handle is not None:
                        handle.ready = False
                        handle.last_error = error_text[:500]
                    logger.warning(
                        "feishu websocket channel error",
                        extra={
                            "integration_id": integration_id,
                            "error": error_text,
                        },
                    )
                    continue
                if payload.get("type") == "message":
                    await self._on_message(integration_id, payload.get("message") or {})
            except queue.Empty:
                continue
            except asyncio.CancelledError:
                raise
            except Exception as error:
                logger.warning(
                    "feishu websocket event consumer failed",
                    extra={
                        "integration_id": integration_id,
                        "error": str(error),
                    },
                )

    async def _on_message(
        self, integration_id: str, message: InboundMessage | dict[str, Any]
    ) -> None:
        if isinstance(message, dict):
            message_id = str(message.get("id") or "")
            text = str(message.get("text") or "").strip()
            chat_id = str(message.get("chatId") or "")
            thread_id = str(message.get("threadId") or "") or None
            sender_id = str(message.get("senderId") or "")
        else:
            message_id = message.id
            text = message.content_text.strip()
            chat_id = message.conversation.chat_id
            thread_id = message.conversation.thread_id
            sender_id = message.sender.open_id
        if not text:
            return
        event = FeishuEvent(
            event_id=message_id,
            message_id=message_id,
            chat_id=chat_id,
            sender_id=sender_id,
            text=text,
            thread_id=thread_id,
        )
        try:
            async with self.database.session() as session:
                result = await self.bridge.accept_event(
                    session,
                    integration_id=integration_id,
                    event=event,
                )
            logger.info(
                "feishu websocket message accepted",
                extra={
                    "integration_id": integration_id,
                    "message_id": message_id,
                    "execution_id": result.get("executionId"),
                    "duplicate": result.get("duplicate", False),
                },
            )
        except Exception:
            # SDK callbacks are isolated from the WS receive loop. The DB job
            # and idempotency key remain the source of truth for retries.
            logger.exception(
                "feishu websocket message handling failed",
                extra={"integration_id": integration_id, "message_id": message_id},
            )


def _run_channel_process(spec: FeishuConnectionSpec, events: Any) -> None:
    """Run exactly one SDK client in an isolated process.

    The Feishu SDK keeps its WebSocket event loop at module scope. Isolating
    each configured app prevents multiple integrations from contending for
    that loop while preserving OpenClaw-style multi-account operation.
    """

    async def run() -> None:
        def publish(payload: dict[str, Any]) -> None:
            try:
                events.put_nowait(payload)
            except (queue.Full, BrokenPipeError, EOFError):
                logger.warning("feishu websocket event queue is full or closed")

        def on_message(message: InboundMessage) -> None:
            publish(
                {
                    "type": "message",
                    "message": {
                        "id": message.id,
                        "chatId": message.conversation.chat_id,
                        "threadId": message.conversation.thread_id,
                        "senderId": message.sender.open_id,
                        "text": message.content_text,
                    },
                }
            )

        backoff = 1.0
        while True:
            channel = FeishuChannel(
                app_id=spec.app_id,
                app_secret=spec.app_secret,
                encrypt_key=spec.encrypt_key,
                verification_token=spec.verification_token,
                transport=TransportConfig(kind="ws", auto_reconnect=True),
            )
            channel.on("message", on_message)
            channel.on(
                "error",
                lambda error: publish({"type": "error", "error": str(error)}),
            )
            try:
                await channel.connect_until_ready(timeout=30)
                publish({"type": "ready"})
                backoff = 1.0
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                publish({"type": "error", "error": str(error)})
                with suppress(Exception):
                    await channel.disconnect()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60.0)

    asyncio.run(run())


def _stop_process(process: mp.Process) -> None:
    if not process.is_alive():
        process.join(timeout=0)
        return
    process.terminate()
    process.join(timeout=5)
    if process.is_alive():
        process.kill()
        process.join(timeout=5)
