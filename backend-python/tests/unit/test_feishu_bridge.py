from types import SimpleNamespace

import pytest

from shrimpcrab.integrations.feishu import _approval_command, _conversation_id, _parse_event
from shrimpcrab.integrations.feishu_gateway import FeishuGatewayService


def test_parse_feishu_text_event() -> None:
    event = _parse_event(
        {
            "header": {
                "event_id": "evt-1",
                "event_type": "im.message.receive_v1",
            },
            "event": {
                "sender": {"sender_id": {"open_id": "ou-1"}},
                "message": {
                    "message_id": "om-1",
                    "chat_id": "oc-1",
                    "message_type": "text",
                    "content": '{"text":"  运行  workflow  "}',
                },
            },
        }
    )

    assert event is not None
    assert event.event_id == "evt-1"
    assert event.message_id == "om-1"
    assert event.chat_id == "oc-1"
    assert event.sender_id == "ou-1"
    assert event.text == "运行 workflow"


def test_parse_feishu_ignores_non_text_events() -> None:
    assert (
        _parse_event(
            {
                "header": {"event_type": "im.message.receive_v1"},
                "event": {"message": {"message_type": "image", "content": "{}"}},
            }
        )
        is None
    )
    assert _parse_event({"header": {"event_type": "card.action.trigger"}, "event": {}}) is None


def test_feishu_approval_commands_are_explicit() -> None:
    assert _approval_command("批准") is True
    assert _approval_command("/approve") is True
    assert _approval_command("拒绝") is False
    assert _approval_command("继续执行") is None


def test_feishu_thread_session_key_is_stable() -> None:
    event = _parse_event(
        {
            "header": {"event_id": "evt-thread"},
            "event": {
                "sender": {"sender_id": {"open_id": "ou-1"}},
                "message": {
                    "message_id": "om-thread",
                    "chat_id": "oc-1",
                    "thread_id": "omt-1",
                    "content": '{"text":"hello"}',
                },
            },
        }
    )

    assert event is not None
    assert _conversation_id("integration-1", event) == ("feishu:integration-1:oc-1:omt-1")


@pytest.mark.asyncio
async def test_websocket_message_reuses_durable_bridge() -> None:
    accepted: list[tuple[str, object]] = []

    class SessionContext:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *_args: object) -> None:
            return None

    class FakeDatabase:
        def session(self) -> SessionContext:
            return SessionContext()

    class FakeBridge:
        cipher = object()

        async def accept_event(
            self, _session: object, *, integration_id: str, event: object
        ) -> dict[str, str]:
            accepted.append((integration_id, event))
            return {"executionId": "execution-1", "duplicate": "false"}

    service = FeishuGatewayService.__new__(FeishuGatewayService)
    service.database = FakeDatabase()  # type: ignore[assignment]
    service.bridge = FakeBridge()  # type: ignore[assignment]

    message = SimpleNamespace(
        id="om-ws-1",
        content_text="  run workflow  ",
        conversation=SimpleNamespace(
            chat_id="oc-ws-1",
            thread_id="omt-ws-1",
        ),
        sender=SimpleNamespace(open_id="ou-ws-1"),
    )

    await service._on_message("integration-ws", message)

    assert len(accepted) == 1
    integration_id, event = accepted[0]
    assert integration_id == "integration-ws"
    assert event.text == "run workflow"
    assert event.thread_id == "omt-ws-1"
