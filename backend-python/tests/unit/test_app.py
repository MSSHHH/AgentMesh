"""ASGI factory and role health tests."""

from datetime import UTC, datetime, timedelta

import jwt
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from shrimpcrab.app import (
    create_memory_worker_app,
    create_role_app,
    create_web_app,
    create_workflow_worker_app,
)
from shrimpcrab.runtime import DependencyProbe, LifecycleState, Role, RoleRuntime


@pytest.mark.unit
@pytest.mark.parametrize("role", list(Role))
def test_role_factory_runs_lifespan_and_health(role: Role) -> None:
    runtime = RoleRuntime(role)
    app = create_role_app(role, runtime=runtime)

    with TestClient(app) as client:
        assert client.get("/health/live").json() == {
            "status": "ok",
            "role": role.value,
            "state": "ready",
        }
        ready = client.get("/health/ready")
        assert ready.status_code == 200
        assert ready.json()["status"] == "ready"
        assert client.get("/health/dependencies").status_code == 200
        if role is Role.WEB:
            legacy = client.get("/health")
            assert legacy.status_code == 200
            assert legacy.json()["status"] == "ok"
            assert legacy.json()["wsPort"] == 3003

    assert runtime.state is LifecycleState.STOPPED


@pytest.mark.unit
def test_factory_rejects_runtime_for_another_role() -> None:
    with pytest.raises(ValueError, match="does not match"):
        create_role_app(Role.WEB, runtime=RoleRuntime(Role.MEMORY_WORKER))


@pytest.mark.unit
def test_critical_dependency_failure_returns_safe_503() -> None:
    async def fail() -> None:
        raise RuntimeError("database credentials must not be returned")

    runtime = RoleRuntime(Role.WEB, probes=(DependencyProbe("postgres", fail),))
    app = create_role_app(Role.WEB, runtime=runtime)

    with TestClient(app) as client:
        ready = client.get("/health/ready")
        dependencies = client.get("/health/dependencies")

    assert ready.status_code == 503
    assert ready.json()["dependencies"][0]["errorType"] == "RuntimeError"
    assert "credentials" not in ready.text
    assert dependencies.status_code == 503


@pytest.mark.unit
def test_named_factories_create_the_expected_roles() -> None:
    assert create_web_app().state.runtime.role is Role.WEB
    assert create_workflow_worker_app().state.runtime.role is Role.WORKFLOW_WORKER
    assert create_memory_worker_app().state.runtime.role is Role.MEMORY_WORKER


@pytest.mark.unit
def test_workflow_websocket_matches_connect_ping_malformed_and_close_fixtures() -> None:
    app = create_web_app()
    now = datetime.now(UTC)
    token = jwt.encode(
        {
            "userId": "fixture-user",
            "email": "fixture@example.com",
            "exp": int((now + timedelta(minutes=5)).timestamp()),
        },
        app.state.settings.jwt.secret.get_secret_value(),
        algorithm="HS256",
    )
    with TestClient(app) as client, client.websocket_connect(
        f"/ws?channel=workflow&token={token}"
    ) as socket:
        assert socket.receive_json() == {
            "type": "connected",
            "payload": {
                "channel": "workflow",
                "projectId": None,
                "status": "ready",
            },
        }
        socket.send_text("{malformed")
        socket.send_json({"type": "ping"})
        assert socket.receive_json() == {"type": "pong"}
        socket.close(code=1000, reason="fixture complete")


@pytest.mark.unit
def test_workflow_websocket_rejects_missing_and_malformed_tokens_without_crash() -> None:
    with TestClient(create_web_app()) as client:
        with client.websocket_connect("/ws?channel=workflow") as socket:
            with pytest.raises(WebSocketDisconnect) as missing:
                socket.receive_json()
            assert missing.value.code == 4001
        with client.websocket_connect(
            "/ws?channel=workflow&token=not-a-jwt"
        ) as socket:
            with pytest.raises(WebSocketDisconnect) as malformed:
                socket.receive_json()
            assert malformed.value.code == 4002
