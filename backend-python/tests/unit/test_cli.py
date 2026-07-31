"""CLI composition-root tests."""

from collections.abc import Callable
from typing import Any

import pytest
import uvicorn
from typer.testing import CliRunner

import shrimpcrab.cli as cli_module


@pytest.mark.unit
@pytest.mark.parametrize(
    ("command", "factory", "port"),
    [
        ("web", "shrimpcrab.app:create_web_app", 4301),
        ("workflow-worker", "shrimpcrab.app:create_workflow_worker_app", 4302),
        ("memory-worker", "shrimpcrab.app:create_memory_worker_app", 4303),
    ],
)
def test_role_commands_select_factory_and_bind_address(
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    factory: str,
    port: int,
) -> None:
    calls: list[tuple[str, str, int, int]] = []

    def fake_serve(factory: str, *, host: str, port: int, workers: int) -> None:
        calls.append((factory, host, port, workers))

    monkeypatch.setattr(cli_module, "_serve", fake_serve)

    result = CliRunner().invoke(
        cli_module.cli,
        [command, "--host", "127.0.0.2", "--port", str(port)],
    )

    assert result.exit_code == 0
    assert calls[0][:3] == (factory, "127.0.0.2", port)


@pytest.mark.unit
def test_serve_configures_logging_and_uvicorn(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    def capture(name: str) -> Callable[..., None]:
        def inner(*args: Any, **kwargs: Any) -> None:
            calls.append((name, {"args": args, **kwargs}))

        return inner

    monkeypatch.setattr(cli_module, "configure_logging", capture("logging"))
    monkeypatch.setattr(uvicorn, "run", capture("uvicorn"))

    cli_module._serve("fixture:factory", host="127.0.0.1", port=4567, workers=2)

    assert [name for name, _ in calls] == ["logging", "uvicorn"]
    assert calls[1][1]["args"] == ("fixture:factory",)
    assert calls[1][1]["factory"] is True


@pytest.mark.unit
def test_main_invokes_typer_application(monkeypatch: pytest.MonkeyPatch) -> None:
    called = False

    def fake_cli() -> None:
        nonlocal called
        called = True

    monkeypatch.setattr(cli_module, "cli", fake_cli)

    cli_module.main()

    assert called is True


@pytest.mark.unit
def test_legacy_local_command_uses_requested_ports(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[Any] = []

    async def fake_serve(binds: Any) -> None:
        captured.extend(binds)

    monkeypatch.setattr(cli_module, "serve_legacy_ports", fake_serve)

    result = CliRunner().invoke(
        cli_module.cli,
        [
            "legacy-local",
            "--host",
            "127.0.0.2",
            "--http-port",
            "4402",
            "--websocket-port",
            "4403",
        ],
    )

    assert result.exit_code == 0
    assert [(bind.host, bind.port) for bind in captured] == [
        ("127.0.0.2", 4402),
        ("127.0.0.2", 4403),
    ]
