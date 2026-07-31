"""Legacy split-port launcher tests."""

import asyncio
from typing import Any

import pytest
import uvicorn

from shrimpcrab.local_launcher import LegacyBind, legacy_binds, serve_legacy_ports


@pytest.mark.unit
def test_legacy_binds_preserve_frontend_defaults() -> None:
    assert legacy_binds() == (
        LegacyBind("http", "127.0.0.1", 3002),
        LegacyBind("websocket", "127.0.0.1", 3003),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_launcher_runs_same_factory_and_drains_both_listeners(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    del monkeypatch
    servers: list[Any] = []

    class FakeServer:
        def __init__(self, config: uvicorn.Config) -> None:
            self.config = config
            self._should_exit = False
            self.exit_event = asyncio.Event()
            servers.append(self)

        @property
        def should_exit(self) -> bool:
            return self._should_exit

        @should_exit.setter
        def should_exit(self, value: bool) -> None:
            self._should_exit = value
            if value:
                self.exit_event.set()

        async def serve(self) -> None:
            if self.config.port == 4102:
                await asyncio.sleep(0)
                return
            await self.exit_event.wait()

    await serve_legacy_ports(
        (
            LegacyBind("http", "127.0.0.1", 4102),
            LegacyBind("websocket", "127.0.0.1", 4103),
        ),
        server_factory=FakeServer,
    )

    assert [server.config.app for server in servers] == [
        "shrimpcrab.app:create_web_app",
        "shrimpcrab.app:create_web_app",
    ]
    assert [server.config.port for server in servers] == [4102, 4103]
    assert all(server.should_exit for server in servers)
