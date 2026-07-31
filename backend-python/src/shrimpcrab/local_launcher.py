"""Local compatibility launcher for the legacy split HTTP/WebSocket ports."""

from __future__ import annotations

import asyncio
import signal
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Protocol

import uvicorn


@dataclass(frozen=True, slots=True)
class LegacyBind:
    """One legacy listener served by the stateless web application."""

    name: str
    host: str
    port: int


class ServerLike(Protocol):
    """Minimal Uvicorn server surface used by the supervisor."""

    should_exit: bool

    async def serve(self) -> None:
        """Serve until shutdown or listener failure."""


class ManagedServer(uvicorn.Server):
    """Uvicorn server whose signals are owned by the two-listener supervisor."""

    @contextmanager
    def capture_signals(self) -> Generator[None, None, None]:
        yield


def legacy_binds(
    *,
    host: str = "127.0.0.1",
    http_port: int = 3002,
    websocket_port: int = 3003,
) -> tuple[LegacyBind, LegacyBind]:
    """Return the frontend-compatible listener definitions."""

    return (
        LegacyBind("http", host, http_port),
        LegacyBind("websocket", host, websocket_port),
    )


async def serve_legacy_ports(
    binds: Sequence[LegacyBind],
    *,
    server_factory: Callable[[uvicorn.Config], ServerLike] = ManagedServer,
) -> None:
    """Run one stateless ASGI factory on both legacy ports and drain together."""

    servers = [
        server_factory(
            uvicorn.Config(
                "shrimpcrab.app:create_web_app",
                host=bind.host,
                port=bind.port,
                factory=True,
                log_level="info",
            )
        )
        for bind in binds
    ]
    loop = asyncio.get_running_loop()

    def request_shutdown() -> None:
        for server in servers:
            server.should_exit = True

    registered_signals: list[signal.Signals] = []
    for handled_signal in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(handled_signal, request_shutdown)
        except (NotImplementedError, RuntimeError):
            continue
        registered_signals.append(handled_signal)

    tasks = [
        asyncio.create_task(server.serve(), name=f"legacy-listener-{index}")
        for index, server in enumerate(servers)
    ]
    try:
        _done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        request_shutdown()
        if pending:
            await asyncio.gather(*pending)
        await asyncio.gather(*tasks)
    finally:
        request_shutdown()
        for handled_signal in registered_signals:
            loop.remove_signal_handler(handled_signal)
