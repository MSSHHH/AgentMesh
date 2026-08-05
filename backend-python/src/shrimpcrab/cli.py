"""Command-line composition root for ShrimpCrab process roles."""

from __future__ import annotations

import asyncio
from typing import Annotated

import typer
import uvicorn

from shrimpcrab.config import load_settings
from shrimpcrab.local_launcher import legacy_binds, serve_legacy_ports
from shrimpcrab.observability import configure_logging, configure_tracing

cli = typer.Typer(no_args_is_help=True, add_completion=False)


def _serve(factory: str, *, host: str, port: int, workers: int) -> None:
    settings = load_settings()
    configure_logging(level="INFO", json_output=settings.environment.value != "local")
    configure_tracing()
    uvicorn.run(factory, host=host, port=port, workers=workers, factory=True)


@cli.command()
def web(
    host: Annotated[str | None, typer.Option(help="Override the configured bind host.")] = None,
    port: Annotated[int | None, typer.Option(min=1, max=65535)] = None,
) -> None:
    """Run the stateless public HTTP and WebSocket role."""

    settings = load_settings()
    _serve(
        "shrimpcrab.app:create_web_app",
        host=host or settings.web.host,
        port=port or settings.web.port,
        workers=settings.web.workers,
    )


@cli.command("workflow-worker")
def workflow_worker(
    host: Annotated[str, typer.Option(help="Health/admin bind host.")] = "127.0.0.1",
    port: Annotated[int, typer.Option(min=1, max=65535)] = 9101,
) -> None:
    """Run the durable workflow and Agent invocation worker role."""

    _serve("shrimpcrab.app:create_workflow_worker_app", host=host, port=port, workers=1)


@cli.command("memory-worker")
def memory_worker(
    host: Annotated[str, typer.Option(help="Health/admin bind host.")] = "127.0.0.1",
    port: Annotated[int, typer.Option(min=1, max=65535)] = 9102,
) -> None:
    """Run the Project Memory extraction and indexing worker role."""

    _serve("shrimpcrab.app:create_memory_worker_app", host=host, port=port, workers=1)


@cli.command("legacy-local")
def legacy_local(
    host: Annotated[
        str, typer.Option(help="Bind host for both compatibility listeners.")
    ] = "127.0.0.1",
    http_port: Annotated[int, typer.Option(min=1, max=65535)] = 3002,
    websocket_port: Annotated[int, typer.Option(min=1, max=65535)] = 3003,
) -> None:
    """Run the stateless web app on legacy HTTP 3002 and WebSocket 3003 ports."""

    configure_logging(level="INFO", json_output=False)
    configure_tracing()
    asyncio.run(
        serve_legacy_ports(
            legacy_binds(
                host=host,
                http_port=http_port,
                websocket_port=websocket_port,
            )
        )
    )


def main() -> None:
    """Run the Typer application."""

    cli()


if __name__ == "__main__":
    main()
