from __future__ import annotations

import asyncio
import signal

import pytest

from shrimpcrab.memory.worker import (
    install_signal_handlers,
    run_worker_until_stopped,
)


class BlockingWorker:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()

    async def run_once(self) -> bool:
        self.started.set()
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise


class RecordingLoop:
    def __init__(self) -> None:
        self.handlers = {}

    def add_signal_handler(self, sig, callback) -> None:
        self.handlers[sig] = callback


@pytest.mark.anyio
async def test_stop_cancels_and_awaits_active_worker_pipeline() -> None:
    worker = BlockingWorker()
    stop = asyncio.Event()
    service = asyncio.create_task(
        run_worker_until_stopped(
            worker, stop=stop, poll_seconds=0.01
        )
    )
    await worker.started.wait()

    stop.set()
    await asyncio.wait_for(service, timeout=1)

    assert worker.cancelled.is_set()


def test_signal_handlers_only_request_cooperative_stop() -> None:
    loop = RecordingLoop()
    stop = asyncio.Event()

    install_signal_handlers(loop, stop)
    loop.handlers[signal.SIGTERM]()

    assert stop.is_set()
    assert set(loop.handlers) == {signal.SIGINT, signal.SIGTERM}
