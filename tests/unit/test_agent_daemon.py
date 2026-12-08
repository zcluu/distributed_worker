from __future__ import annotations

import logging
import threading
from pathlib import Path
from typing import cast

import pytest

from distributed_worker.agent.daemon import AgentDaemon
from distributed_worker.agent.executor import AttemptExecutor
from distributed_worker.config import AgentSettings


class _UnresponsiveExecutor:
    def __init__(self, attempt_id: str) -> None:
        self.attempt_id = attempt_id
        self.cancel_requests = 0

    def request_cancel(self) -> None:
        self.cancel_requests += 1


class _UnresponsiveThread:
    def __init__(self) -> None:
        self.join_timeouts: list[float | None] = []

    def join(self, timeout: float | None = None) -> None:
        self.join_timeouts.append(timeout)


def test_shutdown_reports_attempt_that_remains_after_forced_cancel(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    daemon = object.__new__(AgentDaemon)
    daemon.settings = AgentSettings(
        root=tmp_path,
        worker_id="worker-shutdown-test",
        shutdown_grace_seconds=0,
    )
    daemon._active_lock = threading.Lock()
    daemon.force_stop_event = threading.Event()
    executor = _UnresponsiveExecutor("attempt-still-running")
    attempt_thread = _UnresponsiveThread()
    daemon._active = {
        "reservation": (
            cast(AttemptExecutor, executor),
            cast(threading.Thread, attempt_thread),
        )
    }

    with caplog.at_level(logging.ERROR, logger="distributed_worker.agent.daemon"):
        shutdown_thread = threading.Thread(target=daemon._shutdown_attempts, daemon=True)
        shutdown_thread.start()
        shutdown_thread.join(timeout=1)

    assert not shutdown_thread.is_alive(), "shutdown deadlocked while reporting active attempts"
    assert executor.cancel_requests == 0
    assert daemon.force_stop_event.is_set()
    assert attempt_thread.join_timeouts == [5]
    assert caplog.messages == [
        "attempt threads did not stop after forced cancellation: ['attempt-still-running']"
    ]
