from __future__ import annotations

import argparse
import os
import threading
import time
from contextlib import suppress

import psutil

from distributed_worker.agent.process_wrapper import _wait_for_launch_authorization


def _arguments(
    launch_read_fd: int,
    watchdog_read_fd: int,
    watchdog_seconds: float,
) -> argparse.Namespace:
    os.set_blocking(watchdog_read_fd, False)
    return argparse.Namespace(
        launch_fd=launch_read_fd,
        watchdog_fd=watchdog_read_fd,
        watchdog_seconds=watchdog_seconds,
        parent_pid=os.getpid(),
        parent_create_time=psutil.Process().create_time(),
    )


def test_slow_launch_authorization_is_not_treated_as_supervision_loss() -> None:
    launch_read_fd, launch_write_fd = os.pipe()
    watchdog_read_fd, watchdog_write_fd = os.pipe()
    outcome: list[bool] = []

    def wait() -> None:
        outcome.append(
            _wait_for_launch_authorization(
                _arguments(launch_read_fd, watchdog_read_fd, watchdog_seconds=0.05)
            )
        )

    thread = threading.Thread(target=wait, daemon=True)
    try:
        thread.start()
        # The Agent may block for longer than the watchdog interval while it
        # commits durable claim and start state before authorizing the launch.
        time.sleep(0.3)
        os.write(launch_write_fd, b"\x01")

        thread.join(timeout=5)
        assert not thread.is_alive()
        assert outcome == [True]
    finally:
        for fd in (launch_read_fd, launch_write_fd, watchdog_read_fd, watchdog_write_fd):
            with suppress(OSError):
                os.close(fd)


def test_closed_authorization_pipe_reports_supervision_loss() -> None:
    launch_read_fd, launch_write_fd = os.pipe()
    watchdog_read_fd, watchdog_write_fd = os.pipe()
    os.close(launch_write_fd)
    try:
        assert (
            _wait_for_launch_authorization(
                _arguments(launch_read_fd, watchdog_read_fd, watchdog_seconds=0.05)
            )
            is False
        )
    finally:
        for fd in (launch_read_fd, watchdog_read_fd, watchdog_write_fd):
            with suppress(OSError):
                os.close(fd)
