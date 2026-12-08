from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import psutil
import pytest

from distributed_worker.filesystem.queue import FilesystemQueue


@pytest.mark.terminal
def test_agent_background_lifecycle_is_idempotent_and_uses_shared_control(
    tmp_path: Path,
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)
    worker_id = "worker-background-lifecycle"
    common = [
        "--root",
        str(root),
        "--worker-id",
        worker_id,
    ]
    start_options = [
        *common,
        "--gpus",
        "all",
        "--poll-seconds",
        "0.05",
        "--heartbeat-seconds",
        "0.2",
        "--claim-stale-seconds",
        "3",
        "--worker-stale-seconds",
        "3",
        "--wrapper-watchdog-seconds",
        "0.5",
        "--orphan-terminate-grace-seconds",
        "0.5",
        "--shutdown-grace-seconds",
        "1",
        "--wait-seconds",
        "10",
    ]

    first = _dw("agent", "start", *start_options)
    try:
        assert first.returncode == 0, first.stderr
        first_status = _status(common)
        assert first_status["running"] is True
        assert first_status["status"] == "ONLINE"
        first_pid = int(first_status["pid"])
        assert psutil.pid_exists(first_pid)

        summary = _dw("--root", str(root), "summary", "--json")
        assert summary.returncode == 0, summary.stderr
        snapshot = json.loads(summary.stdout)
        assert snapshot["workers"]["online"] == 1
        assert snapshot["workers"]["total"] == 1
        assert snapshot["tasks"]["total"] == 0
        assert snapshot["resources"]["cpu_available"] >= 1
        assert snapshot["worker_rows"][0]["worker_id"] == worker_id

        second = _dw("agent", "start", *start_options)
        assert second.returncode == 0, second.stderr
        assert _status(common)["pid"] == first_pid

        logs = _dw("agent", "logs", *common)
        assert logs.returncode == 0, logs.stderr
        assert "worker registered" in logs.stdout
        assert (root / "workers" / worker_id / "logs" / "agent.log").is_file()

        stopped = _dw("agent", "stop", *common, "--wait-seconds", "10")
        assert stopped.returncode == 0, stopped.stderr
        offline = _status(common, expected_code=1)
        assert offline["running"] is False
        assert offline["status"] == "OFFLINE"

        restarted = _dw("agent", "start", *start_options)
        assert restarted.returncode == 0, restarted.stderr
        restarted_status = _status(common)
        assert restarted_status["running"] is True
        assert restarted_status["control"] == "RUN"
        assert restarted_status["pid"] != first_pid
    finally:
        _dw("agent", "stop", *common, "--wait-seconds", "10")


def _status(common: list[str], *, expected_code: int = 0) -> dict[str, object]:
    completed = _dw("agent", "status", *common, "--json")
    assert completed.returncode == expected_code, completed.stderr
    return json.loads(completed.stdout)


def _dw(*arguments: str) -> subprocess.CompletedProcess[str]:
    environment = os.environ.copy()
    return subprocess.run(
        [sys.executable, "-m", "distributed_worker.cli", *arguments],
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
        env=environment,
    )
