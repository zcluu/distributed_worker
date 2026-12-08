from __future__ import annotations

import os
import signal
import subprocess
import sys
import uuid
from pathlib import Path

import psutil
import pytest

from distributed_worker.domain.task_spec import ExecutionSpec, RetrySpec, TaskSpec
from distributed_worker.filesystem.queue import FilesystemQueue


@pytest.mark.fault
def test_sigkill_agent_stops_old_process_and_other_worker_retries(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    first_worker = f"worker-crash-a-{uuid.uuid4().hex}"
    second_worker = f"worker-crash-b-{uuid.uuid4().hex}"
    first_agent = _start_agent(root, first_worker)
    second_agent: subprocess.Popen[str] | None = None
    workload_pid_path = tmp_path / "workload.pid"
    queue = FilesystemQueue(root, claim_stale_seconds=3)
    try:
        _wait_for(lambda: (root / f"workers/{first_worker}/heartbeat.json").is_file())
        code = (
            "import os,pathlib,time; "
            f"pathlib.Path({str(workload_pid_path)!r}).write_text(str(os.getpid())); "
            "time.sleep(60) if os.environ['DW_ATTEMPT_NO']=='1' else None; "
            "print('recovered',os.environ['DW_ATTEMPT_NO'],flush=True)"
        )
        task = queue.submit(
            TaskSpec(
                name="fault-recovery",
                execution=ExecutionSpec(argv=[sys.executable, "-c", code], cwd=str(tmp_path)),
                retry=RetrySpec(
                    max_attempts=2,
                    initial_delay_seconds=0,
                    max_delay_seconds=0,
                ),
            )
        )
        task_id = str(task["task_id"])
        _wait_for(lambda: workload_pid_path.is_file())
        old_workload_pid = int(workload_pid_path.read_text(encoding="utf-8"))

        os.kill(first_agent.pid, signal.SIGKILL)
        first_agent.wait(timeout=5)
        second_agent = _start_agent(root, second_worker)
        _wait_for(lambda: queue.get_task(task_id)["state"] == "SUCCEEDED", timeout=20)

        snapshot = queue.get_task(task_id)
        assert len(snapshot["attempts"]) == 2
        assert snapshot["attempts"][0]["state"] == "LOST"
        assert snapshot["attempts"][1]["state"] == "SUCCEEDED"
        _wait_for(lambda: not psutil.pid_exists(old_workload_pid), timeout=10)
    finally:
        _stop_process(first_agent)
        if second_agent is not None:
            _stop_process(second_agent)


@pytest.mark.fault
def test_graceful_agent_restart_reports_shutdown_and_retries(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    first_worker = f"worker-restart-a-{uuid.uuid4().hex}"
    second_worker = f"worker-restart-b-{uuid.uuid4().hex}"
    first_agent = _start_agent(root, first_worker)
    second_agent: subprocess.Popen[str] | None = None
    first_started = tmp_path / "first-started"
    queue = FilesystemQueue(root, claim_stale_seconds=3)
    try:
        _wait_for(lambda: (root / f"workers/{first_worker}/heartbeat.json").is_file())
        code = (
            "import os,pathlib,time; "
            f"pathlib.Path({str(first_started)!r}).write_text(os.environ['DW_ATTEMPT_NO']); "
            "time.sleep(60) if os.environ['DW_ATTEMPT_NO']=='1' else None; "
            "print('restart-recovered',flush=True)"
        )
        task = queue.submit(
            TaskSpec(
                name="graceful-restart",
                execution=ExecutionSpec(argv=[sys.executable, "-c", code], cwd=str(tmp_path)),
                retry=RetrySpec(
                    max_attempts=2,
                    initial_delay_seconds=0,
                    max_delay_seconds=0,
                ),
            )
        )
        task_id = str(task["task_id"])
        _wait_for(first_started.is_file)

        _stop_process(first_agent)
        second_agent = _start_agent(root, second_worker)
        _wait_for(lambda: queue.get_task(task_id)["state"] == "SUCCEEDED", timeout=20)

        attempts = queue.get_task(task_id)["attempts"]
        assert [attempt["state"] for attempt in attempts] == ["FAILED", "SUCCEEDED"]
        assert attempts[0]["failure_reason"] == "AGENT_SHUTDOWN"
        assert attempts[1]["worker_id"] == second_worker
    finally:
        _stop_process(first_agent)
        if second_agent is not None:
            _stop_process(second_agent)


def _start_agent(root: Path, worker_id: str) -> subprocess.Popen[str]:
    FilesystemQueue(root)
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "distributed_worker.agent.cli",
            "--root",
            str(root),
            "--worker-id",
            worker_id,
            "--gpus",
            "all",
            "--poll-seconds",
            "0.05",
            "--heartbeat-seconds",
            "0.5",
            "--claim-stale-seconds",
            "3",
            "--worker-stale-seconds",
            "3",
            "--wrapper-watchdog-seconds",
            "0.5",
            "--orphan-terminate-grace-seconds",
            "0.5",
            "--shutdown-grace-seconds",
            "3",
        ],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=os.environ.copy(),
    )


def _wait_for(predicate: object, *, timeout: float = 15) -> None:
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if callable(predicate) and predicate():
            return
        time.sleep(0.05)
    raise TimeoutError("condition was not met")


def _stop_process(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
