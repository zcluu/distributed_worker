from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry


@pytest.mark.terminal
def test_agent_and_run_cli_complete_without_api(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    worker_id = f"worker-terminal-{uuid.uuid4().hex}"
    agent = _start_agent(root, worker_id)
    try:
        _wait_for(lambda: (root / f"workers/{worker_id}/heartbeat.json").is_file())
        code = (
            "import json,os,pathlib,sys; "
            "assert os.environ['CUDA_VISIBLE_DEVICES']==''; "
            "assert os.environ['NVIDIA_VISIBLE_DEVICES']=='void'; "
            "print('terminal-stdout',os.getcwd(),os.environ['TEST_VALUE']); "
            "print('terminal-stderr',file=sys.stderr); "
            "pathlib.Path(os.environ['DW_OUTPUT_DIR'],'result.json').write_text("
            "json.dumps({'ok':True,'task':os.environ['DW_TASK_ID']}))"
        )
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "distributed_worker.runner",
                "--root",
                str(root),
                "--name",
                "terminal-e2e",
                "--cwd",
                str(tmp_path),
                "--cpu",
                "1",
                "--ram",
                "16MiB",
                "--max-attempts",
                "1",
                "--env",
                "TEST_VALUE=works",
                "--result-path",
                "{output_dir}/result.json",
                "--result-format",
                "json",
                "--",
                sys.executable,
                "-c",
                code,
            ],
            text=True,
            capture_output=True,
            timeout=30,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        assert f"terminal-stdout {tmp_path} works" in completed.stdout
        assert "terminal-stderr" in completed.stderr
        assert "SUCCEEDED" in completed.stdout

        queue = FilesystemQueue(root)
        task = next(item for item in queue.list_tasks() if item["name"] == "terminal-e2e")
        snapshot = queue.get_task(str(task["task_id"]))
        assert snapshot["state"] == "SUCCEEDED"
        attempt = snapshot["attempts"][0]
        assert Path(attempt["stdout_path"]).is_file()
        assert Path(attempt["stderr_path"]).is_file()
        assert Path(attempt["agent_log_path"]).is_file()
        assert Path(attempt["output_dir"], "result.json").is_file()
    finally:
        _stop_process(agent)


@pytest.mark.terminal
def test_run_cli_reports_an_unusable_shared_root_without_a_traceback(
    tmp_path: Path,
) -> None:
    invalid_root = tmp_path / "not-a-directory"
    invalid_root.write_text("occupied", encoding="utf-8")

    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "distributed_worker.runner",
            "--root",
            str(invalid_root),
            "--detach",
            "--",
            "/bin/true",
        ],
        text=True,
        capture_output=True,
        timeout=10,
        check=False,
    )

    assert completed.returncode == 2
    assert completed.stdout == ""
    assert completed.stderr.startswith("dw-run: ")
    assert "Traceback" not in completed.stderr


@pytest.mark.terminal
def test_run_cli_maps_signal_exit_to_shell_status(tmp_path: Path) -> None:
    root = tmp_path / "queue-signal-exit"
    worker_id = f"worker-signal-{uuid.uuid4().hex}"
    agent = _start_agent(root, worker_id)
    try:
        _wait_for(lambda: (root / f"workers/{worker_id}/heartbeat.json").is_file())
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "distributed_worker.runner",
                "--root",
                str(root),
                "--cwd",
                str(tmp_path),
                "--max-attempts",
                "1",
                "--",
                sys.executable,
                "-c",
                "import os,signal; os.kill(os.getpid(), signal.SIGTERM)",
            ],
            text=True,
            capture_output=True,
            timeout=30,
            check=False,
        )

        assert completed.returncode == 143, completed.stderr
        assert "FAILED" in completed.stdout
    finally:
        _stop_process(agent)


@pytest.mark.terminal
def test_run_cli_returns_child_failure_status(tmp_path: Path) -> None:
    root = tmp_path / "queue-child-exit"
    worker_id = f"worker-child-exit-{uuid.uuid4().hex}"
    agent = _start_agent(root, worker_id)
    try:
        _wait_for(lambda: (root / f"workers/{worker_id}/heartbeat.json").is_file())
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "distributed_worker.runner",
                "--root",
                str(root),
                "--cwd",
                str(tmp_path),
                "--max-attempts",
                "1",
                "--",
                sys.executable,
                "-c",
                "import sys; sys.exit(37)",
            ],
            text=True,
            capture_output=True,
            timeout=30,
            check=False,
        )

        assert completed.returncode == 37, completed.stderr
        assert "FAILED" in completed.stdout
    finally:
        _stop_process(agent)


@pytest.mark.terminal
def test_shared_worker_control_drains_resumes_and_stops_agent(tmp_path: Path) -> None:
    root = tmp_path / "queue-control"
    worker_id = f"worker-control-{uuid.uuid4().hex}"
    agent = _start_agent(root, worker_id)
    registry = WorkerRegistry(root, stale_seconds=3)
    queue = FilesystemQueue(root)
    try:
        _wait_for(lambda: (root / f"workers/{worker_id}/heartbeat.json").is_file())
        registry.set_control(worker_id, "DRAIN", actor="test")
        task = queue.submit(
            TaskSpec(
                name="drained-task",
                execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
            )
        )
        task_id = str(task["task_id"])
        _wait_for(
            lambda: registry.list_workers()[0]["status"] == "DRAINING",
        )
        time.sleep(0.3)
        assert queue.get_task(task_id)["state"] == "QUEUED"

        registry.set_control(worker_id, "RUN", actor="test")
        _wait_for(lambda: queue.get_task(task_id)["state"] == "SUCCEEDED")

        registry.set_control(worker_id, "STOP", actor="test")
        agent.wait(timeout=20)
        assert agent.returncode == 0
        assert registry.list_workers()[0]["status"] == "OFFLINE"
    finally:
        _stop_process(agent)


@pytest.mark.terminal
def test_shared_stop_waits_for_active_task_within_shutdown_grace(tmp_path: Path) -> None:
    root = tmp_path / "queue-graceful-stop"
    worker_id = f"worker-graceful-stop-{uuid.uuid4().hex}"
    agent = _start_agent(root, worker_id, shutdown_grace_seconds=3)
    registry = WorkerRegistry(root, stale_seconds=3)
    queue = FilesystemQueue(root)
    started = tmp_path / "started"
    finished = tmp_path / "finished"
    try:
        _wait_for(lambda: (root / f"workers/{worker_id}/heartbeat.json").is_file())
        task = queue.submit(
            TaskSpec(
                name="finish-during-shutdown-grace",
                execution=ExecutionSpec(
                    argv=[
                        sys.executable,
                        "-c",
                        (
                            "import pathlib,time; "
                            f"pathlib.Path({str(started)!r}).write_text('started'); "
                            "time.sleep(0.5); "
                            f"pathlib.Path({str(finished)!r}).write_text('finished')"
                        ),
                    ],
                    cwd=str(tmp_path),
                    terminate_grace_seconds=0.2,
                ),
            )
        )
        task_id = str(task["task_id"])
        _wait_for(started.is_file)

        registry.set_control(worker_id, "STOP", actor="test")
        agent.wait(timeout=20)

        assert finished.is_file()
        assert queue.get_task(task_id)["state"] == "SUCCEEDED"
        assert registry.list_workers()[0]["status"] == "OFFLINE"
    finally:
        _stop_process(agent)


@pytest.mark.terminal
def test_agent_cli_rejects_unsafe_timing_before_registration(tmp_path: Path) -> None:
    root = tmp_path / "unsafe-timing"
    worker_id = "worker-unsafe-timing"

    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "distributed_worker.agent.cli",
            "--root",
            str(root),
            "--worker-id",
            worker_id,
            "--heartbeat-seconds",
            "4",
            "--claim-stale-seconds",
            "5",
        ],
        text=True,
        capture_output=True,
        timeout=10,
        check=False,
    )

    assert completed.returncode == 2
    assert "claim_stale_seconds" in completed.stderr
    assert "heartbeat_interval_seconds" in completed.stderr
    assert not (root / "workers" / worker_id).exists()


def _start_agent(
    root: Path,
    worker_id: str,
    *,
    shutdown_grace_seconds: float = 3,
) -> subprocess.Popen[str]:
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
            "10",
            "--worker-stale-seconds",
            "3",
            "--wrapper-watchdog-seconds",
            "5",
            "--orphan-terminate-grace-seconds",
            "0.5",
            "--shutdown-grace-seconds",
            str(shutdown_grace_seconds),
        ],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=os.environ.copy(),
    )


def _wait_for(predicate: object, *, timeout: float = 60) -> None:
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
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=20)
