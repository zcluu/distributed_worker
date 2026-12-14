from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import psutil
import pytest

from distributed_worker.domain.states import FailureReason
from distributed_worker.domain.task_spec import (
    ExecutionSpec,
    ResultSpec,
    RetrySpec,
    TaskSpec,
)
from distributed_worker.filesystem.queue import FilesystemQueue


@pytest.mark.terminal
def test_run_cli_follows_every_retry_and_keeps_attempt_logs(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    worker_id = f"worker-retry-{uuid.uuid4().hex}"
    agent = _start_agent(root, worker_id)
    try:
        _wait_for(lambda: (root / f"workers/{worker_id}/heartbeat.json").is_file())
        code = (
            "import os,sys; "
            "attempt=os.environ['DW_ATTEMPT_NO']; "
            "print('retry-stdout-'+attempt,flush=True); "
            "print('retry-stderr-'+attempt,file=sys.stderr,flush=True); "
            "sys.exit(7 if attempt == '1' else 0)"
        )
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "distributed_worker.runner",
                "--root",
                str(root),
                "--name",
                "terminal-retry-logs",
                "--cwd",
                str(tmp_path),
                "--cpu",
                "1",
                "--ram",
                "16MiB",
                "--max-attempts",
                "2",
                "--retry-delay",
                "0s",
                "--retry-max-delay",
                "0s",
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
        assert "retry-stdout-1" in completed.stdout
        assert "retry-stdout-2" in completed.stdout
        assert "retry-stderr-1" in completed.stderr
        assert "retry-stderr-2" in completed.stderr

        queue = FilesystemQueue(root)
        task = next(item for item in queue.list_tasks() if item["name"] == "terminal-retry-logs")
        snapshot = queue.get_task(str(task["task_id"]))
        attempts = snapshot["attempts"]
        assert [attempt["state"] for attempt in attempts] == ["FAILED", "SUCCEEDED"]
        assert len({attempt["attempt_dir"] for attempt in attempts}) == 2
        assert Path(attempts[0]["stdout_path"]).read_text(encoding="utf-8").strip() == (
            "retry-stdout-1"
        )
        assert Path(attempts[1]["stdout_path"]).read_text(encoding="utf-8").strip() == (
            "retry-stdout-2"
        )

        agent_logs = subprocess.run(
            [
                sys.executable,
                "-m",
                "distributed_worker.cli",
                "--root",
                str(root),
                "task",
                "logs",
                str(task["task_id"]),
                "--follow",
                "--stream",
                "agent",
            ],
            text=True,
            capture_output=True,
            timeout=10,
            check=False,
        )
        assert agent_logs.returncode == 0, agent_logs.stderr
        events = [json.loads(line) for line in agent_logs.stdout.splitlines()]
        assert sum(event["event"] == "process_started" for event in events) == 2
        assert all("timestamp" in event and "attempt_id" in event for event in events)
    finally:
        _stop_process(agent)


@pytest.mark.terminal
def test_agent_classifies_failures_and_timeout_cleans_child(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    worker_id = f"worker-failures-{uuid.uuid4().hex}"
    agent = _start_agent(root, worker_id)
    queue = FilesystemQueue(root)
    timeout_pid_path = tmp_path / "timeout-child.pid"
    try:
        _wait_for(lambda: (root / f"workers/{worker_id}/heartbeat.json").is_file())
        timeout_task_id = _submit(
            queue,
            tmp_path,
            name="timeout",
            code=(
                "import os,pathlib,time; "
                f"pathlib.Path({str(timeout_pid_path)!r}).write_text(str(os.getpid())); "
                "time.sleep(30)"
            ),
            timeout_seconds=2.0,
        )
        _wait_for(timeout_pid_path.is_file)
        timeout_child_pid = int(timeout_pid_path.read_text(encoding="utf-8"))
        timeout_snapshot = queue.wait(timeout_task_id, timeout_seconds=15, poll_seconds=0.05)
        _assert_failure(timeout_snapshot, FailureReason.TIMEOUT)
        _wait_for(lambda: not psutil.pid_exists(timeout_child_pid))

        oom_task_id = _submit(
            queue,
            tmp_path,
            name="oom",
            code=(
                "import sys; print('CUDA error: out of memory',file=sys.stderr,flush=True); "
                "sys.exit(17)"
            ),
        )
        _assert_failure(
            queue.wait(oom_task_id, timeout_seconds=15, poll_seconds=0.05),
            FailureReason.OOM,
        )

        result_task_id = _submit(
            queue,
            tmp_path,
            name="invalid-result",
            code="print('finished-without-result',flush=True)",
            result=ResultSpec(
                path="{output_dir}/result.json",
                format="json",
                required=True,
            ),
        )
        _assert_failure(
            queue.wait(result_task_id, timeout_seconds=15, poll_seconds=0.05),
            FailureReason.RESULT_INVALID,
        )

        nonstandard_json_task_id = _submit(
            queue,
            tmp_path,
            name="nonstandard-json-result",
            code=(
                "import os,pathlib; "
                "pathlib.Path(os.environ['DW_OUTPUT_DIR'],'result.json').write_text("
                "'{\"metric\": NaN}', encoding='utf-8')"
            ),
            result=ResultSpec(
                path="{output_dir}/result.json",
                format="json",
                required=True,
            ),
        )
        _assert_failure(
            queue.wait(nonstandard_json_task_id, timeout_seconds=15, poll_seconds=0.05),
            FailureReason.RESULT_INVALID,
        )

        launch_task = queue.submit(
            TaskSpec(
                name="launch-error",
                execution=ExecutionSpec(
                    argv=[str(tmp_path / "command-that-does-not-exist")],
                    cwd=str(tmp_path),
                ),
                retry=_one_attempt(),
            )
        )
        _assert_failure(
            queue.wait(str(launch_task["task_id"]), timeout_seconds=15, poll_seconds=0.05),
            FailureReason.LAUNCH_ERROR,
        )
    finally:
        _stop_process(agent)


@pytest.mark.terminal
def test_run_result_equals_uses_strict_json_field_semantics(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    worker_id = f"worker-result-equals-{uuid.uuid4().hex}"
    agent = _start_agent(root, worker_id)
    try:
        _wait_for(lambda: (root / f"workers/{worker_id}/heartbeat.json").is_file())

        missing = _run_with_result_check(root, tmp_path, "{}", "missing=null")
        boolean_number = _run_with_result_check(
            root, tmp_path, '{"flag": true}', "flag=1"
        )
        nested_boolean_number = _run_with_result_check(
            root, tmp_path, '{"metrics": {"flag": true}}', 'metrics={"flag":1}'
        )
        explicit_null = _run_with_result_check(
            root, tmp_path, '{"value": null}', "value=null"
        )

        assert missing.returncode == 1
        assert boolean_number.returncode == 1
        assert nested_boolean_number.returncode == 1
        assert explicit_null.returncode == 0, explicit_null.stderr
        queue = FilesystemQueue(root)
        snapshots = {
            str(item["name"]): queue.get_task(str(item["task_id"]))
            for item in queue.list_tasks()
        }
        assert snapshots["result-missing"]["attempts"][-1]["failure_reason"] == (
            FailureReason.RESULT_INVALID.value
        )
        assert snapshots["result-flag"]["attempts"][-1]["failure_reason"] == (
            FailureReason.RESULT_INVALID.value
        )
        assert snapshots["result-metrics"]["attempts"][-1]["failure_reason"] == (
            FailureReason.RESULT_INVALID.value
        )
        assert snapshots["result-value"]["state"] == "SUCCEEDED"
    finally:
        _stop_process(agent)


def _run_with_result_check(
    root: Path,
    cwd: Path,
    result_json: str,
    check: str,
) -> subprocess.CompletedProcess[str]:
    field = check.partition("=")[0]
    code = (
        "import os,pathlib; "
        f"pathlib.Path(os.environ['DW_OUTPUT_DIR'],'result.json').write_text({result_json!r})"
    )
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "distributed_worker.runner",
            "--root",
            str(root),
            "--name",
            f"result-{field}",
            "--cwd",
            str(cwd),
            "--max-attempts",
            "1",
            "--result-equals",
            check,
            "--",
            sys.executable,
            "-c",
            code,
        ],
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
    )


def _submit(
    queue: FilesystemQueue,
    cwd: Path,
    *,
    name: str,
    code: str,
    timeout_seconds: float = 0,
    result: ResultSpec | None = None,
) -> str:
    submitted = queue.submit(
        TaskSpec(
            name=name,
            execution=ExecutionSpec(
                argv=[sys.executable, "-c", code],
                cwd=str(cwd),
                timeout_seconds=timeout_seconds,
                terminate_grace_seconds=0.2,
            ),
            retry=_one_attempt(),
            result=result or ResultSpec(),
        )
    )
    return str(submitted["task_id"])


def _one_attempt() -> RetrySpec:
    return RetrySpec(max_attempts=1, initial_delay_seconds=0, max_delay_seconds=0)


def _assert_failure(snapshot: dict[str, object], reason: FailureReason) -> None:
    assert snapshot["state"] == "FAILED"
    attempts = snapshot["attempts"]
    assert isinstance(attempts, list)
    assert attempts[-1]["failure_reason"] == reason.value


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
            "0.2",
            "--claim-stale-seconds",
            "10",
            "--worker-stale-seconds",
            "3",
            "--wrapper-watchdog-seconds",
            "5",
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
