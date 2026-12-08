from __future__ import annotations

import os
import socket
import sys
import threading
import time
from pathlib import Path

import psutil
import pytest

from distributed_worker.agent.executor import AttemptExecutor
from distributed_worker.domain.resources import AssignedResources, ResourceCapacity
from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.models import WorkerRegistration, WorkerSession
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry


def _registered_session(root: Path, worker_id: str) -> WorkerSession:
    now = time.time()
    return WorkerRegistry(root).register(
        WorkerRegistration(
            worker_id=worker_id,
            hostname=socket.gethostname(),
            agent_version="test",
            pid=os.getpid(),
            process_create_time=psutil.Process().create_time(),
            capacity=ResourceCapacity(cpu_cores=2, ram_mib=1024),
            registered_at="2026-08-14T00:00:00Z",
            registered_epoch=now,
        )
    )


def test_supervision_error_terminates_process_group_before_returning(
    tmp_path: Path,
) -> None:
    root = tmp_path / "queue"
    pid_path = tmp_path / "workload.pid"
    queue = FilesystemQueue(root, claim_stale_seconds=3)
    task = queue.submit(
        TaskSpec(
            name="supervision-error",
            execution=ExecutionSpec(
                argv=[
                    sys.executable,
                    "-c",
                    (
                        "import os,pathlib,time; "
                        f"pathlib.Path({str(pid_path)!r}).write_text(str(os.getpid())); "
                        "time.sleep(60)"
                    ),
                ],
                cwd=str(tmp_path),
                terminate_grace_seconds=0.2,
            ),
        )
    )
    session = _registered_session(root, "worker-test")
    grant = queue.try_claim(
        str(task["task_id"]),
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=16),
        actor="test",
    )
    assert grant is not None

    original_heartbeat = queue.heartbeat

    def fail_heartbeat(*_args: object, **_kwargs: object) -> bool:
        if not pid_path.is_file():
            return original_heartbeat(grant, actor="test")
        raise DistributedWorkerError("NFS_FAILURE", "injected supervision failure")

    queue.heartbeat = fail_heartbeat  # type: ignore[method-assign]
    executor = AttemptExecutor(
        queue,
        grant,
        worker_id=session.worker_id,
        heartbeat_interval_seconds=0.05,
        wrapper_watchdog_seconds=3,
    )

    executor.run(threading.Event())

    workload_pid = int(pid_path.read_text(encoding="utf-8"))
    deadline = time.monotonic() + 5
    while psutil.pid_exists(workload_pid) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert not psutil.pid_exists(workload_pid)
    events = Path(grant.attempt.agent_log_path).read_text(encoding="utf-8")
    assert "supervision_failed" in events


@pytest.mark.fault
def test_command_waits_for_durable_start_commit(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    side_effect = tmp_path / "command-started"
    queue = FilesystemQueue(root, claim_stale_seconds=3)
    task = queue.submit(
        TaskSpec(
            name="durable-start-gate",
            execution=ExecutionSpec(
                argv=[
                    sys.executable,
                    "-c",
                    f"import pathlib; pathlib.Path({str(side_effect)!r}).touch()",
                ],
                cwd=str(tmp_path),
                terminate_grace_seconds=0.2,
            ),
        )
    )
    session = _registered_session(root, "worker-start-gate")
    grant = queue.try_claim(
        str(task["task_id"]),
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=16),
        actor="test",
    )
    assert grant is not None

    def fail_start_commit(*_args: object, **_kwargs: object) -> object:
        time.sleep(0.8)
        raise OSError("injected durable start failure")

    queue.mark_started = fail_start_commit  # type: ignore[method-assign]
    executor = AttemptExecutor(
        queue,
        grant,
        worker_id=session.worker_id,
        heartbeat_interval_seconds=0.05,
        wrapper_watchdog_seconds=3,
        orphan_terminate_grace_seconds=0.2,
    )

    executor.run(threading.Event())

    assert not side_effect.exists()
    snapshot = queue.get_task(str(task["task_id"]))
    assert snapshot["state"] == "FAILED"
    assert snapshot["state_record"]["execution_count"] == 1
    assert snapshot["attempts"][0]["failure_reason"] == "LAUNCH_ERROR"


@pytest.mark.fault
def test_wrapper_result_recovers_after_agent_writeback_failure(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    queue = FilesystemQueue(root, claim_stale_seconds=3)
    task = queue.submit(
        TaskSpec(
            name="durable-wrapper-result",
            execution=ExecutionSpec(
                argv=[sys.executable, "-c", "print('completed', flush=True)"],
                cwd=str(tmp_path),
            ),
        )
    )
    task_id = str(task["task_id"])
    session = _registered_session(root, "worker-result-recovery")
    grant = queue.try_claim(
        task_id,
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=16),
        actor="test",
    )
    assert grant is not None

    original_finish_attempt = queue.finish_attempt

    def fail_writeback(*_args: object, **_kwargs: object) -> object:
        raise DistributedWorkerError("NFS_FAILURE", "injected result writeback failure")

    queue.finish_attempt = fail_writeback  # type: ignore[method-assign]
    executor = AttemptExecutor(
        queue,
        grant,
        worker_id=session.worker_id,
        heartbeat_interval_seconds=0.05,
        wrapper_watchdog_seconds=1,
    )
    executor.run(threading.Event())
    queue.finish_attempt = original_finish_attempt  # type: ignore[method-assign]

    status_path = Path(grant.attempt.attempt_dir) / "process-status.json"
    assert status_path.is_file()
    owner_path = queue.layout.claim_dir(task_id) / "owner.json"
    expired = time.time() - 10
    os.utime(owner_path, (expired, expired))

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == "SUCCEEDED"
    assert len(snapshot["attempts"]) == 1
    assert snapshot["attempts"][0]["exit_code"] == 0


def test_wrapper_watchdog_is_independent_of_queue_heartbeat_interval(
    tmp_path: Path,
) -> None:
    root = tmp_path / "queue"
    queue = FilesystemQueue(root, claim_stale_seconds=3)
    task = queue.submit(
        TaskSpec(
            name="local-watchdog-pulse",
            execution=ExecutionSpec(
                argv=[sys.executable, "-c", "import time; time.sleep(0.8)"],
                cwd=str(tmp_path),
            ),
        )
    )
    session = _registered_session(root, "worker-local-watchdog")
    grant = queue.try_claim(
        str(task["task_id"]),
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=16),
        actor="test",
    )
    assert grant is not None
    executor = AttemptExecutor(
        queue,
        grant,
        worker_id=session.worker_id,
        heartbeat_interval_seconds=2,
        wrapper_watchdog_seconds=0.3,
        orphan_terminate_grace_seconds=0.1,
    )

    executor.run(threading.Event())

    assert queue.get_task(str(task["task_id"]))["state"] == "SUCCEEDED"


@pytest.mark.fault
def test_wrapper_stops_workload_when_attempt_supervisor_stalls(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    pid_path = tmp_path / "stalled-workload.pid"
    queue = FilesystemQueue(root, claim_stale_seconds=3)
    task = queue.submit(
        TaskSpec(
            name="stalled-supervisor",
            execution=ExecutionSpec(
                argv=[
                    sys.executable,
                    "-c",
                    (
                        "import os,pathlib,time; "
                        f"pathlib.Path({str(pid_path)!r}).write_text(str(os.getpid())); "
                        "time.sleep(60)"
                    ),
                ],
                cwd=str(tmp_path),
                terminate_grace_seconds=0.2,
            ),
        )
    )
    session = _registered_session(root, "worker-stalled-supervisor")
    grant = queue.try_claim(
        str(task["task_id"]),
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=16),
        actor="test",
    )
    assert grant is not None

    release_heartbeat = threading.Event()
    original_heartbeat = queue.heartbeat

    def stalled_heartbeat(*_args: object, **_kwargs: object) -> bool:
        if pid_path.is_file():
            release_heartbeat.wait(timeout=5)
        return original_heartbeat(grant, actor="test")

    queue.heartbeat = stalled_heartbeat  # type: ignore[method-assign]
    executor = AttemptExecutor(
        queue,
        grant,
        worker_id=session.worker_id,
        heartbeat_interval_seconds=0.05,
        wrapper_watchdog_seconds=0.3,
        orphan_terminate_grace_seconds=0.2,
    )
    thread = threading.Thread(target=executor.run, args=(threading.Event(),))
    thread.start()
    try:
        deadline = time.monotonic() + 5
        while not pid_path.is_file() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert pid_path.is_file()
        workload_pid = int(pid_path.read_text(encoding="utf-8"))

        deadline = time.monotonic() + 3
        while psutil.pid_exists(workload_pid) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert not psutil.pid_exists(workload_pid)
        assert thread.is_alive()
    finally:
        release_heartbeat.set()
        executor.request_cancel()
        thread.join(timeout=10)
        if thread.is_alive():
            raise AssertionError("Attempt supervisor did not finish after heartbeat release")
