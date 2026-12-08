from __future__ import annotations

import multiprocessing
import os
import shutil
import socket
import time
import uuid
from pathlib import Path
from queue import Empty
from typing import Any

import pytest

from distributed_worker.domain.resources import AssignedResources, ResourceCapacity
from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.filesystem.locks import file_lock
from distributed_worker.filesystem.models import WorkerRegistration
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry, current_process_create_time


@pytest.mark.nfs
def test_queue_doctor_and_cross_process_claim_on_explicit_shared_root() -> None:
    configured = os.environ.get("DW_NFS_TEST_ROOT")
    if configured is None:
        pytest.skip("set DW_NFS_TEST_ROOT to an isolated directory on the shared filesystem")
    root = Path(configured).resolve() / f"pytest-{uuid.uuid4().hex}"
    try:
        queue = FilesystemQueue(root)
        doctor = queue.doctor()
        assert doctor["ok"] is True
        assert doctor["checks"] == {
            "storage_clock": True,
            "atomic_json": True,
            "directory_rename": True,
            "exclusive_mkdir": True,
            "kernel_file_lock": True,
        }
        assert doctor["clock"]["source"] == "shared_filesystem_mtime"
        assert doctor["clock"]["ok"] is True
        task = queue.submit(
            TaskSpec(
                name="nfs-claim",
                execution=ExecutionSpec(argv=["echo", "nfs"], cwd=str(root)),
            )
        )
        task_id = str(task["task_id"])
        context = multiprocessing.get_context("spawn")
        results: Any = context.Queue()
        start = context.Event()
        processes = [
            context.Process(
                target=_claim_process,
                args=(str(root), task_id, f"worker-nfs-{index}", start, results),
            )
            for index in range(2)
        ]
        for process in processes:
            process.start()
        start.set()
        for process in processes:
            process.join(timeout=15)
            assert process.exitcode == 0
        claimed = []
        for _ in processes:
            try:
                claimed.append(bool(results.get(timeout=2)))
            except Empty as exc:
                raise AssertionError("claim worker did not report a result") from exc
        assert sorted(claimed) == [False, True]
        assert len(queue.list_attempts(task_id)) == 1
        lock_path = root / "locks" / "cross-process.lock"
        acquired = context.Event()
        release = context.Event()
        holder = context.Process(
            target=_hold_lock_process,
            args=(str(lock_path), acquired, release),
        )
        holder.start()
        assert acquired.wait(timeout=5)
        with (
            pytest.raises(Exception, match="timed out waiting for file lock"),
            file_lock(lock_path, timeout_seconds=0.2),
        ):
            pass
        release.set()
        holder.join(timeout=5)
        assert holder.exitcode == 0
        with file_lock(lock_path, timeout_seconds=1):
            pass
    finally:
        shutil.rmtree(root, ignore_errors=True)


def _claim_process(
    root: str,
    task_id: str,
    worker_id: str,
    start: Any,
    results: Any,
) -> None:
    start.wait(timeout=10)
    now = time.time()
    session = WorkerRegistry(Path(root)).register(
        WorkerRegistration(
            worker_id=worker_id,
            hostname=socket.gethostname(),
            agent_version="nfs-test",
            pid=os.getpid(),
            process_create_time=current_process_create_time(),
            capacity=ResourceCapacity(cpu_cores=1, ram_mib=1024),
            registered_at="2026-08-14T00:00:00Z",
            registered_epoch=now,
        )
    )
    grant = FilesystemQueue(Path(root)).try_claim(
        task_id,
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=1024),
        actor=worker_id,
    )
    results.put(grant is not None)


def _hold_lock_process(path: str, acquired: Any, release: Any) -> None:
    with file_lock(Path(path), timeout_seconds=2):
        acquired.set()
        release.wait(timeout=5)
