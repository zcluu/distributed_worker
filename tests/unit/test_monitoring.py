from __future__ import annotations

import os
import socket
import time
from pathlib import Path

import psutil
import pytest

from distributed_worker.domain.resources import (
    AssignedResources,
    ResourceCapacity,
    ResourceSnapshot,
)
from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.filesystem.models import WorkerRegistration, WorkerSession
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry
from distributed_worker.monitoring import QueueMonitor


def _register_worker(registry: WorkerRegistry) -> WorkerSession:
    now = time.time()
    session = registry.register(
        WorkerRegistration(
            worker_id="worker-monitor",
            hostname=socket.gethostname(),
            agent_version="test",
            pid=os.getpid(),
            process_create_time=psutil.Process().create_time(),
            capacity=ResourceCapacity(cpu_cores=4, ram_mib=4096),
            registered_at="2026-08-13T00:00:00Z",
            registered_epoch=now,
        )
    )
    registry.heartbeat(
        session,
        ResourceSnapshot(cpu_available=3, ram_available_mib=3072),
        [],
    )
    return session


def test_monitor_maps_worker_attempts_to_tasks_without_scanning_task_list(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "queue"
    queue = FilesystemQueue(root)
    registry = WorkerRegistry(root)
    session = _register_worker(registry)
    task = queue.submit(
        TaskSpec(
            name="active-training",
            project="monitoring",
            execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        )
    )
    task_id = str(task["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=1024),
        actor="test",
    )
    assert grant is not None
    registry.heartbeat(
        session,
        ResourceSnapshot(cpu_available=3, ram_available_mib=3072),
        [grant.attempt.attempt_id],
    )

    def fail_list_tasks(*_args: object, **_kwargs: object) -> list[dict[str, object]]:
        raise AssertionError("list_workers must resolve active tasks from claims")

    monkeypatch.setattr(queue, "list_tasks", fail_list_tasks)
    worker = QueueMonitor(root, queue=queue, worker_registry=registry).list_workers()[0]

    assert worker["status"] == "ONLINE"
    assert worker["active_tasks"] == [
        {
            "task_id": task_id,
            "task_name": "active-training",
            "project": "monitoring",
            "state": "RUNNING",
            "attempt_id": grant.attempt.attempt_id,
            "attempt_no": 1,
            "started_at": None,
            "assigned_resources": {
                "cpu_cores": 1,
                "ram_mib": 1024,
                "gpu_uuids": [],
            },
        }
    ]


def test_monitor_preserves_offline_worker_with_no_active_tasks(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    registry = WorkerRegistry(root)
    session = _register_worker(registry)
    registry.close(
        session,
        ResourceSnapshot(cpu_available=4, ram_available_mib=4096),
    )

    worker = QueueMonitor(root, worker_registry=registry).list_workers()[0]

    assert worker["status"] == "OFFLINE"
    assert worker["active_tasks"] == []
