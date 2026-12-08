from __future__ import annotations

import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psutil
import pytest

from distributed_worker.domain.resources import ResourceCapacity, ResourceSnapshot
from distributed_worker.errors import ConflictError
from distributed_worker.filesystem.atomic import atomic_write_json, read_json
from distributed_worker.filesystem.models import WorkerRegistration
from distributed_worker.filesystem.workers import WorkerRegistry


def test_atomic_json_never_exposes_partial_document(tmp_path: Path) -> None:
    path = tmp_path / "state.json"
    atomic_write_json(path, {"sequence": 0, "payload": "x" * 4096})

    def writer() -> None:
        for sequence in range(1, 100):
            atomic_write_json(path, {"sequence": sequence, "payload": "x" * 4096})

    with ThreadPoolExecutor(max_workers=2) as executor:
        future = executor.submit(writer)
        observed: list[int] = []
        while not future.done():
            payload = read_json(path)
            assert payload["payload"] == "x" * 4096
            observed.append(int(payload["sequence"]))
        future.result()

    assert observed
    assert read_json(path)["sequence"] == 99
    assert list(tmp_path.glob("*.tmp")) == []


def test_worker_registers_through_directory_and_rejects_duplicate_session(
    tmp_path: Path,
) -> None:
    registry = WorkerRegistry(tmp_path / "queue", stale_seconds=30)
    now = time.time()
    process = psutil.Process(os.getpid())
    registration = WorkerRegistration(
        worker_id="worker-unit",
        hostname="unit-host",
        agent_version="test",
        pid=os.getpid(),
        process_create_time=process.create_time(),
        capacity=ResourceCapacity(cpu_cores=2, ram_mib=1024),
        registered_at="2026-08-11T00:00:00Z",
        registered_epoch=now,
    )
    session = registry.register(registration)
    registry.heartbeat(
        session,
        ResourceSnapshot(cpu_available=2, ram_available_mib=1024),
        [],
    )

    with pytest.raises(ConflictError, match="already active"):
        registry.register(registration)

    workers = registry.list_workers()
    assert workers[0]["worker_id"] == "worker-unit"
    assert workers[0]["status"] == "ONLINE"
    assert (tmp_path / "queue/workers/worker-unit/registration.json").is_file()


def test_fresh_remote_worker_session_is_not_replaced_using_a_local_pid_check(
    tmp_path: Path,
) -> None:
    registry = WorkerRegistry(tmp_path / "queue", stale_seconds=30)
    now = time.time()
    registration = WorkerRegistration(
        worker_id="worker-remote",
        hostname="remote-host.example",
        agent_version="test",
        pid=999_999_999,
        process_create_time=1,
        capacity=ResourceCapacity(cpu_cores=2, ram_mib=1024),
        registered_at="2026-08-11T00:00:00Z",
        registered_epoch=now,
    )
    session = registry.register(registration)
    registry.heartbeat(
        session,
        ResourceSnapshot(cpu_available=2, ram_available_mib=1024),
        [],
    )

    replacement = registration.model_copy(
        update={
            "hostname": socket.gethostname(),
            "pid": os.getpid(),
            "process_create_time": psutil.Process(os.getpid()).create_time(),
        }
    )
    with pytest.raises(ConflictError, match="already active"):
        registry.register(replacement)


def test_worker_liveness_uses_heartbeat_file_mtime_not_json_wall_clock(
    tmp_path: Path,
) -> None:
    registry = WorkerRegistry(tmp_path / "queue", stale_seconds=3)
    now = time.time()
    registration = WorkerRegistration(
        worker_id="worker-mtime",
        hostname="remote-host.example",
        agent_version="test",
        pid=999_999_999,
        process_create_time=1,
        capacity=ResourceCapacity(cpu_cores=2, ram_mib=1024),
        registered_at="2026-08-12T00:00:00Z",
        registered_epoch=now,
    )
    session = registry.register(registration)
    registry.heartbeat(
        session,
        ResourceSnapshot(cpu_available=2, ram_available_mib=1024),
        [],
    )
    heartbeat_path = registry.layout.worker_dir("worker-mtime") / "heartbeat.json"
    heartbeat = read_json(heartbeat_path)
    heartbeat["heartbeat_epoch"] = 1
    atomic_write_json(heartbeat_path, heartbeat)

    assert registry.list_workers()[0]["status"] == "ONLINE"

    expired = registry.clock.now_epoch() - 10
    os.utime(heartbeat_path, (expired, expired))
    assert registry.list_workers()[0]["status"] == "OFFLINE"


def test_worker_control_is_persistent_locked_and_defaults_to_run(tmp_path: Path) -> None:
    registry = WorkerRegistry(tmp_path / "queue", stale_seconds=30)
    now = time.time()
    registration = WorkerRegistration(
        worker_id="worker-control",
        hostname=socket.gethostname(),
        agent_version="test",
        pid=os.getpid(),
        process_create_time=psutil.Process().create_time(),
        capacity=ResourceCapacity(cpu_cores=2, ram_mib=1024),
        registered_at="2026-08-13T00:00:00Z",
        registered_epoch=now,
    )
    registry.register(registration)

    assert registry.get_control("worker-control").desired_state == "RUN"
    drained = registry.set_control(
        "worker-control", "drain", actor="test", reason="maintenance"
    )
    stopped = registry.set_control("worker-control", "stop", actor="test")

    assert drained.desired_state == "DRAIN"
    assert stopped.desired_state == "STOP"
    assert stopped.generation == drained.generation + 1
    assert registry.list_workers()[0]["control"]["desired_state"] == "STOP"
    assert (
        tmp_path / "queue/workers/worker-control/control.json"
    ).is_file()
