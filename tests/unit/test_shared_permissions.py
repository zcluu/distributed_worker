from __future__ import annotations

import os
import stat
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import psutil

from distributed_worker.agent.process_wrapper import main as wrapper_main
from distributed_worker.config import save_root_config
from distributed_worker.domain.resources import (
    AssignedResources,
    ResourceCapacity,
    ResourceSnapshot,
)
from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.filesystem.models import WorkerRegistration
from distributed_worker.filesystem.permissions import create_shared_directory
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry


@contextmanager
def _process_umask(value: int) -> Iterator[None]:
    previous = os.umask(value)
    try:
        yield
    finally:
        os.umask(previous)


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def test_shared_queue_tree_ignores_restrictive_process_umask(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    with _process_umask(0o077):
        queue = FilesystemQueue(root)
        task_id = str(
            queue.submit(
                TaskSpec(
                    name="permission-test",
                    execution=ExecutionSpec(argv=["true"], cwd=str(tmp_path)),
                )
            )["task_id"]
        )
        registry = WorkerRegistry(root)
        process = psutil.Process(os.getpid())
        now = time.time()
        session = registry.register(
            WorkerRegistration(
                worker_id="worker-permissions",
                hostname="test-host",
                agent_version="test",
                pid=os.getpid(),
                process_create_time=process.create_time(),
                capacity=ResourceCapacity(cpu_cores=1, ram_mib=128),
                registered_at="2026-08-12T00:00:00Z",
                registered_epoch=now,
            )
        )
        registry.heartbeat(
            session,
            ResourceSnapshot(cpu_available=1, ram_available_mib=128),
            [],
        )
        grant = queue.try_claim(
            task_id,
            worker_session=session,
            assigned_resources=AssignedResources(cpu_cores=1, ram_mib=128),
            actor="worker-permissions",
        )

    assert grant is not None
    directories = [root, *(path for path in root.rglob("*") if path.is_dir())]
    assert all(_mode(path) == 0o2770 for path in directories)
    assert all(_mode(path) == 0o660 for path in root.rglob("*") if path.is_file())


def test_workload_files_use_shared_umask(tmp_path: Path) -> None:
    output_dir = tmp_path / "output"
    create_shared_directory(output_dir)
    output_path = output_dir / "result.json"
    nested_dir = output_dir / "artifacts"
    status_path = output_dir / "process-status.json"

    with _process_umask(0o077):
        exit_code = wrapper_main(
            [
                "--status-path",
                str(status_path),
                "--task-id",
                "tsk-permissions",
                "--attempt-id",
                "att-permissions",
                "--attempt-no",
                "1",
                "--claim-token-hash",
                "test-claim-hash",
                "--parent-pid",
                str(os.getpid()),
                "--parent-create-time",
                str(psutil.Process(os.getpid()).create_time()),
                "--watchdog-seconds",
                "3",
                "--terminate-grace-seconds",
                "3",
                "--",
                sys.executable,
                "-c",
                (
                    "from pathlib import Path; "
                    f"Path({str(nested_dir)!r}).mkdir(); "
                    f"Path({str(output_path)!r}).write_text('ok')"
                ),
            ]
        )

    assert exit_code == 0
    assert _mode(output_path) == 0o660
    assert _mode(nested_dir) == 0o2770
    assert _mode(status_path) == 0o660


def test_private_config_remains_owner_only_with_permissive_umask(tmp_path: Path) -> None:
    config_path = tmp_path / "config" / "config.toml"
    with _process_umask(0o000):
        save_root_config(tmp_path / "queue", path=config_path)

    assert _mode(config_path) == 0o600
