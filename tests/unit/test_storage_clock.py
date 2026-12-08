from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from distributed_worker.agent.daemon import AgentDaemon
from distributed_worker.config import AgentSettings
from distributed_worker.domain.resources import AssignedResources, ResourceCapacity
from distributed_worker.domain.states import TaskState
from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.atomic import atomic_write_json, read_json
from distributed_worker.filesystem.clock import SharedStorageClock
from distributed_worker.filesystem.models import (
    TaskStateRecord,
    WorkerRegistration,
    WorkerSession,
)
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry


def _session(root: Path) -> WorkerSession:
    now = time.time()
    return WorkerRegistry(root).register(
        WorkerRegistration(
            worker_id="worker-clock-test",
            hostname="remote-worker.example",
            agent_version="test",
            pid=999_999_999,
            process_create_time=now,
            capacity=ResourceCapacity(cpu_cores=2, ram_mib=4096),
            registered_at="2026-08-12T00:00:00Z",
            registered_epoch=now,
        )
    )


@pytest.mark.parametrize("offset_seconds", [-20.0, 20.0])
def test_storage_clock_reports_positive_and_negative_local_skew(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    offset_seconds: float,
) -> None:
    actual_time = time.time
    monkeypatch.setattr(
        "distributed_worker.filesystem.clock.time.time",
        lambda: actual_time() + offset_seconds,
    )

    report = SharedStorageClock(tmp_path).report(max_clock_skew_seconds=5)

    assert report["ok"] is False
    assert float(report["estimated_skew_seconds"]) == pytest.approx(offset_seconds, abs=0.5)


def test_queue_clock_gate_rejects_excessive_skew(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    sample = queue.clock._sample
    queue.clock._sample = sample.__class__(
        storage_epoch=sample.storage_epoch,
        local_midpoint_epoch=sample.local_midpoint_epoch + 30,
        sampled_monotonic=sample.sampled_monotonic,
        estimated_skew_seconds=30,
        uncertainty_seconds=0,
    )
    queue.clock.refresh = lambda: None  # type: ignore[method-assign]

    with pytest.raises(DistributedWorkerError) as error:
        queue.require_clock_synchronized(max_clock_skew_seconds=5)

    assert error.value.code == "CLOCK_SKEW_EXCEEDED"
    assert error.value.details["ok"] is False


def test_agent_checks_clock_before_worker_registration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    checked: list[float] = []

    def reject_clock(self: FilesystemQueue, *, max_clock_skew_seconds: float = 5) -> None:
        checked.append(max_clock_skew_seconds)
        raise DistributedWorkerError("CLOCK_SKEW_EXCEEDED", "test clock skew")

    monkeypatch.setattr(FilesystemQueue, "require_clock_synchronized", reject_clock)
    FilesystemQueue(tmp_path / "queue")

    with pytest.raises(DistributedWorkerError, match="test clock skew"):
        AgentDaemon(
            AgentSettings(
                root=tmp_path / "queue",
                worker_id="worker-clock-test",
                max_clock_skew_seconds=2.5,
            )
        )

    assert checked == [2.5]
    assert not (tmp_path / "queue/workers/worker-clock-test").exists()


def test_claim_expiry_uses_owner_file_mtime_not_json_wall_clock(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(
        queue.submit(
            TaskSpec(
                name="clock-lease",
                execution=ExecutionSpec(argv=["echo", "ok"], cwd=str(tmp_path)),
            )
        )["task_id"]
    )
    grant = queue.try_claim(
        task_id,
        worker_session=_session(queue.root),
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=1024),
        actor="test",
    )
    assert grant is not None
    owner_path = queue.layout.claim_dir(task_id) / "owner.json"
    owner = read_json(owner_path)
    owner["heartbeat_epoch"] = queue.clock.now_epoch() + 86_400
    atomic_write_json(owner_path, owner)
    expired = queue.clock.now_epoch() - 10
    os.utime(owner_path, (expired, expired))

    assert queue.reap_stale_claims() == 1
    assert queue.get_task(task_id)["state"] == TaskState.RETRY_WAIT.value


def test_fresh_owner_file_is_not_reaped_for_stale_json_wall_clock(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(
        queue.submit(
            TaskSpec(
                name="clock-lease",
                execution=ExecutionSpec(argv=["echo", "ok"], cwd=str(tmp_path)),
            )
        )["task_id"]
    )
    grant = queue.try_claim(
        task_id,
        worker_session=_session(queue.root),
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=1024),
        actor="test",
    )
    assert grant is not None
    owner_path = queue.layout.claim_dir(task_id) / "owner.json"
    owner = read_json(owner_path)
    owner["heartbeat_epoch"] = 1
    atomic_write_json(owner_path, owner)

    assert queue.reap_stale_claims() == 0
    assert queue.get_task(task_id)["state"] == TaskState.RUNNING.value


def test_candidate_retry_timing_uses_storage_clock_not_local_wall_clock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(
        queue.submit(
            TaskSpec(
                name="clock-retry",
                execution=ExecutionSpec(argv=["echo", "ok"], cwd=str(tmp_path)),
            )
        )["task_id"]
    )
    state_path = queue.layout.state_path(task_id)
    state = TaskStateRecord.model_validate(read_json(state_path))
    state.state = TaskState.RETRY_WAIT
    state.next_eligible_epoch = queue.clock.now_epoch() + 30
    atomic_write_json(state_path, state.model_dump(mode="json"))
    monkeypatch.setattr("distributed_worker.filesystem.queue.time.time", lambda: 10**20)

    assert (
        queue.candidate_task_ids(
            worker_id="worker-clock-test",
            accepted_queues={"default"},
        )
        == []
    )
