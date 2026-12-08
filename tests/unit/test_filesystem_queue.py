from __future__ import annotations

import hashlib
import os
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from distributed_worker.domain.resources import AssignedResources, ResourceCapacity
from distributed_worker.domain.states import FailureReason, TaskState
from distributed_worker.domain.task_spec import ExecutionSpec, RetrySpec, TaskSpec
from distributed_worker.errors import ConflictError
from distributed_worker.filesystem.atomic import atomic_write_json, read_json
from distributed_worker.filesystem.models import (
    ClaimGrant,
    WorkerRegistration,
    WorkerSession,
)
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry


def _spec(cwd: Path, *, max_attempts: int = 2) -> TaskSpec:
    return TaskSpec(
        name="queue-smoke",
        execution=ExecutionSpec(argv=["echo", "ok"], cwd=str(cwd)),
        retry=RetrySpec(
            max_attempts=max_attempts,
            initial_delay_seconds=0,
            max_delay_seconds=0,
        ),
    )


def _session(worker_id: str, root: Path | None = None) -> WorkerSession:
    if root is None:
        return WorkerSession(
            worker_id=worker_id,
            session_token=f"session-{worker_id}",
            pid=1,
            process_create_time=1,
            started_at="2026-08-11T00:00:00Z",
            started_epoch=time.time(),
        )
    return _register_session(root, worker_id)


def _resources() -> AssignedResources:
    return AssignedResources(cpu_cores=1, ram_mib=1024)


def _register_session(root: Path, worker_id: str) -> WorkerSession:
    registry = WorkerRegistry(root)
    now = time.time()
    return registry.register(
        WorkerRegistration(
            worker_id=worker_id,
            hostname="remote-worker.example",
            agent_version="test",
            pid=999_999_999,
            process_create_time=now,
            capacity=ResourceCapacity(cpu_cores=2, ram_mib=4096),
            registered_at="2026-08-13T00:00:00Z",
            registered_epoch=now,
        )
    )


def _expire_claim(queue: FilesystemQueue, task_id: str) -> None:
    expired = time.time() - queue.claim_stale_seconds - 5
    claim_dir = queue.layout.claim_dir(task_id)
    owner_path = claim_dir / "owner.json"
    if owner_path.exists():
        owner = read_json(owner_path)
        owner["heartbeat_epoch"] = expired
        atomic_write_json(owner_path, owner)
        os.utime(owner_path, (expired, expired))
    if claim_dir.exists():
        os.utime(claim_dir, (expired, expired))


def _fail_once_on_path(monkeypatch: pytest.MonkeyPatch, expected_path: Path) -> None:
    import distributed_worker.filesystem.queue as queue_module

    original = queue_module.atomic_write_json  # type: ignore[attr-defined]
    failed = False

    def fail(path: Path, payload: dict[str, object], *, mode: int = 0o660) -> None:
        nonlocal failed
        if path == expected_path and not failed:
            failed = True
            raise OSError(f"injected write failure: {path.name}")
        original(path, payload, mode=mode)

    monkeypatch.setattr(queue_module, "atomic_write_json", fail)


def test_concurrent_claim_has_exactly_one_winner_and_unique_attempt_paths(
    tmp_path: Path,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])

    def claim(worker_id: str) -> ClaimGrant | None:
        return queue.try_claim(
            task_id,
            worker_session=_session(worker_id, queue.root),
            assigned_resources=_resources(),
            actor=worker_id,
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        grants = list(executor.map(claim, ["worker-a", "worker-b"]))

    winners = [grant for grant in grants if grant is not None]
    assert len(winners) == 1
    grant = winners[0]
    assert Path(grant.attempt.attempt_dir).is_dir()
    assert Path(grant.attempt.stdout_path).parent.name == "logs"

    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["echo", "ok"],
        actor="test",
    )
    queue.finish_attempt(grant, exit_code=0, actor="test")

    task = queue.get_task(task_id)
    assert task["state"] == TaskState.SUCCEEDED.value
    assert task["state_record"]["winning_attempt_id"] == grant.attempt.attempt_id
    assert len(task["attempts"]) == 1
    assert (queue.layout.task_dir(task_id) / "final.json").is_file()


def test_claim_records_worker_specific_recovery_timeout(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])

    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-recovery-window", queue.root),
        assigned_resources=_resources(),
        actor="test",
        recovery_timeout_seconds=12.5,
    )

    assert grant is not None
    owner = read_json(queue.layout.claim_dir(task_id) / "owner.json")
    assert owner["recovery_timeout_seconds"] == 12.5


def test_claim_requires_the_current_registered_worker_session(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    queue = FilesystemQueue(root)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])

    with pytest.raises(ConflictError, match="registered Worker session"):
        queue.try_claim(
            task_id,
            worker_session=_session("unregistered-worker"),
            assigned_resources=_resources(),
            actor="test",
        )

    session = _register_session(root, "worker-current-session")
    grant = queue.try_claim(
        task_id,
        worker_session=session,
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None


def test_replaced_worker_session_cannot_heartbeat_or_finish_claim(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    queue = FilesystemQueue(root)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    session = _register_session(root, "worker-replaced-session")
    grant = queue.try_claim(
        task_id,
        worker_session=session,
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    replacement = session.model_copy(update={"session_token": "replacement-session-token"})
    atomic_write_json(
        root / "workers/worker-replaced-session/session.json",
        replacement.model_dump(mode="json"),
    )

    with pytest.raises(ConflictError, match="session has been replaced"):
        queue.heartbeat(grant, actor="test")
    with pytest.raises(ConflictError, match="session has been replaced"):
        queue.finish_attempt(grant, exit_code=0, actor="test")


def test_rejected_claim_does_not_consume_execution_attempt(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None

    queue.reject_claim(
        grant,
        reason=FailureReason.CWD_UNAVAILABLE,
        message="missing cwd",
        actor="test",
    )

    state = queue.get_task(task_id)["state_record"]
    assert state["state"] == TaskState.FAILED.value
    assert state["attempt_count"] == 1
    assert state["execution_count"] == 1


def test_running_task_can_be_cancelled_and_manually_retried(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["sleep", "10"],
        actor="test",
    )

    cancelled = queue.cancel_task(task_id, reason="test cancel")
    assert cancelled["state"] == TaskState.CANCELLING.value
    assert queue.heartbeat(grant, actor="test") is True

    queue.finish_attempt(
        grant,
        exit_code=-15,
        failure_reason=FailureReason.CANCELLED_BY_USER,
        actor="test",
    )
    assert queue.get_task(task_id)["state"] == TaskState.CANCELLED.value

    retried = queue.retry_task(task_id)
    assert retried["state"] == TaskState.QUEUED.value
    assert retried["state_record"]["execution_count"] == 0


def test_cancel_state_write_failure_never_leaves_a_claimable_cancel_marker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    _fail_once_on_path(monkeypatch, queue.layout.state_path(task_id))

    with pytest.raises(OSError, match="injected write failure"):
        queue.cancel_task(task_id, reason="interrupted cancel")

    assert queue.get_task(task_id)["state"] == TaskState.QUEUED.value
    assert not queue.layout.cancel_path(task_id).exists()


def test_claim_reconciles_a_legacy_queued_task_with_cancel_marker(
    tmp_path: Path,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    atomic_write_json(
        queue.layout.cancel_path(task_id),
        {
            "task_id": task_id,
            "reason": "published before an interrupted state write",
            "requested_by": "test",
            "requested_at": "2026-08-14T00:00:00Z",
            "requested_epoch": time.time(),
        },
    )

    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-cancel-reconcile", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )

    assert grant is None
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.CANCELLED.value
    assert snapshot["state_record"]["cancel_reason"] == (
        "published before an interrupted state write"
    )


def test_retry_unlink_failure_keeps_task_terminal_and_unclaimable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    queue.cancel_task(task_id, reason="cancel before retry")
    cancel_path = queue.layout.cancel_path(task_id)
    original_unlink = Path.unlink

    def fail_cancel_unlink(path: Path, *args: object, **kwargs: object) -> None:
        if path == cancel_path:
            raise OSError("injected cancel marker unlink failure")
        original_unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", fail_cancel_unlink)

    with pytest.raises(OSError, match="injected cancel marker unlink failure"):
        queue.retry_task(task_id)

    assert queue.get_task(task_id)["state"] == TaskState.CANCELLED.value
    assert cancel_path.is_file()


def test_retry_state_write_failure_remains_terminal_after_marker_removal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    queue.cancel_task(task_id, reason="cancel before retry")
    _fail_once_on_path(monkeypatch, queue.layout.state_path(task_id))

    with pytest.raises(OSError, match="injected write failure"):
        queue.retry_task(task_id)

    assert queue.get_task(task_id)["state"] == TaskState.CANCELLED.value
    assert not queue.layout.cancel_path(task_id).exists()


def test_follow_logs_can_select_agent_stream(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path, max_attempts=1))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    Path(grant.attempt.agent_log_path).write_text("agent-event\n", encoding="utf-8")
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["echo", "ok"],
        actor="test",
    )
    queue.finish_attempt(grant, exit_code=0, actor="test")

    assert list(queue.follow_logs(task_id, streams=("agent",), poll_seconds=0)) == [
        ("agent", "agent-event\n")
    ]


def test_incomplete_claim_publication_is_recovered_after_lease_expiry(
    tmp_path: Path,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    claim_dir = queue.layout.claim_dir(task_id)
    claim_dir.mkdir()
    expired = time.time() - 10
    os.utime(claim_dir, (expired, expired))

    assert queue.reap_stale_claims() == 1
    assert not claim_dir.exists()
    assert queue.get_task(task_id)["state"] == TaskState.QUEUED.value


def test_committed_final_marker_repairs_interrupted_success_publication(
    tmp_path: Path,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["echo", "ok"],
        actor="test",
    )
    atomic_write_json(
        queue.layout.task_dir(task_id) / "final.json",
        {
            "schema_version": "distributedworker.final/v1",
            "task_id": task_id,
            "spec_digest": grant.task.digest(),
            "winning_attempt_id": grant.attempt.attempt_id,
            "attempt_no": grant.attempt.attempt_no,
            "claim_token_hash": hashlib.sha256(grant.claim_token.encode()).hexdigest(),
            "output_dir": grant.attempt.output_dir,
            "result_manifest": {},
            "published_at": "2026-08-12T00:00:00Z",
        },
    )
    _expire_claim(queue, task_id)

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.SUCCEEDED.value
    assert snapshot["attempts"][0]["state"] == "SUCCEEDED"


def test_claim_event_failure_does_not_archive_committed_claim(
    tmp_path: Path,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])

    def fail_event(*_args: object, **_kwargs: object) -> dict[str, object]:
        raise OSError("injected event failure")

    queue.events.append = fail_event  # type: ignore[method-assign]
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )

    assert grant is not None
    assert queue.layout.claim_dir(task_id).is_dir()
    assert queue.get_task(task_id)["state"] == TaskState.RUNNING.value


def test_queued_task_recovers_incomplete_claim_immediately(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=90)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    queue.layout.claim_dir(task_id).mkdir()

    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )

    assert grant is not None
    assert queue.get_task(task_id)["state"] == TaskState.RUNNING.value


def test_running_task_with_missing_claim_finalizes_current_attempt(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["echo", "ok"],
        actor="test",
    )
    shutil.rmtree(queue.layout.claim_dir(task_id))
    expired = time.time() - 10
    os.utime(queue.layout.state_path(task_id), (expired, expired))

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.RETRY_WAIT.value
    assert snapshot["state_record"]["execution_count"] == 1
    assert snapshot["state_record"]["current_attempt_id"] is None
    assert snapshot["attempts"][0]["state"] == "LOST"
    assert snapshot["attempts"][0]["failure_reason"] == "WORKER_LOST"


def test_cancelling_task_with_missing_claim_becomes_cancelled(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["echo", "ok"],
        actor="test",
    )
    queue.cancel_task(task_id, reason="cancel")
    shutil.rmtree(queue.layout.claim_dir(task_id))
    expired = time.time() - 10
    os.utime(queue.layout.state_path(task_id), (expired, expired))

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.CANCELLED.value
    assert snapshot["attempts"][0]["state"] == "CANCELLED"
    assert snapshot["attempts"][0]["failure_reason"] == "CANCELLED_BY_USER"


@pytest.mark.parametrize("failed_document", ["attempt.json", "state.json", "owner.json"])
def test_mark_started_crash_is_recovered_as_an_executed_attempt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failed_document: str,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    expected_path = {
        "attempt.json": Path(grant.attempt.attempt_dir) / "attempt.json",
        "state.json": queue.layout.state_path(task_id),
        "owner.json": queue.layout.claim_dir(task_id) / "owner.json",
    }[failed_document]
    _fail_once_on_path(monkeypatch, expected_path)

    with pytest.raises(OSError, match="injected write failure"):
        queue.mark_started(
            grant,
            pid=123,
            process_create_time=456,
            argv=["echo", "ok"],
            actor="test",
        )
    monkeypatch.undo()
    _expire_claim(queue, task_id)

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state_record"]["execution_count"] == 1
    assert snapshot["attempts"][0]["started_at"] is not None
    assert snapshot["attempts"][0]["state"] == "LOST"


@pytest.mark.parametrize("failed_document", ["attempt.json", "state.json"])
def test_failed_finish_crash_replays_committed_completion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failed_document: str,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path, max_attempts=1))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["false"],
        actor="test",
    )
    expected_path = (
        Path(grant.attempt.attempt_dir) / "attempt.json"
        if failed_document == "attempt.json"
        else queue.layout.state_path(task_id)
    )
    _fail_once_on_path(monkeypatch, expected_path)

    with pytest.raises(OSError, match="injected write failure"):
        queue.finish_attempt(grant, exit_code=1, actor="test")
    monkeypatch.undo()
    _expire_claim(queue, task_id)

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.FAILED.value
    assert snapshot["state_record"]["current_attempt_id"] is None
    assert snapshot["attempts"][0]["state"] == "FAILED"
    assert snapshot["attempts"][0]["exit_code"] == 1
    assert not queue.layout.claim_dir(task_id).exists()


@pytest.mark.parametrize("failed_document", ["attempt.json", "state.json"])
def test_successful_finish_crash_replays_finalized_completion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failed_document: str,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["true"],
        actor="test",
    )
    expected_path = (
        Path(grant.attempt.attempt_dir) / "attempt.json"
        if failed_document == "attempt.json"
        else queue.layout.state_path(task_id)
    )
    _fail_once_on_path(monkeypatch, expected_path)

    with pytest.raises(OSError, match="injected write failure"):
        queue.finish_attempt(grant, exit_code=0, actor="test")
    monkeypatch.undo()
    _expire_claim(queue, task_id)

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.SUCCEEDED.value
    assert snapshot["state_record"]["winning_attempt_id"] == grant.attempt.attempt_id
    assert snapshot["attempts"][0]["state"] == "SUCCEEDED"
    assert (queue.layout.task_dir(task_id) / "final.json").is_file()


def test_stale_claim_replays_matching_wrapper_success_status(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["true"],
        actor="test",
    )
    atomic_write_json(
        Path(grant.attempt.attempt_dir) / "process-status.json",
        {
            "schema_version": "distributedworker.process-status/v1",
            "task_id": task_id,
            "attempt_id": grant.attempt.attempt_id,
            "attempt_no": grant.attempt.attempt_no,
            "claim_token_hash": hashlib.sha256(grant.claim_token.encode()).hexdigest(),
            "command_started": True,
            "exit_code": 0,
            "launch_error": "",
            "supervision_lost": False,
            "finished_epoch": time.time(),
        },
    )
    _expire_claim(queue, task_id)

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.SUCCEEDED.value
    assert snapshot["state_record"]["execution_count"] == 1
    assert snapshot["attempts"][0]["state"] == "SUCCEEDED"
    assert snapshot["attempts"][0]["exit_code"] == 0
    assert (queue.layout.task_dir(task_id) / "final.json").is_file()


def test_replaced_worker_session_cannot_replay_wrapper_status(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path, max_attempts=1))["task_id"])
    old_session = _session("worker-a", queue.root)
    grant = queue.try_claim(
        task_id,
        worker_session=old_session,
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["true"],
        actor="test",
    )
    atomic_write_json(
        Path(grant.attempt.attempt_dir) / "process-status.json",
        {
            "schema_version": "distributedworker.process-status/v1",
            "task_id": task_id,
            "attempt_id": grant.attempt.attempt_id,
            "attempt_no": grant.attempt.attempt_no,
            "claim_token_hash": hashlib.sha256(grant.claim_token.encode()).hexdigest(),
            "command_started": True,
            "exit_code": 0,
            "launch_error": "",
            "supervision_lost": False,
            "finished_epoch": time.time(),
        },
    )
    replacement = _session("worker-a", queue.root)
    assert replacement.session_token != old_session.session_token
    _expire_claim(queue, task_id)

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.FAILED.value
    assert snapshot["attempts"][0]["state"] == "LOST"
    assert snapshot["attempts"][0]["failure_reason"] == FailureReason.WORKER_LOST.value


def test_wrapper_status_recovery_preserves_oom_retry_classification(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    spec = TaskSpec(
        name="wrapper-oom-recovery",
        execution=ExecutionSpec(argv=["python", "train.py"], cwd=str(tmp_path)),
        retry=RetrySpec(
            max_attempts=2,
            initial_delay_seconds=0,
            max_delay_seconds=0,
            retry_on=[FailureReason.OOM],
        ),
    )
    task_id = str(queue.submit(spec)["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["python", "train.py"],
        actor="test",
    )
    Path(grant.attempt.stderr_path).write_text(
        "CUDA error: out of memory\n", encoding="utf-8"
    )
    atomic_write_json(
        Path(grant.attempt.attempt_dir) / "process-status.json",
        {
            "schema_version": "distributedworker.process-status/v1",
            "task_id": task_id,
            "attempt_id": grant.attempt.attempt_id,
            "attempt_no": grant.attempt.attempt_no,
            "claim_token_hash": hashlib.sha256(grant.claim_token.encode()).hexdigest(),
            "command_started": True,
            "exit_code": 1,
            "launch_error": "",
            "supervision_lost": False,
            "finished_epoch": time.time(),
        },
    )
    _expire_claim(queue, task_id)

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.RETRY_WAIT.value
    assert snapshot["attempts"][0]["failure_reason"] == FailureReason.OOM.value


@pytest.mark.parametrize(
    "failed_document", ["completion.json", "attempt.json", "state.json"]
)
def test_success_commit_cannot_be_overwritten_by_reentrant_failure_report(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failed_document: str,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["true"],
        actor="test",
    )
    expected_path = {
        "completion.json": Path(grant.attempt.attempt_dir) / "completion.json",
        "attempt.json": Path(grant.attempt.attempt_dir) / "attempt.json",
        "state.json": queue.layout.state_path(task_id),
    }[failed_document]
    _fail_once_on_path(monkeypatch, expected_path)

    with pytest.raises(OSError, match="injected write failure"):
        queue.finish_attempt(grant, exit_code=0, actor="test")
    monkeypatch.undo()
    completed = queue.finish_attempt(
        grant,
        exit_code=None,
        failure_reason=FailureReason.LAUNCH_ERROR,
        message="secondary failure report",
        actor="test",
        consume_unstarted=True,
    )

    snapshot = queue.get_task(task_id)
    assert completed.state.value == "SUCCEEDED"
    assert snapshot["state"] == TaskState.SUCCEEDED.value
    assert snapshot["attempts"][0]["state"] == "SUCCEEDED"
    assert snapshot["attempts"][0]["failure_reason"] is None
    assert not queue.layout.claim_dir(task_id).exists()


def test_claim_state_write_failure_is_recovered_before_next_attempt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    _fail_once_on_path(monkeypatch, queue.layout.state_path(task_id))

    with pytest.raises(OSError, match="injected write failure"):
        queue.try_claim(
            task_id,
            worker_session=_session("worker-a", queue.root),
            assigned_resources=_resources(),
            actor="test",
        )
    monkeypatch.undo()

    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-b", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    attempts = queue.get_task(task_id)["attempts"]
    assert [attempt["attempt_no"] for attempt in attempts] == [1, 2]
    assert attempts[0]["state"] == "REJECTED"
    assert attempts[1]["state"] == "CLAIMED"


def test_claim_attempt_write_failure_reserves_attempt_number(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import distributed_worker.filesystem.queue as queue_module

    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    original = queue_module.atomic_write_json  # type: ignore[attr-defined]

    def fail_attempt(path: Path, payload: dict[str, object], *, mode: int = 0o660) -> None:
        if path.name == "attempt.json":
            raise OSError("injected attempt write failure")
        original(path, payload, mode=mode)

    monkeypatch.setattr(queue_module, "atomic_write_json", fail_attempt)
    with pytest.raises(OSError, match="injected attempt write failure"):
        queue.try_claim(
            task_id,
            worker_session=_session("worker-a", queue.root),
            assigned_resources=_resources(),
            actor="test",
        )
    monkeypatch.undo()

    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-b", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    assert grant.attempt.attempt_no == 2


def test_final_marker_repairs_success_when_claim_directory_is_missing(
    tmp_path: Path,
) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["true"],
        actor="test",
    )
    atomic_write_json(
        queue.layout.task_dir(task_id) / "final.json",
        {
            "schema_version": "distributedworker.final/v1",
            "task_id": task_id,
            "spec_digest": grant.task.digest(),
            "winning_attempt_id": grant.attempt.attempt_id,
            "attempt_no": grant.attempt.attempt_no,
            "claim_token_hash": hashlib.sha256(grant.claim_token.encode()).hexdigest(),
            "output_dir": grant.attempt.output_dir,
            "result_manifest": {},
            "published_at": "2026-08-12T00:00:00Z",
        },
    )
    shutil.rmtree(queue.layout.claim_dir(task_id))
    expired = time.time() - 10
    os.utime(queue.layout.state_path(task_id), (expired, expired))

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.SUCCEEDED.value
    assert snapshot["attempts"][0]["state"] == "SUCCEEDED"


def test_manual_retry_archives_unfinished_terminal_claim(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue")
    task_id = str(queue.submit(_spec(tmp_path, max_attempts=1))["task_id"])
    grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-a", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=123,
        process_create_time=456,
        argv=["false"],
        actor="test",
    )
    queue.finish_attempt(grant, exit_code=1, actor="test")
    archived = next((queue.layout.archive / "claims").iterdir())
    os.rename(archived, queue.layout.claim_dir(task_id))

    queue.retry_task(task_id)
    next_grant = queue.try_claim(
        task_id,
        worker_session=_session("worker-b", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )

    assert next_grant is not None
    assert queue.get_task(task_id)["state"] == TaskState.RUNNING.value
    assert next_grant.attempt.attempt_no == 2


def test_stale_attempt_after_manual_retry_uses_only_new_retry_budget(tmp_path: Path) -> None:
    queue = FilesystemQueue(tmp_path / "queue", claim_stale_seconds=3)
    task_id = str(queue.submit(_spec(tmp_path, max_attempts=2))["task_id"])
    for attempt_index in range(2):
        grant = queue.try_claim(
            task_id,
            worker_session=_session(f"old-worker-{attempt_index}", queue.root),
            assigned_resources=_resources(),
            actor="test",
        )
        assert grant is not None
        queue.mark_started(
            grant,
            pid=123 + attempt_index,
            process_create_time=456 + attempt_index,
            argv=["false"],
            actor="test",
        )
        queue.finish_attempt(grant, exit_code=1, actor="test")
    assert queue.get_task(task_id)["state"] == TaskState.FAILED.value

    queue.retry_task(task_id)
    grant = queue.try_claim(
        task_id,
        worker_session=_session("new-worker", queue.root),
        assigned_resources=_resources(),
        actor="test",
    )
    assert grant is not None
    queue.mark_started(
        grant,
        pid=999,
        process_create_time=999,
        argv=["sleep", "1"],
        actor="test",
    )
    _expire_claim(queue, task_id)

    assert queue.reap_stale_claims() == 1
    snapshot = queue.get_task(task_id)
    assert snapshot["state"] == TaskState.RETRY_WAIT.value
    assert snapshot["state_record"]["execution_count"] == 1
