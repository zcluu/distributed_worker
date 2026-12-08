from __future__ import annotations

import hashlib
import os
import secrets
import shutil
import time
from collections.abc import Iterator
from contextlib import AbstractContextManager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from distributed_worker.domain.resources import AssignedResources
from distributed_worker.domain.states import (
    TERMINAL_ATTEMPT_STATES,
    TERMINAL_TASK_STATES,
    AttemptState,
    FailureReason,
    TaskState,
)
from distributed_worker.domain.task_spec import TaskSpec, render_value
from distributed_worker.errors import ConflictError, DistributedWorkerError, NotFoundError
from distributed_worker.failure_detection import stderr_mentions_oom
from distributed_worker.filesystem.atomic import atomic_write_json, read_json, try_read_json
from distributed_worker.filesystem.clock import SharedStorageClock
from distributed_worker.filesystem.events import EventStore
from distributed_worker.filesystem.ids import new_id
from distributed_worker.filesystem.layout import QueueLayout
from distributed_worker.filesystem.locks import file_lock
from distributed_worker.filesystem.models import (
    AttemptRecord,
    ClaimGrant,
    ClaimOwner,
    ProcessStatus,
    TaskStateRecord,
    WorkerSession,
)
from distributed_worker.filesystem.permissions import (
    create_shared_directory,
    create_shared_file,
)


class FilesystemQueue:
    def __init__(
        self,
        root: Path,
        *,
        claim_stale_seconds: float = 90,
        lock_timeout_seconds: float = 10,
        create: bool = True,
    ) -> None:
        if claim_stale_seconds < 3:
            raise ValueError("claim_stale_seconds must be at least 3")
        self.layout = QueueLayout.from_root(root)
        if create:
            self.layout.initialize()
        else:
            self.layout.require_initialized()
        self.clock = SharedStorageClock(self.layout.temporary)
        self.claim_stale_seconds = claim_stale_seconds
        self.lock_timeout_seconds = lock_timeout_seconds
        self.events = EventStore(self.layout.events)

    @property
    def root(self) -> Path:
        return self.layout.root

    def get_spec(self, task_id: str) -> TaskSpec:
        return self._load_spec(task_id)

    def submit(self, spec: TaskSpec, *, actor: str = "cli") -> dict[str, Any]:
        cwd = Path(spec.execution.cwd)
        if not cwd.is_dir():
            raise DistributedWorkerError(
                "CWD_UNAVAILABLE",
                f"task cwd does not exist or is not a directory: {cwd}",
                details={"cwd": str(cwd)},
            )
        for _ in range(10):
            task_id = new_id("tsk")
            target = self.layout.task_dir(task_id)
            staging = self.layout.staging_dir(task_id)
            try:
                create_shared_directory(staging)
                now = self._utcnow()
                state = TaskStateRecord(
                    task_id=task_id,
                    created_at=_iso(now),
                    created_epoch=now.timestamp(),
                    updated_at=_iso(now),
                    updated_epoch=now.timestamp(),
                )
                atomic_write_json(staging / "spec.json", spec.model_dump(mode="json"))
                atomic_write_json(staging / "state.json", state.model_dump(mode="json"))
                create_shared_directory(staging / "control")
                create_shared_directory(staging / "attempts")
                try:
                    os.rename(staging, target)
                except FileExistsError:
                    continue
                self.events.append(
                    "TASK_SUBMITTED",
                    "task",
                    task_id,
                    {"name": spec.name, "project": spec.project, "spec_digest": spec.digest()},
                    actor=actor,
                )
                return self.get_task(task_id)
            finally:
                shutil.rmtree(staging, ignore_errors=True)
        raise DistributedWorkerError("ID_COLLISION", "could not allocate a unique task ID")

    def get_task(self, task_id: str) -> dict[str, Any]:
        spec = self._load_spec(task_id)
        state = self._load_state(task_id)
        attempts = self.list_attempts(task_id)
        current = next(
            (
                attempt
                for attempt in attempts
                if attempt.get("attempt_id") == state.current_attempt_id
            ),
            None,
        )
        return {
            "task_id": task_id,
            "name": spec.name,
            "project": spec.project,
            "queue": spec.queue,
            "priority": spec.priority,
            "state": state.state.value,
            "spec": spec.model_dump(mode="json"),
            "state_record": state.model_dump(mode="json"),
            "current_attempt": current,
            "attempts": attempts,
        }

    def list_tasks(
        self,
        *,
        project: str | None = None,
        state: TaskState | str | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        expected_state = TaskState(state) if state is not None else None
        items: list[dict[str, Any]] = []
        for task_dir in self.layout.tasks.iterdir():
            if not task_dir.is_dir():
                continue
            try:
                spec = TaskSpec.model_validate(read_json(task_dir / "spec.json"))
                record = TaskStateRecord.model_validate(read_json(task_dir / "state.json"))
            except (FileNotFoundError, ValueError, DistributedWorkerError):
                continue
            if project is not None and spec.project != project:
                continue
            if expected_state is not None and record.state != expected_state:
                continue
            items.append(
                {
                    "task_id": record.task_id,
                    "name": spec.name,
                    "project": spec.project,
                    "queue": spec.queue,
                    "priority": spec.priority,
                    "state": record.state.value,
                    "attempt_count": record.attempt_count,
                    "current_attempt_id": record.current_attempt_id,
                    "winning_attempt_id": record.winning_attempt_id,
                    "created_at": record.created_at,
                    "updated_at": record.updated_at,
                    "last_failure_reason": (
                        record.last_failure_reason.value if record.last_failure_reason else None
                    ),
                    "last_error": record.last_error,
                }
            )
        items.sort(key=lambda item: (str(item["created_at"]), str(item["task_id"])), reverse=True)
        return items[:limit]

    def list_attempts(self, task_id: str) -> list[dict[str, Any]]:
        if not self.layout.task_dir(task_id).is_dir():
            raise NotFoundError("task", task_id)
        attempts: list[AttemptRecord] = []
        for path in self.layout.attempts_dir(task_id).glob("*/attempt.json"):
            try:
                attempts.append(AttemptRecord.model_validate(read_json(path)))
            except (FileNotFoundError, ValueError, DistributedWorkerError):
                continue
        attempts.sort(key=lambda item: item.attempt_no)
        return [attempt.model_dump(mode="json") for attempt in attempts]

    def candidate_task_ids(
        self,
        *,
        worker_id: str,
        accepted_queues: set[str],
        limit: int = 500,
    ) -> list[str]:
        self.reap_stale_claims()
        now = self.clock.now_epoch()
        candidates: list[tuple[int, float, str]] = []
        for task_dir in self.layout.tasks.iterdir():
            if not task_dir.is_dir():
                continue
            try:
                spec = TaskSpec.model_validate(read_json(task_dir / "spec.json"))
                state = TaskStateRecord.model_validate(read_json(task_dir / "state.json"))
            except (FileNotFoundError, ValueError, DistributedWorkerError):
                continue
            if state.state not in {TaskState.QUEUED, TaskState.RETRY_WAIT}:
                continue
            if state.next_eligible_epoch > now or spec.queue not in accepted_queues:
                continue
            if worker_id in spec.resources.forbidden_worker_ids:
                continue
            if state.avoid_worker_id == worker_id and state.avoid_worker_until_epoch > now:
                continue
            candidates.append((-spec.priority, state.created_epoch, state.task_id))
        candidates.sort()
        return [task_id for _priority, _created, task_id in candidates[:limit]]

    def try_claim(
        self,
        task_id: str,
        *,
        worker_session: WorkerSession,
        assigned_resources: AssignedResources,
        actor: str,
        recovery_timeout_seconds: float | None = None,
    ) -> ClaimGrant | None:
        recovery_timeout = (
            self.claim_stale_seconds
            if recovery_timeout_seconds is None
            else recovery_timeout_seconds
        )
        if recovery_timeout < 1:
            raise ValueError("recovery_timeout_seconds must be at least 1")
        self._require_current_worker_session(
            worker_session.worker_id,
            worker_session.session_token,
        )
        with self._task_lock(task_id):
            self._require_current_worker_session(
                worker_session.worker_id,
                worker_session.session_token,
            )
            spec = self._load_spec(task_id)
            state = self._load_state(task_id)
            if (
                state.state in {TaskState.QUEUED, TaskState.RETRY_WAIT}
                and self.layout.cancel_path(task_id).exists()
            ):
                self._cancel_from_marker_locked(state)
                return None
            claim_dir = self.layout.claim_dir(task_id)
            if (
                state.state in {TaskState.QUEUED, TaskState.RETRY_WAIT}
                and claim_dir.exists()
            ):
                if not self._repair_committed_completion_locked(
                    spec, state, actor="system:claim"
                ):
                    self._recover_incomplete_claim_locked(state, actor="system:claim")
                state = self._load_state(task_id)
            self._recover_stale_locked(spec, state)
            state = self._load_state(task_id)
            now_epoch = self.clock.now_epoch()
            if state.state not in {TaskState.QUEUED, TaskState.RETRY_WAIT}:
                return None
            if state.next_eligible_epoch > now_epoch:
                return None
            if state.execution_count >= spec.retry.max_attempts:
                self._mark_exhausted_locked(state)
                return None
            try:
                create_shared_directory(claim_dir)
            except FileExistsError:
                return None
            try:
                now = self._utcnow()
                attempt_id = new_id("att")
                attempt_no = state.attempt_count + 1
                token = secrets.token_urlsafe(32)
                attempt_dir = self.layout.attempt_dir(task_id, attempt_no, attempt_id)
                log_dir = attempt_dir / "logs"
                output_dir = attempt_dir / "output"
                create_shared_directory(log_dir, parents=True)
                create_shared_directory(output_dir)
                for log_name in ("stdout.log", "stderr.log", "agent.jsonl"):
                    create_shared_file(log_dir / log_name)
                attempt = AttemptRecord(
                    attempt_id=attempt_id,
                    attempt_no=attempt_no,
                    task_id=task_id,
                    state=AttemptState.CLAIMED,
                    worker_id=worker_session.worker_id,
                    worker_session_token=worker_session.session_token,
                    claim_token_hash=_token_hash(token),
                    assigned_resources=assigned_resources,
                    resolved_cwd=spec.execution.cwd,
                    attempt_dir=str(attempt_dir),
                    stdout_path=str(log_dir / "stdout.log"),
                    stderr_path=str(log_dir / "stderr.log"),
                    agent_log_path=str(log_dir / "agent.jsonl"),
                    output_dir=str(output_dir),
                    claimed_at=_iso(now),
                    claimed_epoch=now.timestamp(),
                    last_heartbeat_at=_iso(now),
                    last_heartbeat_epoch=now.timestamp(),
                )
                owner = ClaimOwner(
                    task_id=task_id,
                    attempt_id=attempt_id,
                    attempt_no=attempt_no,
                    worker_id=worker_session.worker_id,
                    worker_session_token=worker_session.session_token,
                    claim_token=token,
                    assigned_resources=assigned_resources,
                    claimed_at=_iso(now),
                    claimed_epoch=now.timestamp(),
                    heartbeat_at=_iso(now),
                    heartbeat_epoch=now.timestamp(),
                    recovery_timeout_seconds=recovery_timeout,
                )
                atomic_write_json(claim_dir / "owner.json", owner.model_dump(mode="json"))
                atomic_write_json(attempt_dir / "attempt.json", attempt.model_dump(mode="json"))
                state.state = TaskState.RUNNING
                state.attempt_count = attempt_no
                state.current_attempt_id = attempt_id
                state.next_eligible_epoch = 0
                self._touch_state(state, now)
                self._write_state(state)
                grant = ClaimGrant(
                    task=spec,
                    state=state,
                    attempt=attempt,
                    claim_token=token,
                )
                with suppress(OSError, DistributedWorkerError):
                    self.events.append(
                        "ATTEMPT_CLAIMED",
                        "attempt",
                        attempt_id,
                        {
                            "task_id": task_id,
                            "worker_id": worker_session.worker_id,
                            "attempt_no": attempt_no,
                            "gpu_uuids": assigned_resources.gpu_uuids,
                        },
                        actor=actor,
                    )
                return grant
            except BaseException:
                # Leave a partial publication visible. A later claimant can reject
                # durable attempt metadata and advance attempt_count before archiving.
                raise

    def mark_started(
        self,
        grant: ClaimGrant,
        *,
        pid: int,
        process_create_time: float,
        argv: list[str],
        actor: str,
    ) -> AttemptRecord:
        with self._task_lock(grant.attempt.task_id):
            owner, state, attempt = self._owned_locked(grant)
            if attempt.state != AttemptState.CLAIMED:
                raise ConflictError(
                    "ATTEMPT_NOT_CLAIMED", f"attempt is already {attempt.state.value}"
                )
            now = self._utcnow()
            attempt.state = AttemptState.RUNNING
            attempt.pid = pid
            attempt.process_create_time = process_create_time
            attempt.started_at = _iso(now)
            attempt.last_heartbeat_at = _iso(now)
            attempt.last_heartbeat_epoch = now.timestamp()
            state.execution_count += 1
            self._touch_state(state, now)
            owner.heartbeat_at = _iso(now)
            owner.heartbeat_epoch = now.timestamp()
            atomic_write_json(
                Path(attempt.attempt_dir) / "start.json",
                {
                    "schema_version": "distributedworker.start/v1",
                    "task_id": attempt.task_id,
                    "attempt_id": attempt.attempt_id,
                    "attempt_no": attempt.attempt_no,
                    "claim_token_hash": attempt.claim_token_hash,
                    "pid": pid,
                    "process_create_time": process_create_time,
                    "started_at": attempt.started_at,
                    "execution_count": state.execution_count,
                    "argv": argv,
                },
            )
            self._write_attempt(attempt)
            self._write_state(state)
            self._write_owner(owner)
            with suppress(OSError, DistributedWorkerError):
                self.events.append(
                    "ATTEMPT_STARTED",
                    "attempt",
                    attempt.attempt_id,
                    {"task_id": attempt.task_id, "pid": pid, "argv": argv},
                    actor=actor,
                )
            return attempt

    def heartbeat(self, grant: ClaimGrant, *, actor: str) -> bool:
        del actor
        with self._task_lock(grant.attempt.task_id):
            owner, state, attempt = self._owned_locked(grant)
            now = self._utcnow()
            owner.heartbeat_at = _iso(now)
            owner.heartbeat_epoch = now.timestamp()
            attempt.last_heartbeat_at = _iso(now)
            attempt.last_heartbeat_epoch = now.timestamp()
            self._write_owner(owner)
            self._write_attempt(attempt)
            return (
                state.state == TaskState.CANCELLING
                or self.layout.cancel_path(grant.attempt.task_id).exists()
            )

    def reject_claim(
        self,
        grant: ClaimGrant,
        *,
        reason: FailureReason,
        message: str,
        actor: str,
    ) -> AttemptRecord:
        with self._task_lock(grant.attempt.task_id):
            owner, state, attempt = self._owned_locked(grant)
            now = self._utcnow()
            attempt.state = AttemptState.REJECTED
            attempt.failure_reason = reason
            attempt.error_message = message[:10_000]
            attempt.finished_at = _iso(now)
            attempt.last_heartbeat_at = _iso(now)
            attempt.last_heartbeat_epoch = now.timestamp()
            state.state = TaskState.FAILED
            state.execution_count += 1
            state.current_attempt_id = None
            state.next_eligible_epoch = 0
            state.last_failure_reason = reason
            state.last_error = message[:10_000]
            self._touch_state(state, now)
            self._publish_completion(grant.task, state, attempt, owner)
            self._write_attempt(attempt)
            self._write_state(state)
            self._archive_claim(grant.attempt.task_id, "rejected")
            with suppress(OSError, DistributedWorkerError):
                self.events.append(
                    "ATTEMPT_REJECTED",
                    "attempt",
                    attempt.attempt_id,
                    {
                        "task_id": attempt.task_id,
                        "reason": reason.value,
                        "message": message,
                    },
                    actor=actor,
                )
            return attempt

    def finish_attempt(
        self,
        grant: ClaimGrant,
        *,
        exit_code: int | None,
        failure_reason: FailureReason | None = None,
        message: str = "",
        actor: str,
        consume_unstarted: bool = False,
    ) -> AttemptRecord:
        with self._task_lock(grant.attempt.task_id):
            owner, state, attempt = self._owned_locked(grant)
            spec = grant.task
            if self._repair_committed_completion_locked(spec, state, actor=actor):
                return self._read_attempt(
                    attempt.task_id, attempt.attempt_no, attempt.attempt_id
                )
            if self._repair_committed_final_locked(
                spec, state, owner, attempt, actor=actor
            ):
                return self._read_attempt(
                    attempt.task_id, attempt.attempt_no, attempt.attempt_id
                )
            self._repair_start_marker_locked(state, attempt)
            return self._finish_attempt_locked(
                spec,
                state,
                attempt,
                owner,
                exit_code=exit_code,
                failure_reason=failure_reason,
                message=message,
                actor=actor,
                consume_unstarted=consume_unstarted,
            )

    def _finish_attempt_locked(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        attempt: AttemptRecord,
        owner: ClaimOwner,
        *,
        exit_code: int | None,
        failure_reason: FailureReason | None,
        message: str,
        actor: str,
        consume_unstarted: bool = False,
    ) -> AttemptRecord:
        if consume_unstarted and attempt.started_at is None:
            state.execution_count += 1
        result_manifest: dict[str, Any] = {}
        reason = failure_reason
        if state.state == TaskState.CANCELLING or reason == FailureReason.CANCELLED_BY_USER:
            reason = FailureReason.CANCELLED_BY_USER
        elif exit_code == 0 and reason is None:
            valid, result_error, result_manifest = self._validate_result(spec, attempt)
            if not valid:
                reason = FailureReason.RESULT_INVALID
                message = result_error
        elif reason is None:
            reason = FailureReason.NONZERO_EXIT
        now = self._utcnow()
        attempt.exit_code = exit_code
        attempt.finished_at = _iso(now)
        attempt.last_heartbeat_at = _iso(now)
        attempt.last_heartbeat_epoch = now.timestamp()
        attempt.result_manifest = result_manifest
        state.current_attempt_id = None
        if reason is None:
            attempt.state = AttemptState.SUCCEEDED
            state.state = TaskState.SUCCEEDED
            state.winning_attempt_id = attempt.attempt_id
            state.next_eligible_epoch = 0
            state.last_failure_reason = None
            state.last_error = ""
            self._publish_final(spec, state, attempt, owner)
            event_type = "ATTEMPT_SUCCEEDED"
        else:
            attempt.failure_reason = reason
            attempt.error_message = message[:10_000]
            if reason == FailureReason.CANCELLED_BY_USER:
                attempt.state = AttemptState.CANCELLED
                state.state = TaskState.CANCELLED
                state.next_eligible_epoch = 0
                event_type = "ATTEMPT_CANCELLED"
            else:
                attempt.state = (
                    AttemptState.LOST
                    if reason in {FailureReason.WORKER_LOST, FailureReason.PROCESS_LOST}
                    else AttemptState.FAILED
                )
                if (
                    reason in spec.retry.retry_on
                    and state.execution_count < spec.retry.max_attempts
                ):
                    state.state = TaskState.RETRY_WAIT
                    state.next_eligible_epoch = now.timestamp() + _retry_delay(
                        spec, state.execution_count
                    )
                    event_type = "ATTEMPT_FAILED_RETRY_WAIT"
                else:
                    state.state = TaskState.FAILED
                    state.next_eligible_epoch = 0
                    event_type = "ATTEMPT_FAILED"
                if reason in spec.retry.prefer_different_worker_on:
                    state.avoid_worker_id = attempt.worker_id
                    state.avoid_worker_until_epoch = max(
                        state.next_eligible_epoch, now.timestamp() + 30
                    )
            state.last_failure_reason = reason
            state.last_error = message[:10_000]
        self._touch_state(state, now)
        self._publish_completion(spec, state, attempt, owner)
        self._write_attempt(attempt)
        self._write_state(state)
        self._archive_claim(attempt.task_id, attempt.state.value.lower())
        with suppress(OSError, DistributedWorkerError):
            self.events.append(
                event_type,
                "attempt",
                attempt.attempt_id,
                {
                    "task_id": attempt.task_id,
                    "exit_code": exit_code,
                    "reason": reason.value if reason else None,
                    "task_state": state.state.value,
                },
                actor=actor,
            )
        return attempt

    def cancel_task(self, task_id: str, *, reason: str = "", actor: str = "cli") -> dict[str, Any]:
        with self._task_lock(task_id):
            state = self._load_state(task_id)
            if state.state in TERMINAL_TASK_STATES:
                return self.get_task(task_id)
            now = self._utcnow()
            state.cancel_reason = reason
            if state.state in {TaskState.QUEUED, TaskState.RETRY_WAIT}:
                state.state = TaskState.CANCELLED
                state.current_attempt_id = None
            else:
                state.state = TaskState.CANCELLING
            self._touch_state(state, now)
            self._write_state(state)
            atomic_write_json(
                self.layout.cancel_path(task_id),
                {
                    "task_id": task_id,
                    "reason": reason,
                    "requested_by": actor,
                    "requested_at": _iso(now),
                    "requested_epoch": now.timestamp(),
                },
            )
            self.events.append(
                "TASK_CANCEL_REQUESTED",
                "task",
                task_id,
                {"reason": reason, "state": state.state.value},
                actor=actor,
            )
        return self.get_task(task_id)

    def retry_task(self, task_id: str, *, actor: str = "cli") -> dict[str, Any]:
        with self._task_lock(task_id):
            state = self._load_state(task_id)
            if state.state not in {TaskState.FAILED, TaskState.CANCELLED}:
                raise ConflictError(
                    "TASK_NOT_RETRYABLE", f"task is {state.state.value}, not FAILED or CANCELLED"
                )
            self._archive_claim(task_id, "manual-retry")
            with suppress(FileNotFoundError):
                self.layout.cancel_path(task_id).unlink()
            now = self._utcnow()
            state.state = TaskState.QUEUED
            state.execution_count = 0
            state.current_attempt_id = None
            state.next_eligible_epoch = 0
            state.cancel_reason = ""
            state.avoid_worker_id = None
            state.avoid_worker_until_epoch = 0
            state.last_failure_reason = None
            state.last_error = ""
            self._touch_state(state, now)
            self._write_state(state)
            self.events.append("TASK_MANUALLY_RETRIED", "task", task_id, actor=actor)
        return self.get_task(task_id)

    def reap_stale_claims(self, *, actor: str = "system:reaper") -> int:
        reaped = 0
        for claim_dir in list(self.layout.claims.glob("*.claim")):
            owner_payload = _try_read_recovery_json(claim_dir / "owner.json")
            task_id = claim_dir.name.removesuffix(".claim")
            try:
                observed = (
                    (claim_dir / "owner.json").stat().st_mtime
                    if owner_payload is not None
                    else claim_dir.stat().st_mtime
                )
            except FileNotFoundError:
                continue
            recovery_timeout = _claim_recovery_timeout(
                owner_payload, fallback=self.claim_stale_seconds
            )
            if self.clock.now_epoch() - observed <= recovery_timeout:
                continue
            try:
                with self._task_lock(task_id):
                    spec = self._load_spec(task_id)
                    state = self._load_state(task_id)
                    if state.state in {TaskState.QUEUED, TaskState.RETRY_WAIT}:
                        if not self._repair_committed_completion_locked(
                            spec, state, actor=actor
                        ):
                            self._recover_incomplete_claim_locked(state, actor=actor)
                        reaped += 1
                    elif self._recover_stale_locked(spec, state, actor=actor):
                        reaped += 1
                    elif state.state in TERMINAL_TASK_STATES:
                        self._archive_claim(task_id, "terminal-state")
                        reaped += 1
            except (NotFoundError, DistributedWorkerError, ValueError):
                continue
        for task_dir in list(self.layout.tasks.iterdir()):
            if not task_dir.is_dir():
                continue
            task_id = task_dir.name
            if self.layout.claim_dir(task_id).exists():
                continue
            try:
                state = self._load_state(task_id)
                if state.state not in {TaskState.RUNNING, TaskState.CANCELLING}:
                    continue
                try:
                    observed = self.layout.state_path(task_id).stat().st_mtime
                except FileNotFoundError:
                    continue
                if self.clock.now_epoch() - observed <= self.claim_stale_seconds:
                    continue
                with self._task_lock(task_id):
                    spec = self._load_spec(task_id)
                    state = self._load_state(task_id)
                    if self._recover_stale_locked(spec, state, actor=actor):
                        reaped += 1
            except (NotFoundError, DistributedWorkerError, ValueError):
                continue
        return reaped

    def read_log(
        self,
        task_id: str,
        *,
        attempt_id: str | None = None,
        stream: str = "stdout",
        after: int = 0,
        limit_bytes: int = 262_144,
    ) -> dict[str, Any]:
        if stream not in {"stdout", "stderr", "agent"}:
            raise ValueError("stream must be stdout, stderr, or agent")
        attempts = [AttemptRecord.model_validate(item) for item in self.list_attempts(task_id)]
        if attempt_id is None:
            attempt = attempts[-1] if attempts else None
        else:
            attempt = next((item for item in attempts if item.attempt_id == attempt_id), None)
        if attempt is None:
            return {"attempt_id": None, "stream": stream, "data": "", "next_cursor": after}
        path = {
            "stdout": Path(attempt.stdout_path),
            "stderr": Path(attempt.stderr_path),
            "agent": Path(attempt.agent_log_path),
        }[stream]
        try:
            with path.open("rb") as source:
                source.seek(after)
                data = source.read(limit_bytes)
                next_cursor = source.tell()
        except FileNotFoundError:
            data = b""
            next_cursor = after
        return {
            "attempt_id": attempt.attempt_id,
            "stream": stream,
            "data": data.decode("utf-8", errors="replace"),
            "next_cursor": next_cursor,
            "path": str(path),
        }

    def follow_logs(
        self,
        task_id: str,
        *,
        streams: tuple[str, ...] = ("stdout", "stderr"),
        poll_seconds: float = 0.2,
    ) -> Iterator[tuple[str, str]]:
        invalid_streams = set(streams).difference({"stdout", "stderr", "agent"})
        if invalid_streams:
            raise ValueError(
                f"streams must contain only stdout, stderr, or agent: {sorted(invalid_streams)}"
            )
        cursors: dict[tuple[str, str], int] = {}
        terminal_passes = 0
        while True:
            snapshot = self.get_task(task_id)
            attempts = [AttemptRecord.model_validate(value) for value in snapshot["attempts"]]
            for attempt in attempts:
                for stream in streams:
                    key = (attempt.attempt_id, stream)
                    page = self.read_log(
                        task_id,
                        attempt_id=attempt.attempt_id,
                        stream=stream,
                        after=cursors.get(key, 0),
                    )
                    cursors[key] = int(page["next_cursor"])
                    if page["data"]:
                        yield stream, str(page["data"])
            if TaskState(str(snapshot["state"])) in TERMINAL_TASK_STATES:
                terminal_passes += 1
                if terminal_passes >= 2:
                    return
            else:
                terminal_passes = 0
            time.sleep(poll_seconds)

    def wait(
        self, task_id: str, *, timeout_seconds: float | None = None, poll_seconds: float = 0.2
    ) -> dict[str, Any]:
        deadline = None if timeout_seconds is None else time.monotonic() + timeout_seconds
        while True:
            snapshot = self.get_task(task_id)
            if TaskState(str(snapshot["state"])) in TERMINAL_TASK_STATES:
                return snapshot
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(f"timed out waiting for task {task_id}")
            time.sleep(poll_seconds)

    def doctor(self, *, max_clock_skew_seconds: float = 5) -> dict[str, Any]:
        if max_clock_skew_seconds < 0:
            raise ValueError("max_clock_skew_seconds must not be negative")
        self.clock.refresh()
        probe_id = new_id("probe")
        probe = self.layout.staging_dir(probe_id)
        destination = self.layout.temporary / f"{probe_id}.renamed"
        claim = self.layout.temporary / f"{probe_id}.claim"
        checks: dict[str, bool] = {}
        clock = self.clock.report(max_clock_skew_seconds=max_clock_skew_seconds)
        checks["storage_clock"] = bool(clock["ok"])
        try:
            create_shared_directory(probe)
            atomic_write_json(probe / "probe.json", {"probe_id": probe_id})
            checks["atomic_json"] = read_json(probe / "probe.json")["probe_id"] == probe_id
            os.rename(probe, destination)
            checks["directory_rename"] = destination.is_dir()
            create_shared_directory(claim)
            try:
                create_shared_directory(claim)
                checks["exclusive_mkdir"] = False
            except FileExistsError:
                checks["exclusive_mkdir"] = True
            lock_path = destination / "probe.lock"
            with file_lock(lock_path):
                try:
                    with file_lock(lock_path, timeout_seconds=0.05):
                        checks["kernel_file_lock"] = False
                except DistributedWorkerError as exc:
                    checks["kernel_file_lock"] = exc.code == "LOCK_TIMEOUT"
        finally:
            shutil.rmtree(probe, ignore_errors=True)
            shutil.rmtree(destination, ignore_errors=True)
            shutil.rmtree(claim, ignore_errors=True)
        return {
            "root": str(self.root),
            "schema": self.layout.version.read_text(encoding="utf-8").strip(),
            "checks": checks,
            "clock": clock,
            "ok": all(checks.values()),
        }

    def require_clock_synchronized(self, *, max_clock_skew_seconds: float = 5) -> None:
        self.clock.refresh()
        report = self.clock.report(max_clock_skew_seconds=max_clock_skew_seconds)
        if report["ok"]:
            return
        skew = float(report["estimated_skew_seconds"])
        raise DistributedWorkerError(
            "CLOCK_SKEW_EXCEEDED",
            (
                f"local clock differs from shared storage by {skew:+.3f} seconds; "
                f"allowed absolute skew is {max_clock_skew_seconds:.3f} seconds"
            ),
            details=report,
        )

    def _recover_stale_locked(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        *,
        actor: str = "system:reaper",
    ) -> bool:
        if state.state not in {TaskState.RUNNING, TaskState.CANCELLING}:
            return False
        claim_path = self.layout.claim_dir(state.task_id)
        owner_payload = _try_read_recovery_json(claim_path / "owner.json")
        try:
            observed_epoch = (
                (claim_path / "owner.json").stat().st_mtime
                if owner_payload is not None
                else claim_path.stat().st_mtime
            )
        except FileNotFoundError:
            try:
                observed_epoch = self.layout.state_path(state.task_id).stat().st_mtime
            except FileNotFoundError:
                observed_epoch = state.updated_epoch
        recovery_timeout = _claim_recovery_timeout(
            owner_payload, fallback=self.claim_stale_seconds
        )
        if self.clock.now_epoch() - observed_epoch <= recovery_timeout:
            return False
        if self._repair_committed_completion_locked(spec, state, actor=actor):
            return True
        if owner_payload is None:
            self._archive_claim(state.task_id, "orphaned")
            now = self._utcnow()
            attempt = self._find_attempt(state.task_id, state.current_attempt_id)
            if attempt is not None:
                if self._repair_final_without_owner_locked(
                    spec, state, attempt, actor=actor
                ):
                    return True
                self._repair_start_marker_locked(state, attempt)
                self._finish_lost_attempt_locked(
                    spec,
                    state,
                    attempt,
                    now=now,
                    message="claim owner metadata is missing",
                )
                self._write_attempt(attempt)
            else:
                state.current_attempt_id = None
                state.state = (
                    TaskState.CANCELLED
                    if state.state == TaskState.CANCELLING
                    else TaskState.RETRY_WAIT
                )
                state.next_eligible_epoch = (
                    0 if state.state == TaskState.CANCELLED else now.timestamp()
                )
                state.last_failure_reason = FailureReason.WORKER_LOST
                state.last_error = "claim owner metadata is missing"
            self._touch_state(state, now)
            self._write_state(state)
            return True
        try:
            owner = ClaimOwner.model_validate(owner_payload)
        except ValueError:
            owner = None
        if owner is None:
            self._archive_claim(state.task_id, "owner-corrupt")
            now = self._utcnow()
            attempt = self._find_attempt(state.task_id, state.current_attempt_id)
            if attempt is not None:
                self._repair_start_marker_locked(state, attempt)
                self._finish_lost_attempt_locked(
                    spec,
                    state,
                    attempt,
                    now=now,
                    message="claim owner metadata is invalid",
                )
                self._write_attempt(attempt)
            else:
                state.current_attempt_id = None
                state.state = (
                    TaskState.CANCELLED
                    if state.state == TaskState.CANCELLING
                    else TaskState.RETRY_WAIT
                )
                state.next_eligible_epoch = (
                    0 if state.state == TaskState.CANCELLED else now.timestamp()
                )
                state.last_failure_reason = FailureReason.WORKER_LOST
                state.last_error = "claim owner metadata is invalid"
            self._touch_state(state, now)
            self._write_state(state)
            return True
        attempt = self._read_attempt(state.task_id, owner.attempt_no, owner.attempt_id)
        self._repair_start_marker_locked(state, attempt)
        if self._repair_committed_final_locked(spec, state, owner, attempt, actor=actor):
            return True
        if self._repair_process_status_locked(spec, state, owner, attempt, actor=actor):
            return True
        now = self._utcnow()
        message = f"claim heartbeat expired after {recovery_timeout:.0f} seconds"
        event_type = self._finish_lost_attempt_locked(
            spec, state, attempt, now=now, message=message
        )
        self._touch_state(state, now)
        self._publish_completion(spec, state, attempt, owner)
        self._write_attempt(attempt)
        self._write_state(state)
        self._archive_claim(state.task_id, "lease-expired")
        with suppress(OSError, DistributedWorkerError):
            self.events.append(
                event_type,
                "attempt",
                attempt.attempt_id,
                {
                    "task_id": state.task_id,
                    "reason": (
                        attempt.failure_reason.value if attempt.failure_reason else None
                    ),
                },
                actor=actor,
            )
        return True

    def _finish_lost_attempt_locked(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        attempt: AttemptRecord,
        *,
        now: datetime,
        message: str,
    ) -> str:
        cancelled = state.state == TaskState.CANCELLING
        reason = FailureReason.CANCELLED_BY_USER if cancelled else FailureReason.WORKER_LOST
        attempt.state = AttemptState.CANCELLED if cancelled else AttemptState.LOST
        attempt.failure_reason = reason
        attempt.error_message = message
        attempt.finished_at = _iso(now)
        attempt.last_heartbeat_at = _iso(now)
        attempt.last_heartbeat_epoch = now.timestamp()
        state.current_attempt_id = None
        state.last_failure_reason = reason
        state.last_error = message
        if cancelled:
            state.state = TaskState.CANCELLED
            state.next_eligible_epoch = 0
            return "ATTEMPT_CANCELLED"
        if reason in spec.retry.retry_on and state.execution_count < spec.retry.max_attempts:
            state.state = TaskState.RETRY_WAIT
            state.next_eligible_epoch = now.timestamp() + _retry_delay(
                spec, state.execution_count
            )
            state.avoid_worker_id = attempt.worker_id
            state.avoid_worker_until_epoch = max(
                state.next_eligible_epoch, now.timestamp() + 30
            )
            return "ATTEMPT_LOST_RETRY_WAIT"
        state.state = TaskState.FAILED
        state.next_eligible_epoch = 0
        return "ATTEMPT_LOST"

    def _repair_process_status_locked(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        owner: ClaimOwner,
        attempt: AttemptRecord,
        *,
        actor: str,
    ) -> bool:
        payload = _try_read_recovery_json(Path(attempt.attempt_dir) / "process-status.json")
        if payload is None:
            return False
        try:
            status = ProcessStatus.model_validate(payload)
        except ValueError:
            return False
        if not (
            status.task_id == attempt.task_id
            and status.attempt_id == attempt.attempt_id
            and status.attempt_no == attempt.attempt_no
            and secrets.compare_digest(status.claim_token_hash, attempt.claim_token_hash)
            and secrets.compare_digest(
                status.claim_token_hash, _token_hash(owner.claim_token)
            )
            and owner.worker_id == attempt.worker_id
            and owner.worker_session_token == attempt.worker_session_token
            and attempt.started_at is not None
            and state.execution_count >= 1
        ):
            return False
        try:
            self._require_current_worker_session(
                owner.worker_id,
                owner.worker_session_token,
            )
        except (ConflictError, DistributedWorkerError):
            return False
        reason: FailureReason | None = None
        message = ""
        if status.supervision_lost:
            reason = FailureReason.WORKER_LOST
            message = "wrapper terminated the command after Agent supervision was lost"
        elif status.launch_error:
            reason = FailureReason.LAUNCH_ERROR
            message = status.launch_error
        elif not status.command_started:
            reason = FailureReason.LAUNCH_ERROR
            message = "wrapper exited before starting the command"
        elif status.exit_code != 0:
            reason = (
                FailureReason.OOM
                if stderr_mentions_oom(Path(attempt.stderr_path))
                else FailureReason.NONZERO_EXIT
            )
            message = f"command exited with code {status.exit_code}"
        self._finish_attempt_locked(
            spec,
            state,
            attempt,
            owner,
            exit_code=status.exit_code,
            failure_reason=reason,
            message=message,
            actor=actor,
        )
        return True

    def _recover_incomplete_claim_locked(
        self,
        state: TaskStateRecord,
        *,
        actor: str,
    ) -> None:
        claim_path = self.layout.claim_dir(state.task_id)
        owner_payload = _try_read_recovery_json(claim_path / "owner.json")
        if owner_payload is not None:
            owner: ClaimOwner | None
            try:
                owner = ClaimOwner.model_validate(owner_payload)
            except ValueError:
                owner = None
            if owner is not None:
                state.attempt_count = max(state.attempt_count, owner.attempt_no)
            try:
                if owner is None:
                    raise ValueError("invalid claim owner")
                attempt = self._read_attempt(
                    state.task_id, owner.attempt_no, owner.attempt_id
                )
            except (ValueError, DistributedWorkerError):
                attempt = None
            if attempt is not None:
                now = self._utcnow()
                attempt.state = AttemptState.REJECTED
                attempt.failure_reason = FailureReason.LOCAL_ADMISSION_FAILED
                attempt.error_message = "claim publication was interrupted"
                attempt.finished_at = _iso(now)
                state.attempt_count = max(state.attempt_count, attempt.attempt_no)
                state.last_failure_reason = attempt.failure_reason
                state.last_error = attempt.error_message
                self._touch_state(state, now)
                self._write_attempt(attempt)
                self._write_state(state)
            elif owner is not None:
                now = self._utcnow()
                state.last_failure_reason = FailureReason.LOCAL_ADMISSION_FAILED
                state.last_error = "claim publication was interrupted before attempt creation"
                self._touch_state(state, now)
                self._write_state(state)
        self._archive_claim(state.task_id, "publish-incomplete")
        with suppress(OSError, DistributedWorkerError):
            self.events.append(
                "CLAIM_PUBLICATION_RECOVERED",
                "task",
                state.task_id,
                actor=actor,
            )

    def _repair_start_marker_locked(
        self,
        state: TaskStateRecord,
        attempt: AttemptRecord,
    ) -> bool:
        marker = _try_read_recovery_json(Path(attempt.attempt_dir) / "start.json")
        if marker is None or not (
            marker.get("schema_version") == "distributedworker.start/v1"
            and marker.get("task_id") == state.task_id
            and marker.get("attempt_id") == attempt.attempt_id
            and marker.get("attempt_no") == attempt.attempt_no
            and marker.get("claim_token_hash") == attempt.claim_token_hash
            and isinstance(marker.get("pid"), int)
            and isinstance(marker.get("process_create_time"), (int, float))
            and isinstance(marker.get("started_at"), str)
            and isinstance(marker.get("execution_count"), int)
            and int(marker["execution_count"]) >= 1
        ):
            return False
        changed = False
        if attempt.started_at is None:
            attempt.state = AttemptState.RUNNING
            attempt.pid = int(marker["pid"])
            attempt.process_create_time = float(marker["process_create_time"])
            attempt.started_at = str(marker["started_at"])
            changed = True
        marker_count = int(marker["execution_count"])
        if state.execution_count < marker_count:
            state.execution_count = marker_count
            changed = True
        return changed

    def _repair_committed_completion_locked(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        *,
        actor: str,
    ) -> bool:
        owner_payload = _try_read_recovery_json(
            self.layout.claim_dir(state.task_id) / "owner.json"
        )
        owner: ClaimOwner | None = None
        if owner_payload is not None:
            try:
                owner = ClaimOwner.model_validate(owner_payload)
            except ValueError:
                owner = None
        attempt_id = owner.attempt_id if owner is not None else state.current_attempt_id
        attempt = self._find_attempt(state.task_id, attempt_id)
        if attempt is None:
            return False
        marker = _try_read_recovery_json(Path(attempt.attempt_dir) / "completion.json")
        if marker is None or not (
            marker.get("schema_version") == "distributedworker.completion/v1"
            and marker.get("task_id") == state.task_id
            and marker.get("attempt_id") == attempt.attempt_id
            and marker.get("attempt_no") == attempt.attempt_no
            and marker.get("spec_digest") == spec.digest()
            and marker.get("claim_token_hash") == attempt.claim_token_hash
        ):
            return False
        if owner is not None and not secrets.compare_digest(
            _token_hash(owner.claim_token), attempt.claim_token_hash
        ):
            return False
        try:
            committed_attempt = AttemptRecord.model_validate(marker["attempt"])
            committed_state = TaskStateRecord.model_validate(marker["state"])
        except (KeyError, ValueError):
            return False
        if not (
            committed_attempt.task_id == state.task_id
            and committed_attempt.attempt_id == attempt.attempt_id
            and committed_attempt.attempt_no == attempt.attempt_no
            and committed_attempt.claim_token_hash == attempt.claim_token_hash
            and committed_attempt.state in TERMINAL_ATTEMPT_STATES
            and committed_state.task_id == state.task_id
            and committed_state.state
            in {*TERMINAL_TASK_STATES, TaskState.RETRY_WAIT}
            and committed_state.current_attempt_id is None
            and committed_state.attempt_count >= attempt.attempt_no
        ):
            return False
        if committed_state.state == TaskState.SUCCEEDED:
            final = _try_read_recovery_json(
                self.layout.task_dir(state.task_id) / "final.json"
            )
            if final is None or not (
                final.get("task_id") == state.task_id
                and final.get("winning_attempt_id") == attempt.attempt_id
                and final.get("spec_digest") == spec.digest()
                and final.get("claim_token_hash") == attempt.claim_token_hash
            ):
                return False
        self._write_attempt(committed_attempt)
        self._write_state(committed_state)
        self._archive_claim(state.task_id, "committed-completion-recovered")
        with suppress(OSError, DistributedWorkerError):
            self.events.append(
                "ATTEMPT_COMPLETION_RECOVERED",
                "attempt",
                attempt.attempt_id,
                {
                    "task_id": state.task_id,
                    "task_state": committed_state.state.value,
                },
                actor=actor,
            )
        return True

    def _repair_final_without_owner_locked(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        attempt: AttemptRecord,
        *,
        actor: str,
    ) -> bool:
        final = _try_read_recovery_json(
            self.layout.task_dir(state.task_id) / "final.json"
        )
        if final is None or not (
            final.get("schema_version") == "distributedworker.final/v1"
            and final.get("task_id") == state.task_id
            and final.get("winning_attempt_id") == attempt.attempt_id
            and final.get("attempt_no") == attempt.attempt_no
            and final.get("spec_digest") == spec.digest()
            and final.get("claim_token_hash") == attempt.claim_token_hash
        ):
            return False
        attempt.state = AttemptState.SUCCEEDED
        attempt.exit_code = 0
        attempt.failure_reason = None
        attempt.error_message = ""
        attempt.finished_at = str(final.get("published_at") or _iso(self._utcnow()))
        attempt.result_manifest = dict(final.get("result_manifest") or {})
        state.state = TaskState.SUCCEEDED
        state.current_attempt_id = None
        state.winning_attempt_id = attempt.attempt_id
        state.next_eligible_epoch = 0
        state.last_failure_reason = None
        state.last_error = ""
        self._touch_state(state, self._utcnow())
        self._write_attempt(attempt)
        self._write_state(state)
        self._archive_claim(state.task_id, "committed-success-recovered")
        with suppress(OSError, DistributedWorkerError):
            self.events.append(
                "ATTEMPT_SUCCESS_RECOVERED",
                "attempt",
                attempt.attempt_id,
                {"task_id": state.task_id},
                actor=actor,
            )
        return True

    def _repair_committed_final_locked(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        owner: ClaimOwner,
        attempt: AttemptRecord,
        *,
        actor: str,
    ) -> bool:
        final = _try_read_recovery_json(
            self.layout.task_dir(state.task_id) / "final.json"
        )
        if final is None or not (
            final.get("task_id") == state.task_id
            and final.get("winning_attempt_id") == owner.attempt_id
            and final.get("spec_digest") == spec.digest()
            and final.get("claim_token_hash") == _token_hash(owner.claim_token)
        ):
            return False
        attempt.state = AttemptState.SUCCEEDED
        attempt.exit_code = 0
        attempt.failure_reason = None
        attempt.error_message = ""
        attempt.finished_at = str(final.get("published_at") or _iso(self._utcnow()))
        attempt.result_manifest = dict(final.get("result_manifest") or {})
        state.state = TaskState.SUCCEEDED
        state.current_attempt_id = None
        state.winning_attempt_id = attempt.attempt_id
        state.next_eligible_epoch = 0
        state.last_failure_reason = None
        state.last_error = ""
        self._touch_state(state, self._utcnow())
        self._write_attempt(attempt)
        self._write_state(state)
        self._archive_claim(state.task_id, "committed-success-recovered")
        with suppress(OSError, DistributedWorkerError):
            self.events.append(
                "ATTEMPT_SUCCESS_RECOVERED",
                "attempt",
                attempt.attempt_id,
                {"task_id": state.task_id},
                actor=actor,
            )
        return True

    def _owned_locked(self, grant: ClaimGrant) -> tuple[ClaimOwner, TaskStateRecord, AttemptRecord]:
        owner_payload = try_read_json(self.layout.claim_dir(grant.attempt.task_id) / "owner.json")
        if owner_payload is None:
            raise ConflictError("CLAIM_LOST", "claim directory or owner metadata is missing")
        owner = ClaimOwner.model_validate(owner_payload)
        if not secrets.compare_digest(owner.claim_token, grant.claim_token):
            raise ConflictError("CLAIM_TOKEN_INVALID", "claim token does not match")
        if owner.attempt_id != grant.attempt.attempt_id:
            raise ConflictError("STALE_ATTEMPT", "another attempt owns the task")
        if owner.worker_session_token != grant.attempt.worker_session_token:
            raise ConflictError("WORKER_SESSION_LOST", "worker session no longer owns the claim")
        self._require_current_worker_session(
            owner.worker_id,
            owner.worker_session_token,
        )
        state = self._load_state(grant.attempt.task_id)
        if state.current_attempt_id != owner.attempt_id:
            raise ConflictError("STALE_ATTEMPT", "attempt is no longer current")
        attempt = self._read_attempt(owner.task_id, owner.attempt_no, owner.attempt_id)
        return owner, state, attempt

    def _require_current_worker_session(
        self,
        worker_id: str,
        session_token: str,
    ) -> None:
        payload = try_read_json(self.layout.worker_dir(worker_id) / "session.json")
        if payload is None:
            raise ConflictError(
                "WORKER_SESSION_MISSING",
                f"worker {worker_id} has no registered Worker session",
            )
        try:
            current = WorkerSession.model_validate(payload)
        except ValueError as exc:
            raise ConflictError(
                "WORKER_SESSION_INVALID",
                f"worker {worker_id} has invalid registered Worker session metadata",
            ) from exc
        if current.worker_id != worker_id or not secrets.compare_digest(
            current.session_token,
            session_token,
        ):
            raise ConflictError(
                "WORKER_SESSION_LOST",
                f"worker {worker_id} session has been replaced",
            )

    def _load_spec(self, task_id: str) -> TaskSpec:
        try:
            return TaskSpec.model_validate(read_json(self.layout.spec_path(task_id)))
        except FileNotFoundError as exc:
            raise NotFoundError("task", task_id) from exc

    def _load_state(self, task_id: str) -> TaskStateRecord:
        try:
            return TaskStateRecord.model_validate(read_json(self.layout.state_path(task_id)))
        except FileNotFoundError as exc:
            raise NotFoundError("task", task_id) from exc

    def _read_attempt(self, task_id: str, attempt_no: int, attempt_id: str) -> AttemptRecord:
        path = self.layout.attempt_dir(task_id, attempt_no, attempt_id) / "attempt.json"
        try:
            return AttemptRecord.model_validate(read_json(path))
        except FileNotFoundError as exc:
            raise NotFoundError("attempt", attempt_id) from exc

    def _find_attempt(self, task_id: str, attempt_id: str | None) -> AttemptRecord | None:
        if attempt_id is None:
            return None
        for payload in self.list_attempts(task_id):
            if payload.get("attempt_id") == attempt_id:
                return AttemptRecord.model_validate(payload)
        return None

    def _write_state(self, state: TaskStateRecord) -> None:
        atomic_write_json(self.layout.state_path(state.task_id), state.model_dump(mode="json"))

    @staticmethod
    def _touch_state(state: TaskStateRecord, now: datetime) -> None:
        state.updated_at = _iso(now)
        state.updated_epoch = now.timestamp()

    def _utcnow(self) -> datetime:
        return datetime.fromtimestamp(self.clock.now_epoch(), UTC)

    def _write_attempt(self, attempt: AttemptRecord) -> None:
        path = (
            self.layout.attempt_dir(attempt.task_id, attempt.attempt_no, attempt.attempt_id)
            / "attempt.json"
        )
        atomic_write_json(path, attempt.model_dump(mode="json"))

    def _write_owner(self, owner: ClaimOwner) -> None:
        atomic_write_json(
            self.layout.claim_dir(owner.task_id) / "owner.json",
            owner.model_dump(mode="json"),
        )

    def _archive_claim(self, task_id: str, reason: str) -> None:
        source = self.layout.claim_dir(task_id)
        destination = (
            self.layout.archive
            / "claims"
            / f"{task_id}.{reason}.{int(self.clock.now_epoch())}.{new_id('arc')}"
        )
        with suppress(FileNotFoundError):
            os.rename(source, destination)

    def _task_lock(self, task_id: str) -> AbstractContextManager[None]:
        return file_lock(
            self.layout.task_lock(task_id),
            timeout_seconds=self.lock_timeout_seconds,
        )

    def _mark_exhausted_locked(self, state: TaskStateRecord) -> None:
        now = self._utcnow()
        state.state = TaskState.FAILED
        state.next_eligible_epoch = 0
        state.last_error = "maximum execution attempts exhausted"
        self._touch_state(state, now)
        self._write_state(state)

    def _cancel_from_marker_locked(self, state: TaskStateRecord) -> None:
        marker_path = self.layout.cancel_path(state.task_id)
        try:
            marker = try_read_json(marker_path) or {}
        except DistributedWorkerError:
            marker = {}
        reason = marker.get("reason")
        now = self._utcnow()
        state.state = TaskState.CANCELLED
        state.current_attempt_id = None
        state.next_eligible_epoch = 0
        state.cancel_reason = reason if isinstance(reason, str) else "cancel marker present"
        self._touch_state(state, now)
        self._write_state(state)

    def _validate_result(
        self, spec: TaskSpec, attempt: AttemptRecord
    ) -> tuple[bool, str, dict[str, Any]]:
        if spec.result.format == "none":
            return True, "", {}
        replacements = {
            "task_id": attempt.task_id,
            "attempt_id": attempt.attempt_id,
            "attempt_no": str(attempt.attempt_no),
            "attempt_dir": attempt.attempt_dir,
            "output_dir": attempt.output_dir,
            "gpu_ids": ",".join(attempt.assigned_resources.gpu_uuids),
        }
        rendered = Path(render_value(spec.result.path, replacements))
        output_root = Path(attempt.output_dir).resolve()
        result_path = (
            rendered.resolve() if rendered.is_absolute() else (output_root / rendered).resolve()
        )
        if result_path != output_root and output_root not in result_path.parents:
            return False, "result path escapes the attempt output directory", {}
        if not result_path.is_file():
            if spec.result.required:
                return False, f"required result does not exist: {result_path}", {}
            return True, "", {}
        try:
            size = result_path.stat().st_size
        except OSError as exc:
            return False, f"cannot stat result: {exc}", {}
        if size <= 0:
            return False, "result file is empty", {}
        if spec.result.format == "file":
            return True, "", {"path": str(result_path), "size_bytes": size}
        try:
            import json

            payload = json.loads(
                result_path.read_text(encoding="utf-8"),
                parse_constant=_reject_nonfinite_json,
            )
        except (OSError, UnicodeError, json.JSONDecodeError, ValueError) as exc:
            return False, f"result is not valid JSON: {exc}", {}
        if not isinstance(payload, dict):
            return False, "JSON result must be an object", {}
        for dotted_path, expected in spec.result.checks.equals.items():
            found, actual = _nested(payload, dotted_path)
            if not found:
                return False, f"result field {dotted_path} is missing", payload
            if not _json_equal(actual, expected):
                return (
                    False,
                    f"result field {dotted_path}={actual!r}, expected {expected!r}",
                    payload,
                )
        for dotted_path in spec.result.checks.nonempty:
            found, actual = _nested(payload, dotted_path)
            if not found or not actual:
                return False, f"result field {dotted_path} is empty or missing", payload
        return True, "", {"path": str(result_path), "size_bytes": size, "result": payload}

    def _publish_final(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        attempt: AttemptRecord,
        owner: ClaimOwner,
    ) -> None:
        atomic_write_json(
            self.layout.task_dir(state.task_id) / "final.json",
            {
                "schema_version": "distributedworker.final/v1",
                "task_id": state.task_id,
                "spec_digest": spec.digest(),
                "winning_attempt_id": attempt.attempt_id,
                "attempt_no": attempt.attempt_no,
                "claim_token_hash": _token_hash(owner.claim_token),
                "output_dir": attempt.output_dir,
                "result_manifest": attempt.result_manifest,
                "published_at": _iso(self._utcnow()),
            },
        )

    def _publish_completion(
        self,
        spec: TaskSpec,
        state: TaskStateRecord,
        attempt: AttemptRecord,
        owner: ClaimOwner,
    ) -> None:
        atomic_write_json(
            Path(attempt.attempt_dir) / "completion.json",
            {
                "schema_version": "distributedworker.completion/v1",
                "task_id": state.task_id,
                "spec_digest": spec.digest(),
                "attempt_id": attempt.attempt_id,
                "attempt_no": attempt.attempt_no,
                "claim_token_hash": _token_hash(owner.claim_token),
                "attempt": attempt.model_dump(mode="json"),
                "state": state.model_dump(mode="json"),
                "published_at": _iso(self._utcnow()),
            },
        )


def _retry_delay(spec: TaskSpec, execution_count: int) -> float:
    delay = spec.retry.initial_delay_seconds * (
        spec.retry.backoff_multiplier ** max(0, execution_count - 1)
    )
    return min(delay, spec.retry.max_delay_seconds)


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _try_read_recovery_json(path: Path) -> dict[str, Any] | None:
    try:
        return try_read_json(path)
    except DistributedWorkerError:
        return None


def _claim_recovery_timeout(
    owner_payload: dict[str, Any] | None,
    *,
    fallback: float,
) -> float:
    if owner_payload is None:
        return fallback
    value = owner_payload.get("recovery_timeout_seconds")
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 1:
        return float(value)
    return fallback


def _nested(payload: dict[str, Any], dotted_path: str) -> tuple[bool, Any]:
    value: Any = payload
    for key in dotted_path.split("."):
        if not isinstance(value, dict) or key not in value:
            return False, None
        value = value[key]
    return True, value


def _json_equal(actual: Any, expected: Any) -> bool:
    if actual is None or expected is None:
        return actual is expected
    if isinstance(actual, bool) or isinstance(expected, bool):
        return isinstance(actual, bool) and isinstance(expected, bool) and actual == expected
    if isinstance(actual, (int, float)) or isinstance(expected, (int, float)):
        return (
            isinstance(actual, (int, float))
            and isinstance(expected, (int, float))
            and actual == expected
        )
    if isinstance(actual, str) or isinstance(expected, str):
        return isinstance(actual, str) and isinstance(expected, str) and actual == expected
    if isinstance(actual, list) or isinstance(expected, list):
        return (
            isinstance(actual, list)
            and isinstance(expected, list)
            and len(actual) == len(expected)
            and all(_json_equal(left, right) for left, right in zip(actual, expected, strict=True))
        )
    if isinstance(actual, dict) or isinstance(expected, dict):
        return (
            isinstance(actual, dict)
            and isinstance(expected, dict)
            and actual.keys() == expected.keys()
            and all(_json_equal(actual[key], expected[key]) for key in actual)
        )
    return False


def _reject_nonfinite_json(value: str) -> Any:
    raise ValueError(f"non-standard JSON constant is not allowed: {value}")


def _iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")
