from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

from distributed_worker.filesystem.atomic import try_read_json
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry


class QueueMonitor:
    """Build a consistent read-only queue snapshot for every user interface."""

    def __init__(
        self,
        root: Path,
        *,
        queue: FilesystemQueue | None = None,
        worker_registry: WorkerRegistry | None = None,
    ) -> None:
        resolved_root = root.expanduser().resolve()
        self.queue = queue or FilesystemQueue(resolved_root, create=False)
        self.worker_registry = worker_registry or WorkerRegistry(
            resolved_root,
            create=False,
        )

    def list_workers(self) -> list[dict[str, Any]]:
        workers = self.worker_registry.list_workers()
        active_attempt_ids = {
            attempt_id
            for worker in workers
            for attempt_id in _active_attempt_ids(worker)
        }
        attempts_by_id = self._attempts_by_id(active_attempt_ids)
        for worker in workers:
            worker["active_tasks"] = [
                attempts_by_id[attempt_id]
                for attempt_id in _active_attempt_ids(worker)
                if attempt_id in attempts_by_id
            ]
        return workers

    def snapshot(self, *, task_limit: int = 1_000) -> dict[str, Any]:
        return {
            "tasks": self.queue.list_tasks(limit=task_limit),
            "workers": self.list_workers(),
        }

    def _attempts_by_id(
        self, active_attempt_ids: set[str]
    ) -> dict[str, dict[str, Any]]:
        if not active_attempt_ids:
            return {}
        attempts: dict[str, dict[str, Any]] = {}
        for claim_dir in self.queue.layout.claims.glob("*.claim"):
            owner = try_read_json(claim_dir / "owner.json")
            if owner is None:
                continue
            attempt_id = owner.get("attempt_id")
            if not isinstance(attempt_id, str) or attempt_id not in active_attempt_ids:
                continue
            task_id = owner.get("task_id")
            attempt_no = owner.get("attempt_no")
            if not isinstance(task_id, str) or not isinstance(attempt_no, int):
                continue
            spec = try_read_json(self.queue.layout.spec_path(task_id))
            state = try_read_json(self.queue.layout.state_path(task_id))
            attempt = try_read_json(
                self.queue.layout.attempt_dir(task_id, attempt_no, attempt_id)
                / "attempt.json"
            )
            if spec is None or state is None or attempt is None:
                continue
            attempts[attempt_id] = {
                "task_id": task_id,
                "task_name": str(spec.get("name", "")),
                "project": str(spec.get("project", "")),
                "state": str(state.get("state", "")),
                "attempt_id": attempt_id,
                "attempt_no": attempt_no,
                "started_at": attempt.get("started_at"),
                "assigned_resources": attempt.get("assigned_resources") or {},
            }
            if len(attempts) == len(active_attempt_ids):
                break
        return attempts


def _mapping(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _active_attempt_ids(worker: Mapping[str, Any]) -> list[str]:
    active_ids = _mapping(worker.get("heartbeat")).get("active_attempt_ids")
    if not isinstance(active_ids, list):
        return []
    return [attempt_id for attempt_id in active_ids if isinstance(attempt_id, str)]
