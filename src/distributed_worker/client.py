from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

from distributed_worker.config import resolve_root
from distributed_worker.domain.states import TaskState
from distributed_worker.domain.task_spec import TaskSpec
from distributed_worker.filesystem.queue import FilesystemQueue


class Client:
    """High-level SDK for the shared filesystem queue."""

    def __init__(self, root: str | Path) -> None:
        self.queue = FilesystemQueue(Path(root), create=False)

    @classmethod
    def from_env(cls) -> Client:
        return cls(resolve_root(None))

    def submit(self, spec: TaskSpec) -> dict[str, Any]:
        return self.queue.submit(spec, actor="python-sdk")

    def get_task(self, task_id: str) -> dict[str, Any]:
        return self.queue.get_task(task_id)

    def list_tasks(
        self,
        *,
        project: str | None = None,
        state: TaskState | str | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        return self.queue.list_tasks(project=project, state=state, limit=limit)

    def wait(
        self, task_id: str, *, timeout_seconds: float | None = None
    ) -> dict[str, Any]:
        return self.queue.wait(task_id, timeout_seconds=timeout_seconds)

    def logs(
        self, task_id: str, *, streams: tuple[str, ...] = ("stdout", "stderr")
    ) -> Iterator[tuple[str, str]]:
        return self.queue.follow_logs(task_id, streams=streams)

    def cancel(self, task_id: str, *, reason: str = "") -> dict[str, Any]:
        return self.queue.cancel_task(task_id, reason=reason, actor="python-sdk")

    def retry(self, task_id: str) -> dict[str, Any]:
        return self.queue.retry_task(task_id, actor="python-sdk")
