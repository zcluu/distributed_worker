from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from pathlib import Path

from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.atomic import atomic_write_text
from distributed_worker.filesystem.permissions import create_shared_directory

QUEUE_SCHEMA = "distributedworker.queue/v1"
_SYSTEM_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,191}$")


def validate_system_id(value: str) -> str:
    if not _SYSTEM_ID.fullmatch(value):
        raise ValueError(f"invalid system identifier: {value!r}")
    return value


@dataclass(frozen=True, slots=True)
class QueueLayout:
    root: Path

    @classmethod
    def from_root(cls, root: Path) -> QueueLayout:
        return cls(root.expanduser().resolve())

    @property
    def version(self) -> Path:
        return self.root / "VERSION"

    @property
    def tasks(self) -> Path:
        return self.root / "tasks"

    @property
    def claims(self) -> Path:
        return self.root / "claims"

    @property
    def workers(self) -> Path:
        return self.root / "workers"

    @property
    def locks(self) -> Path:
        return self.root / "locks"

    @property
    def events(self) -> Path:
        return self.root / "events"

    @property
    def archive(self) -> Path:
        return self.root / "archive"

    @property
    def temporary(self) -> Path:
        return self.root / "tmp"

    def initialize(self) -> None:
        create_shared_directory(self.root, parents=True, exist_ok=True)
        existing = self.version.read_text(encoding="utf-8").strip() if self.version.exists() else ""
        if existing and existing != QUEUE_SCHEMA:
            raise DistributedWorkerError(
                "QUEUE_SCHEMA_MISMATCH",
                f"queue uses {existing!r}, expected {QUEUE_SCHEMA!r}",
                details={"root": str(self.root)},
            )
        if not existing:
            atomic_write_text(self.version, QUEUE_SCHEMA + "\n")
        for path in (
            self.tasks,
            self.claims,
            self.workers,
            self.locks / "tasks",
            self.locks / "workers",
            self.locks / "submit",
            self.events,
            self.archive / "claims",
            self.archive / "locks",
            self.archive / "worker-sessions",
            self.temporary,
        ):
            create_shared_directory(path, parents=True, exist_ok=True)

    def require_initialized(self) -> None:
        if not self.root.is_dir() or not self.version.is_file():
            raise DistributedWorkerError(
                "QUEUE_NOT_INITIALIZED",
                f"shared queue is not initialized at {self.root}; run 'dw init --root {self.root}'",
                details={"root": str(self.root)},
            )
        existing = self.version.read_text(encoding="utf-8").strip()
        if existing != QUEUE_SCHEMA:
            raise DistributedWorkerError(
                "QUEUE_SCHEMA_MISMATCH",
                f"queue uses {existing!r}, expected {QUEUE_SCHEMA!r}",
                details={"root": str(self.root)},
            )
        required = (
            self.tasks,
            self.claims,
            self.workers,
            self.locks / "tasks",
            self.locks / "workers",
            self.events,
            self.archive / "claims",
            self.temporary,
        )
        missing = [str(path.relative_to(self.root)) for path in required if not path.is_dir()]
        if missing:
            raise DistributedWorkerError(
                "QUEUE_INCOMPLETE",
                f"shared queue is incomplete at {self.root}: missing {', '.join(missing)}",
                details={"root": str(self.root), "missing": missing},
            )

    def task_dir(self, task_id: str) -> Path:
        return self.tasks / validate_system_id(task_id)

    def spec_path(self, task_id: str) -> Path:
        return self.task_dir(task_id) / "spec.json"

    def state_path(self, task_id: str) -> Path:
        return self.task_dir(task_id) / "state.json"

    def control_dir(self, task_id: str) -> Path:
        return self.task_dir(task_id) / "control"

    def cancel_path(self, task_id: str) -> Path:
        return self.control_dir(task_id) / "cancel.json"

    def attempts_dir(self, task_id: str) -> Path:
        return self.task_dir(task_id) / "attempts"

    def attempt_dir(self, task_id: str, attempt_no: int, attempt_id: str) -> Path:
        return self.attempts_dir(task_id) / f"{attempt_no:04d}-{validate_system_id(attempt_id)}"

    def claim_dir(self, task_id: str) -> Path:
        return self.claims / f"{validate_system_id(task_id)}.claim"

    def task_lock(self, task_id: str) -> Path:
        return self.locks / "tasks" / f"{validate_system_id(task_id)}.lock"

    def worker_dir(self, worker_id: str) -> Path:
        return self.workers / validate_system_id(worker_id)

    def worker_lock(self, worker_id: str) -> Path:
        return self.locks / "workers" / f"{validate_system_id(worker_id)}.lock"

    def staging_dir(self, prefix: str) -> Path:
        return self.temporary / f"{validate_system_id(prefix)}-{uuid.uuid4().hex}.tmpdir"
