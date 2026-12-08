from __future__ import annotations

import hashlib
import os
import shutil
import socket
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psutil

from distributed_worker.domain.resources import ResourceSnapshot
from distributed_worker.errors import ConflictError, NotFoundError
from distributed_worker.filesystem.atomic import atomic_write_json, try_read_json
from distributed_worker.filesystem.clock import SharedStorageClock
from distributed_worker.filesystem.layout import QueueLayout, validate_system_id
from distributed_worker.filesystem.locks import file_lock
from distributed_worker.filesystem.models import (
    WorkerControl,
    WorkerHeartbeat,
    WorkerRegistration,
    WorkerSession,
)
from distributed_worker.filesystem.permissions import create_shared_directory


def default_worker_id() -> str:
    hostname = socket.gethostname().split(".", maxsplit=1)[0]
    safe_hostname = "".join(
        character if character.isalnum() or character in "_.-" else "-" for character in hostname
    )
    machine_id_path = Path("/etc/machine-id")
    try:
        machine_value = machine_id_path.read_text(encoding="utf-8").strip()
    except OSError:
        machine_value = f"{hostname}:{uuid.getnode()}"
    suffix = hashlib.sha256(machine_value.encode("utf-8")).hexdigest()[:10]
    return validate_system_id(f"worker-{safe_hostname[:80]}-{suffix}")


class WorkerRegistry:
    def __init__(
        self,
        root: Path,
        *,
        stale_seconds: float = 45,
        clock: SharedStorageClock | None = None,
        create: bool = True,
    ) -> None:
        self.layout = QueueLayout.from_root(root)
        if create:
            self.layout.initialize()
        else:
            self.layout.require_initialized()
        self.stale_seconds = stale_seconds
        self.clock = clock or SharedStorageClock(self.layout.temporary)

    def register(self, registration: WorkerRegistration) -> WorkerSession:
        worker_id = validate_system_id(registration.worker_id)
        worker_dir = self.layout.worker_dir(worker_id)
        create_shared_directory(worker_dir, parents=True, exist_ok=True)
        with file_lock(self.layout.worker_lock(worker_id)):
            current_session_payload = try_read_json(worker_dir / "session.json")
            current_heartbeat_payload = try_read_json(worker_dir / "heartbeat.json")
            current_registration_payload = try_read_json(worker_dir / "registration.json")
            if current_session_payload is not None and current_heartbeat_payload is not None:
                session = WorkerSession.model_validate(current_session_payload)
                heartbeat = WorkerHeartbeat.model_validate(current_heartbeat_payload)
                owner_hostname = str(
                    (current_registration_payload or {}).get("hostname", "")
                )
                owner_process_alive = (
                    True
                    if owner_hostname and owner_hostname != socket.gethostname()
                    else _process_matches(session.pid, session.process_create_time)
                )
                if (
                    session.session_token == heartbeat.session_token
                    and self._heartbeat_age(worker_dir) <= self.stale_seconds
                    and owner_process_alive
                ):
                    raise ConflictError(
                        "WORKER_ALREADY_RUNNING",
                        f"worker {worker_id} is already active with pid {session.pid}",
                    )
                self._archive_session(worker_id, worker_dir, session)
            now = self._utcnow()
            session = WorkerSession(
                worker_id=worker_id,
                session_token=uuid.uuid4().hex + uuid.uuid4().hex,
                pid=registration.pid,
                process_create_time=registration.process_create_time,
                started_at=_iso(now),
                started_epoch=now.timestamp(),
            )
            atomic_write_json(
                worker_dir / "registration.json", registration.model_dump(mode="json")
            )
            atomic_write_json(worker_dir / "session.json", session.model_dump(mode="json"))
            return session

    def heartbeat(
        self,
        session: WorkerSession,
        snapshot: ResourceSnapshot,
        active_attempt_ids: list[str],
        *,
        status: str = "ONLINE",
    ) -> WorkerHeartbeat:
        worker_dir = self.layout.worker_dir(session.worker_id)
        with file_lock(self.layout.worker_lock(session.worker_id)):
            current_payload = try_read_json(worker_dir / "session.json")
            if current_payload is None:
                raise NotFoundError("worker session", session.worker_id)
            current = WorkerSession.model_validate(current_payload)
            if current.session_token != session.session_token:
                raise ConflictError("WORKER_SESSION_LOST", "worker session has been replaced")
            now = self._utcnow()
            heartbeat = WorkerHeartbeat(
                worker_id=session.worker_id,
                session_token=session.session_token,
                pid=session.pid,
                snapshot=snapshot,
                active_attempt_ids=active_attempt_ids,
                status=status,
                heartbeat_at=_iso(now),
                heartbeat_epoch=now.timestamp(),
            )
            atomic_write_json(worker_dir / "heartbeat.json", heartbeat.model_dump(mode="json"))
            atomic_write_json(
                worker_dir / "active.json",
                {
                    "worker_id": session.worker_id,
                    "session_token": session.session_token,
                    "active_attempt_ids": active_attempt_ids,
                    "updated_at": heartbeat.heartbeat_at,
                    "updated_epoch": heartbeat.heartbeat_epoch,
                },
            )
            return heartbeat

    def close(self, session: WorkerSession, snapshot: ResourceSnapshot) -> None:
        try:
            self.heartbeat(session, snapshot, [], status="OFFLINE")
        except (ConflictError, NotFoundError):
            return

    def owns_session(self, session: WorkerSession) -> bool:
        payload = try_read_json(self.layout.worker_dir(session.worker_id) / "session.json")
        return payload is not None and payload.get("session_token") == session.session_token

    def get_control(self, worker_id: str) -> WorkerControl:
        worker_id = validate_system_id(worker_id)
        payload = try_read_json(self.layout.worker_dir(worker_id) / "control.json")
        if payload is None:
            return WorkerControl(worker_id=worker_id)
        return WorkerControl.model_validate(payload)

    def set_control(
        self,
        worker_id: str,
        desired_state: str,
        *,
        actor: str,
        reason: str = "",
    ) -> WorkerControl:
        worker_id = validate_system_id(worker_id)
        normalized = desired_state.strip().upper()
        if normalized not in {"RUN", "DRAIN", "STOP"}:
            raise ValueError("worker desired state must be RUN, DRAIN, or STOP")
        worker_dir = self.layout.worker_dir(worker_id)
        if not (worker_dir / "registration.json").is_file():
            raise NotFoundError("worker", worker_id)
        with file_lock(self.layout.worker_lock(worker_id)):
            previous = self.get_control(worker_id)
            now = self._utcnow()
            control = WorkerControl(
                worker_id=worker_id,
                desired_state=normalized,
                generation=previous.generation + 1,
                reason=reason,
                requested_by=actor,
                requested_at=_iso(now),
                requested_epoch=now.timestamp(),
            )
            atomic_write_json(
                worker_dir / "control.json",
                control.model_dump(mode="json"),
            )
            return control

    def list_workers(self) -> list[dict[str, Any]]:
        workers: list[dict[str, Any]] = []
        now = self.clock.now_epoch()
        for worker_dir in sorted(self.layout.workers.iterdir()):
            if not worker_dir.is_dir():
                continue
            registration = try_read_json(worker_dir / "registration.json")
            session = try_read_json(worker_dir / "session.json")
            heartbeat = try_read_json(worker_dir / "heartbeat.json")
            if registration is None:
                continue
            registered_worker_id = registration.get("worker_id")
            worker_id = (
                registered_worker_id
                if isinstance(registered_worker_id, str)
                else worker_dir.name
            )
            control = self.get_control(worker_id)
            status = "NEVER_ONLINE"
            if heartbeat is not None:
                status = str(heartbeat.get("status", "ONLINE"))
                try:
                    heartbeat_epoch = (worker_dir / "heartbeat.json").stat().st_mtime
                except FileNotFoundError:
                    heartbeat_epoch = 0
                if now - heartbeat_epoch > self.stale_seconds:
                    status = "OFFLINE"
            workers.append(
                {
                    "worker_id": worker_id,
                    "status": status,
                    "registration": registration,
                    "session": session,
                    "heartbeat": heartbeat,
                    "control": control.model_dump(mode="json"),
                }
            )
        return workers

    def _heartbeat_age(self, worker_dir: Path) -> float:
        try:
            heartbeat_epoch = (worker_dir / "heartbeat.json").stat().st_mtime
        except FileNotFoundError:
            return float("inf")
        return self.clock.now_epoch() - heartbeat_epoch

    def _utcnow(self) -> datetime:
        return datetime.fromtimestamp(self.clock.now_epoch(), UTC)

    def _archive_session(self, worker_id: str, worker_dir: Path, session: WorkerSession) -> None:
        destination = (
            self.layout.archive
            / "worker-sessions"
            / f"{worker_id}.{int(self.clock.now_epoch())}.{session.session_token[:12]}"
        )
        create_shared_directory(destination, parents=True)
        for name in ("session.json", "heartbeat.json", "active.json"):
            source = worker_dir / name
            if source.exists():
                shutil.copy2(source, destination / name)


def _process_matches(pid: int, create_time: float) -> bool:
    try:
        process = psutil.Process(pid)
        return abs(process.create_time() - create_time) < 0.01
    except (psutil.Error, OSError):
        return False


def current_process_create_time() -> float:
    return psutil.Process(os.getpid()).create_time()


def _iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")
