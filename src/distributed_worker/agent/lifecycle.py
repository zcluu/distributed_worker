from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO

import psutil

from distributed_worker.errors import ConflictError, DistributedWorkerError, NotFoundError
from distributed_worker.filesystem.atomic import try_read_json
from distributed_worker.filesystem.layout import QueueLayout, validate_system_id
from distributed_worker.filesystem.locks import file_lock
from distributed_worker.filesystem.permissions import create_shared_directory, open_shared_file
from distributed_worker.filesystem.workers import WorkerRegistry


@dataclass(frozen=True, slots=True)
class AgentStatus:
    worker_id: str
    hostname: str
    running: bool
    status: str
    control: str
    pid: int | None
    process_create_time: float | None
    started_at: str | None
    heartbeat_at: str | None
    active_attempt_ids: tuple[str, ...]
    log_path: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "worker_id": self.worker_id,
            "hostname": self.hostname,
            "running": self.running,
            "status": self.status,
            "control": self.control,
            "pid": self.pid,
            "process_create_time": self.process_create_time,
            "started_at": self.started_at,
            "heartbeat_at": self.heartbeat_at,
            "active_attempt_ids": list(self.active_attempt_ids),
            "log_path": self.log_path,
        }


class AgentLifecycle:
    """Manage one local Agent while shared Worker files remain authoritative."""

    def __init__(self, root: Path, worker_id: str, *, stale_seconds: float = 45) -> None:
        self.worker_id = validate_system_id(worker_id)
        self.layout = QueueLayout.from_root(root)
        self.layout.require_initialized()
        self.registry = WorkerRegistry(
            self.layout.root,
            stale_seconds=stale_seconds,
            create=False,
        )

    @property
    def log_path(self) -> Path:
        return self.layout.worker_dir(self.worker_id) / "logs" / "agent.log"

    @property
    def lifecycle_lock_path(self) -> Path:
        return self.layout.locks / "workers" / f"{self.worker_id}.lifecycle.lock"

    def inspect(self) -> AgentStatus:
        worker_dir = self.layout.worker_dir(self.worker_id)
        registration = try_read_json(worker_dir / "registration.json") or {}
        session = try_read_json(worker_dir / "session.json") or {}
        heartbeat = try_read_json(worker_dir / "heartbeat.json") or {}
        control = self.registry.get_control(self.worker_id)
        hostname = str(registration.get("hostname", ""))
        pid = _integer(session.get("pid"))
        create_time = _number(session.get("process_create_time"))
        same_host = hostname in {socket.gethostname(), socket.getfqdn()}
        process_matches = (
            same_host
            and pid is not None
            and create_time is not None
            and _process_matches(pid, create_time)
        )
        heartbeat_matches = (
            bool(session.get("session_token"))
            and session.get("session_token") == heartbeat.get("session_token")
        )
        shared_status = str(heartbeat.get("status", "NEVER_ONLINE"))
        online = next(
            (
                str(item["status"])
                for item in self.registry.list_workers()
                if item.get("worker_id") == self.worker_id
            ),
            "NEVER_ONLINE",
        )
        running = bool(process_matches and heartbeat_matches and online != "OFFLINE")
        active = heartbeat.get("active_attempt_ids")
        active_ids = (
            tuple(item for item in active if isinstance(item, str))
            if isinstance(active, list)
            else ()
        )
        return AgentStatus(
            worker_id=self.worker_id,
            hostname=hostname,
            running=running,
            status=shared_status if running else online,
            control=control.desired_state,
            pid=pid,
            process_create_time=create_time,
            started_at=_optional_text(session.get("started_at")),
            heartbeat_at=_optional_text(heartbeat.get("heartbeat_at")),
            active_attempt_ids=active_ids,
            log_path=str(self.log_path),
        )

    def start(self, agent_arguments: list[str], *, wait_seconds: float = 30) -> AgentStatus:
        _validate_wait_seconds(wait_seconds)
        with file_lock(self.lifecycle_lock_path, timeout_seconds=max(10, wait_seconds)):
            current = self.inspect()
            if current.running:
                return current
            if current.status in {"ONLINE", "DRAINING"} and not _is_local_hostname(
                current.hostname
            ):
                raise ConflictError(
                    "WORKER_NOT_LOCAL",
                    f"worker {self.worker_id} is registered on {current.hostname}",
                )
            if _status_process_matches(current):
                deadline = time.monotonic() + wait_seconds
                while _status_process_matches(current) and time.monotonic() < deadline:
                    time.sleep(0.05)
                    current = self.inspect()
                if _status_process_matches(current):
                    raise ConflictError(
                        "AGENT_STILL_EXITING",
                        f"Agent process {current.pid} has not finished exiting",
                    )
            worker_dir = self.layout.worker_dir(self.worker_id)
            registration_path = worker_dir / "registration.json"
            if registration_path.is_file():
                self.registry.set_control(
                    self.worker_id,
                    "RUN",
                    actor=f"agent-lifecycle:{socket.gethostname()}",
                    reason="background Agent start",
                )
            create_shared_directory(self.log_path.parent, parents=True, exist_ok=True)
            descriptor = open_shared_file(self.log_path, os.O_WRONLY | os.O_APPEND)
            try:
                process = subprocess.Popen(
                    [sys.executable, "-m", "distributed_worker.agent.cli", *agent_arguments],
                    stdin=subprocess.DEVNULL,
                    stdout=descriptor,
                    stderr=subprocess.STDOUT,
                    close_fds=True,
                    start_new_session=True,
                    env=os.environ.copy(),
                )
            finally:
                os.close(descriptor)
            try:
                deadline = time.monotonic() + wait_seconds
                while time.monotonic() < deadline:
                    status = self.inspect()
                    if status.running and status.pid == process.pid:
                        return status
                    exit_code = process.poll()
                    if exit_code is not None:
                        raise DistributedWorkerError(
                            "AGENT_START_FAILED",
                            f"Agent exited with status {exit_code}; see {self.log_path}",
                        )
                    time.sleep(0.05)
                raise DistributedWorkerError(
                    "AGENT_START_TIMEOUT",
                    f"Agent did not become ready within {wait_seconds:g}s; see {self.log_path}",
                )
            except BaseException:
                _terminate_started_process(process)
                raise

    def stop(self, *, wait_seconds: float | None = None) -> AgentStatus:
        if wait_seconds is not None:
            _validate_wait_seconds(wait_seconds)
        lock_timeout_seconds = max(10, wait_seconds or 10)
        with file_lock(self.lifecycle_lock_path, timeout_seconds=lock_timeout_seconds):
            current = self.inspect()
            if not (self.layout.worker_dir(self.worker_id) / "registration.json").is_file():
                raise NotFoundError("worker", self.worker_id)
            if current.status in {"ONLINE", "DRAINING"} and not _is_local_hostname(
                current.hostname
            ):
                raise ConflictError(
                    "WORKER_NOT_LOCAL",
                    f"worker {self.worker_id} is registered on {current.hostname}",
                )
            if not current.running:
                return current
            self.registry.set_control(
                self.worker_id,
                "STOP",
                actor=f"agent-lifecycle:{socket.gethostname()}",
                reason="background Agent stop",
            )
            deadline = (
                None if wait_seconds is None else time.monotonic() + wait_seconds
            )
            while deadline is None or time.monotonic() < deadline:
                status = self.inspect()
                if not status.running and not _status_process_matches(status):
                    return status
                time.sleep(0.05)
            assert wait_seconds is not None
            raise DistributedWorkerError(
                "AGENT_STOP_TIMEOUT",
                f"Agent did not stop within {wait_seconds:g}s",
            )

    def print_logs(self, output: TextIO, *, follow: bool = False) -> None:
        if not self.log_path.is_file():
            raise NotFoundError("Agent log", str(self.log_path))
        with self.log_path.open("r", encoding="utf-8", errors="replace") as source:
            while True:
                chunk = source.read(64 * 1024)
                if chunk:
                    output.write(chunk)
                    output.flush()
                    continue
                if not follow or not self.inspect().running:
                    return
                time.sleep(0.2)


def _process_matches(pid: int, create_time: float) -> bool:
    try:
        return abs(psutil.Process(pid).create_time() - create_time) < 0.01
    except (psutil.Error, OSError):
        return False


def _status_process_matches(status: AgentStatus) -> bool:
    return bool(
        _is_local_hostname(status.hostname)
        and status.pid is not None
        and status.process_create_time is not None
        and _process_matches(status.pid, status.process_create_time)
    )


def _is_local_hostname(hostname: str) -> bool:
    return hostname in {socket.gethostname(), socket.getfqdn()}


def _terminate_started_process(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def _validate_wait_seconds(value: float) -> None:
    if value <= 0:
        raise ValueError("wait_seconds must be greater than zero")


def _integer(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _number(value: object) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _optional_text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None
