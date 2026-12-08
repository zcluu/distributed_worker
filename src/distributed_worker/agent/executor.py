from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO

import psutil

from distributed_worker.domain.states import FailureReason
from distributed_worker.domain.task_spec import render_value
from distributed_worker.errors import ConflictError, DistributedWorkerError
from distributed_worker.failure_detection import stderr_mentions_oom
from distributed_worker.filesystem.atomic import try_read_json
from distributed_worker.filesystem.models import ClaimGrant
from distributed_worker.filesystem.permissions import (
    SHARED_PROCESS_UMASK,
    create_shared_directory,
    create_shared_file,
)
from distributed_worker.filesystem.queue import FilesystemQueue


class AttemptExecutor:
    def __init__(
        self,
        queue: FilesystemQueue,
        grant: ClaimGrant,
        *,
        worker_id: str,
        heartbeat_interval_seconds: float,
        wrapper_watchdog_seconds: float,
        orphan_terminate_grace_seconds: float = 5,
    ) -> None:
        self.queue = queue
        self.grant = grant
        self.worker_id = worker_id
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self.wrapper_watchdog_seconds = wrapper_watchdog_seconds
        self.orphan_terminate_grace_seconds = orphan_terminate_grace_seconds
        self._cancel = threading.Event()

    @property
    def attempt_id(self) -> str:
        return self.grant.attempt.attempt_id

    def request_cancel(self) -> None:
        self._cancel.set()

    def run(self, agent_stopping: threading.Event) -> None:
        attempt = self.grant.attempt
        agent_log_path = Path(attempt.agent_log_path)
        create_shared_directory(agent_log_path.parent, parents=True, exist_ok=True)
        for log_path in (
            agent_log_path,
            Path(attempt.stdout_path),
            Path(attempt.stderr_path),
        ):
            create_shared_file(log_path, exist_ok=True)
        with agent_log_path.open("a", encoding="utf-8", buffering=1) as agent_log:
            self._event(agent_log, "admission_started")
            cwd = Path(self.grant.task.execution.cwd)
            if not cwd.is_dir():
                self._event(agent_log, "admission_rejected", reason="cwd unavailable")
                self.queue.reject_claim(
                    self.grant,
                    reason=FailureReason.CWD_UNAVAILABLE,
                    message=f"cwd does not exist or is not a directory: {cwd}",
                    actor=self.worker_id,
                )
                return
            argv, environment = self._execution_environment()
            status_path = Path(attempt.attempt_dir) / "process-status.json"
            watchdog_read_fd, watchdog_write_fd = os.pipe()
            launch_read_fd, launch_write_fd = os.pipe()
            os.set_blocking(watchdog_write_fd, False)
            wrapper_argv = [
                sys.executable,
                "-m",
                "distributed_worker.agent.process_wrapper",
                "--status-path",
                str(status_path),
                "--task-id",
                attempt.task_id,
                "--attempt-id",
                attempt.attempt_id,
                "--attempt-no",
                str(attempt.attempt_no),
                "--claim-token-hash",
                attempt.claim_token_hash,
                "--parent-pid",
                str(os.getpid()),
                "--parent-create-time",
                str(psutil.Process(os.getpid()).create_time()),
                "--watchdog-seconds",
                str(self.wrapper_watchdog_seconds),
                "--watchdog-fd",
                str(watchdog_read_fd),
                "--launch-fd",
                str(launch_read_fd),
                "--terminate-grace-seconds",
                str(self.orphan_terminate_grace_seconds),
                "--",
                *argv,
            ]
            process: subprocess.Popen[bytes] | None = None
            try:
                with Path(attempt.stdout_path).open("ab", buffering=0) as stdout_file, Path(
                    attempt.stderr_path
                ).open("ab", buffering=0) as stderr_file:
                    process = subprocess.Popen(
                        wrapper_argv,
                        cwd=cwd,
                        env=environment,
                        stdin=subprocess.DEVNULL,
                        stdout=stdout_file,
                        stderr=stderr_file,
                        start_new_session=True,
                        umask=SHARED_PROCESS_UMASK,
                        pass_fds=(watchdog_read_fd, launch_read_fd),
                    )
                    os.close(watchdog_read_fd)
                    watchdog_read_fd = -1
                    os.close(launch_read_fd)
                    launch_read_fd = -1
                    self._pulse_watchdog(watchdog_write_fd)
                    create_time = psutil.Process(process.pid).create_time()
                    self.queue.mark_started(
                        self.grant,
                        pid=process.pid,
                        process_create_time=create_time,
                        argv=argv,
                        actor=self.worker_id,
                    )
                    if self.queue.heartbeat(self.grant, actor=self.worker_id):
                        self._event(agent_log, "queue_cancel_requested_before_launch")
                        self._terminate(process, agent_log, watchdog_write_fd)
                        self._report_failure(
                            FailureReason.CANCELLED_BY_USER,
                            process.returncode,
                            "task cancellation requested before command launch",
                            agent_log=agent_log,
                        )
                        return
                    os.write(launch_write_fd, b"\x01")
                    os.close(launch_write_fd)
                    launch_write_fd = -1
                    self._event(
                        agent_log,
                        "process_started",
                        pid=process.pid,
                        argv=argv,
                        cwd=str(cwd),
                    )
                    self._monitor(
                        process,
                        status_path,
                        agent_log,
                        agent_stopping,
                        watchdog_write_fd,
                    )
            except (OSError, psutil.Error) as exc:
                self._event(agent_log, "launch_failed", error=str(exc))
                if process is not None:
                    self._terminate(process, agent_log, watchdog_write_fd)
                self._report_failure(
                    FailureReason.LAUNCH_ERROR,
                    None,
                    str(exc),
                    consume_unstarted=True,
                    agent_log=agent_log,
                )
            except ConflictError as exc:
                self._event(agent_log, "claim_lost", code=exc.code, error=exc.message)
                if process is not None:
                    self._terminate(process, agent_log, watchdog_write_fd)
            except DistributedWorkerError as exc:
                self._event(agent_log, "supervision_failed", code=exc.code, error=exc.message)
                if process is not None:
                    self._terminate(process, agent_log, watchdog_write_fd)
            except BaseException:
                self._event(agent_log, "supervision_crashed")
                if process is not None:
                    self._terminate(process, agent_log, watchdog_write_fd)
                raise
            finally:
                if watchdog_read_fd >= 0:
                    os.close(watchdog_read_fd)
                if launch_read_fd >= 0:
                    os.close(launch_read_fd)
                if launch_write_fd >= 0:
                    os.close(launch_write_fd)
                os.close(watchdog_write_fd)

    def _monitor(
        self,
        process: subprocess.Popen[bytes],
        status_path: Path,
        agent_log: TextIO,
        agent_stopping: threading.Event,
        watchdog_write_fd: int,
    ) -> None:
        started = time.monotonic()
        next_heartbeat = started
        timeout = self.grant.task.execution.timeout_seconds
        while process.poll() is None:
            now = time.monotonic()
            self._pulse_watchdog(watchdog_write_fd)
            if self._cancel.is_set():
                self._event(agent_log, "local_cancel_requested")
                self._terminate(process, agent_log, watchdog_write_fd)
                self._report_failure(
                    FailureReason.CANCELLED_BY_USER,
                    process.returncode,
                    "attempt cancelled locally",
                    agent_log=agent_log,
                )
                return
            if agent_stopping.is_set():
                self._event(agent_log, "agent_shutdown_requested")
                self._terminate(process, agent_log, watchdog_write_fd)
                self._report_failure(
                    FailureReason.AGENT_SHUTDOWN,
                    process.returncode,
                    "agent is shutting down",
                    agent_log=agent_log,
                )
                return
            if timeout > 0 and now - started >= timeout:
                self._event(agent_log, "timeout", timeout_seconds=timeout)
                self._terminate(process, agent_log, watchdog_write_fd)
                self._report_failure(
                    FailureReason.TIMEOUT,
                    process.returncode,
                    f"execution exceeded {timeout:g} seconds",
                    agent_log=agent_log,
                )
                return
            if now >= next_heartbeat:
                cancel_requested = self.queue.heartbeat(
                    self.grant, actor=self.worker_id
                )
                if cancel_requested:
                    self._event(agent_log, "queue_cancel_requested")
                    self._terminate(process, agent_log, watchdog_write_fd)
                    self._report_failure(
                        FailureReason.CANCELLED_BY_USER,
                        process.returncode,
                        "task cancellation requested",
                        agent_log=agent_log,
                    )
                    return
                next_heartbeat = now + self.heartbeat_interval_seconds
            time.sleep(0.1)
        status = try_read_json(status_path) or {}
        exit_code_value = status.get("exit_code", process.returncode)
        exit_code = int(exit_code_value) if exit_code_value is not None else None
        launch_error = str(status.get("launch_error", ""))
        supervision_lost = bool(status.get("supervision_lost", False))
        self._event(
            agent_log,
            "process_finished",
            exit_code=exit_code,
            launch_error=launch_error,
            supervision_lost=supervision_lost,
        )
        if launch_error:
            self._report_failure(
                FailureReason.LAUNCH_ERROR,
                exit_code,
                launch_error,
                agent_log=agent_log,
            )
        elif exit_code == 0:
            self.queue.finish_attempt(
                self.grant,
                exit_code=0,
                actor=self.worker_id,
            )
        elif supervision_lost:
            self._report_failure(
                FailureReason.WORKER_LOST,
                exit_code,
                "workload was terminated after the Agent stopped supervising it",
                agent_log=agent_log,
            )
        else:
            reason = (
                FailureReason.OOM
                if stderr_mentions_oom(Path(self.grant.attempt.stderr_path))
                else FailureReason.NONZERO_EXIT
            )
            self._report_failure(
                reason,
                exit_code,
                f"command exited with code {exit_code}",
                agent_log=agent_log,
            )

    def _report_failure(
        self,
        reason: FailureReason,
        exit_code: int | None,
        message: str,
        *,
        agent_log: TextIO,
        consume_unstarted: bool = False,
    ) -> None:
        try:
            self.queue.finish_attempt(
                self.grant,
                exit_code=exit_code,
                failure_reason=reason,
                message=message,
                actor=self.worker_id,
                consume_unstarted=consume_unstarted,
            )
        except (ConflictError, DistributedWorkerError) as exc:
            self._event(agent_log, "result_report_failed", code=exc.code, error=exc.message)

    def _execution_environment(self) -> tuple[list[str], dict[str, str]]:
        attempt = self.grant.attempt
        gpu_ids = ",".join(attempt.assigned_resources.gpu_uuids)
        replacements = {
            "task_id": attempt.task_id,
            "attempt_id": attempt.attempt_id,
            "attempt_no": str(attempt.attempt_no),
            "attempt_dir": attempt.attempt_dir,
            "output_dir": attempt.output_dir,
            "gpu_ids": gpu_ids,
        }
        argv = [
            render_value(value, replacements, strict=False)
            for value in self.grant.task.execution.argv
        ]
        environment = os.environ.copy()
        environment.update(
            {
                name: render_value(value, replacements, strict=False)
                for name, value in self.grant.task.execution.env.items()
            }
        )
        environment.update(
            {
                "DW_ROOT": str(self.queue.root),
                "DW_TASK_ID": attempt.task_id,
                "DW_ATTEMPT_ID": attempt.attempt_id,
                "DW_ATTEMPT_NO": str(attempt.attempt_no),
                "DW_ATTEMPT_DIR": attempt.attempt_dir,
                "DW_OUTPUT_DIR": attempt.output_dir,
                "DW_WORKER_ID": self.worker_id,
                "DW_GPU_UUIDS": gpu_ids,
            }
        )
        environment["CUDA_VISIBLE_DEVICES"] = gpu_ids
        environment["NVIDIA_VISIBLE_DEVICES"] = gpu_ids if gpu_ids else "void"
        return argv, environment

    def _terminate(
        self,
        process: subprocess.Popen[bytes],
        agent_log: TextIO,
        watchdog_write_fd: int,
    ) -> None:
        if process.poll() is not None:
            return
        self._event(agent_log, "signal_sent", signal="SIGTERM", pid=process.pid)
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        deadline = time.monotonic() + self.grant.task.execution.terminate_grace_seconds
        while (
            process.poll() is None
            and time.monotonic() < deadline
            and not self._cancel.is_set()
        ):
            self._pulse_watchdog(watchdog_write_fd)
            time.sleep(0.1)
        if process.poll() is None:
            self._event(agent_log, "signal_sent", signal="SIGKILL", pid=process.pid)
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
        with suppress(subprocess.TimeoutExpired):
            process.wait(timeout=5)

    @staticmethod
    def _pulse_watchdog(watchdog_write_fd: int) -> None:
        with suppress(BlockingIOError, BrokenPipeError, OSError):
            os.write(watchdog_write_fd, b".")

    def _event(self, destination: TextIO, event: str, **payload: Any) -> None:
        value = {
            "timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "event": event,
            "task_id": self.grant.attempt.task_id,
            "attempt_id": self.grant.attempt.attempt_id,
            "worker_id": self.worker_id,
            **payload,
        }
        destination.write(json.dumps(value, ensure_ascii=False, sort_keys=True) + "\n")
        destination.flush()
