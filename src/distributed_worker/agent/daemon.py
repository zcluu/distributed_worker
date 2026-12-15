from __future__ import annotations

import logging
import os
import socket
import threading
import time
from datetime import UTC, datetime

from distributed_worker import __version__
from distributed_worker.agent.executor import AttemptExecutor
from distributed_worker.agent.inventory import HostInventory, ResourcePool
from distributed_worker.config import AgentSettings, resolve_concurrency_limits
from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.models import ClaimGrant, WorkerRegistration, WorkerSession
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry, current_process_create_time

logger = logging.getLogger(__name__)


class AgentDaemon:
    def __init__(self, settings: AgentSettings) -> None:
        self.settings = settings
        self.queue = FilesystemQueue(
            settings.root,
            claim_stale_seconds=settings.claim_stale_seconds,
            create=False,
        )
        self.queue.require_clock_synchronized(
            max_clock_skew_seconds=settings.max_clock_skew_seconds
        )
        self.registry = WorkerRegistry(
            settings.root,
            stale_seconds=settings.worker_stale_seconds,
            clock=self.queue.clock,
            create=False,
        )
        self.inventory = HostInventory(settings.gpu_selectors)
        self.max_concurrent_tasks, self.max_tasks_per_gpu = resolve_concurrency_limits(
            max_concurrent_tasks=settings.max_concurrent_tasks,
            max_tasks_per_gpu=settings.max_tasks_per_gpu,
            gpu_count=len(self.inventory.capacity.gpus),
        )
        self.pool = ResourcePool(
            self.inventory,
            settings.labels,
            max_tasks_per_gpu=self.max_tasks_per_gpu,
            gpu_assign_cooldown_seconds=settings.gpu_assign_cooldown_seconds,
        )
        self.stop_event = threading.Event()
        self.force_stop_event = threading.Event()
        self._active: dict[str, tuple[AttemptExecutor, threading.Thread]] = {}
        self._active_lock = threading.Lock()
        self._session: WorkerSession | None = None

    @property
    def worker_id(self) -> str:
        return self.settings.worker_id

    def stop(self) -> None:
        self.stop_event.set()

    def run(self) -> None:
        registration = self._registration()
        session = self.registry.register(registration)
        self._session = session
        logger.info(
            "worker registered: id=%s root=%s gpus=%d max_tasks=%d max_tasks_per_gpu=%d",
            self.worker_id,
            self.queue.root,
            len(self.inventory.capacity.gpus),
            self.max_concurrent_tasks,
            self.max_tasks_per_gpu,
        )
        next_heartbeat = 0.0
        try:
            while not self.stop_event.is_set():
                desired_state = self.registry.get_control(self.worker_id).desired_state
                if desired_state == "STOP":
                    logger.info("worker stop requested through shared control file")
                    self.stop_event.set()
                    break
                now = time.monotonic()
                if now >= next_heartbeat:
                    self._heartbeat(
                        session,
                        status="DRAINING" if desired_state == "DRAIN" else "ONLINE",
                    )
                    next_heartbeat = now + self.settings.heartbeat_interval_seconds
                claimed_any = (
                    False
                    if desired_state == "DRAIN"
                    else self._fill_available_slots(session)
                )
                wait_seconds = 0.05 if claimed_any else self.settings.poll_interval_seconds
                self.stop_event.wait(wait_seconds)
        finally:
            self.stop_event.set()
            self._shutdown_attempts()
            try:
                self.registry.close(session, self.pool.snapshot())
            finally:
                self.inventory.close()
            logger.info("worker stopped: id=%s", self.worker_id)

    def active_attempt_ids(self) -> list[str]:
        with self._active_lock:
            return sorted(executor.attempt_id for executor, _thread in self._active.values())

    def _registration(self) -> WorkerRegistration:
        now = datetime.fromtimestamp(self.queue.clock.now_epoch(), UTC)
        return WorkerRegistration(
            worker_id=self.worker_id,
            hostname=socket.gethostname(),
            agent_version=__version__,
            pid=os.getpid(),
            process_create_time=current_process_create_time(),
            labels=self.settings.labels,
            capacity=self.inventory.capacity,
            registered_at=now.isoformat().replace("+00:00", "Z"),
            registered_epoch=now.timestamp(),
        )

    def _heartbeat(self, session: WorkerSession, *, status: str = "ONLINE") -> None:
        self.registry.heartbeat(
            session,
            self.pool.snapshot(),
            self.active_attempt_ids(),
            status=status,
        )

    def _fill_available_slots(self, session: WorkerSession) -> bool:
        claimed_any = False
        while not self.stop_event.is_set():
            with self._active_lock:
                if len(self._active) >= self.max_concurrent_tasks:
                    return claimed_any
            candidate_ids = self.queue.candidate_task_ids(
                worker_id=self.worker_id,
                accepted_queues=set(self.settings.accepted_queues),
            )
            grant: ClaimGrant | None = None
            reservation_key = ""
            for task_id in candidate_ids:
                task = self.queue.get_spec(task_id)
                reservation_key = task_id
                assigned = self.pool.reserve(
                    reservation_key, task, worker_id=self.worker_id
                )
                if assigned is None:
                    continue
                try:
                    grant = self.queue.try_claim(
                        task_id,
                        worker_session=session,
                        assigned_resources=assigned,
                        actor=self.worker_id,
                        recovery_timeout_seconds=self.settings.claim_stale_seconds,
                    )
                except DistributedWorkerError as exc:
                    logger.warning(
                        "claim failed: task=%s code=%s error=%s",
                        task_id,
                        exc.code,
                        exc.message,
                    )
                    grant = None
                if grant is None:
                    self.pool.release(reservation_key)
                    continue
                break
            if grant is None:
                return claimed_any
            executor = AttemptExecutor(
                self.queue,
                grant,
                worker_id=self.worker_id,
                heartbeat_interval_seconds=self.settings.heartbeat_interval_seconds,
                wrapper_watchdog_seconds=self.settings.wrapper_watchdog_seconds,
                orphan_terminate_grace_seconds=(
                    self.settings.orphan_terminate_grace_seconds
                ),
            )
            thread = threading.Thread(
                target=self._run_attempt,
                args=(reservation_key, executor),
                name=f"dw-attempt-{grant.attempt.attempt_id}",
                daemon=False,
            )
            with self._active_lock:
                self._active[reservation_key] = (executor, thread)
            thread.start()
            claimed_any = True
        return claimed_any

    def _run_attempt(self, reservation_key: str, executor: AttemptExecutor) -> None:
        try:
            executor.run(self.force_stop_event)
        except BaseException:
            logger.exception("attempt supervisor crashed: attempt=%s", executor.attempt_id)
        finally:
            self.pool.release(reservation_key)
            with self._active_lock:
                self._active.pop(reservation_key, None)

    def _shutdown_attempts(self) -> None:
        deadline = time.monotonic() + self.settings.shutdown_grace_seconds
        while True:
            with self._active_lock:
                active = list(self._active.values())
            if not active:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self.force_stop_event.set()
                for _executor, thread in active:
                    thread.join(timeout=5)
                with self._active_lock:
                    remaining_attempt_ids = sorted(
                        executor.attempt_id for executor, _thread in self._active.values()
                    )
                if remaining_attempt_ids:
                    logger.error(
                        "attempt threads did not stop after forced cancellation: %s",
                        remaining_attempt_ids,
                    )
                return
            for _executor, thread in active:
                thread.join(timeout=min(0.2, remaining))
