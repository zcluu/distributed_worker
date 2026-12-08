"""Join a synchronized cross-host FilesystemQueue claim race."""

from __future__ import annotations

import argparse
import json
import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from distributed_worker.domain.resources import AssignedResources, ResourceCapacity
from distributed_worker.filesystem.atomic import atomic_write_json
from distributed_worker.filesystem.models import WorkerRegistration, WorkerSession
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry, current_process_create_time


def _wait_until(epoch: float) -> None:
    while True:
        remaining = epoch - time.time()
        if remaining <= 0:
            return
        time.sleep(min(remaining, 0.01))


def _read_manifest(path: Path) -> list[str]:
    payload: Any = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list) or not all(isinstance(item, str) for item in payload):
        raise ValueError("manifest must be a JSON array of task IDs")
    return payload


def _claim(
    *,
    queue: FilesystemQueue,
    task_id: str,
    session: WorkerSession,
    contender: str,
    round_no: int,
    scheduled_epoch: float,
) -> dict[str, Any]:
    _wait_until(scheduled_epoch)
    started_epoch = time.time()
    started = time.perf_counter_ns()
    grant = queue.try_claim(
        task_id,
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=1),
        actor=session.worker_id,
    )
    return {
        "attempt_id": None if grant is None else grant.attempt.attempt_id,
        "contender": contender,
        "elapsed_ns": time.perf_counter_ns() - started,
        "hostname": socket.gethostname(),
        "round": round_no,
        "scheduled_epoch": scheduled_epoch,
        "started_epoch": started_epoch,
        "won": grant is not None,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--control", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--contender", required=True)
    parser.add_argument("--start-epoch", type=float, required=True)
    parser.add_argument("--round-interval", type=float, default=0.25)
    args = parser.parse_args()
    if args.round_interval < 0:
        parser.error("--round-interval cannot be negative")

    task_ids = _read_manifest(args.manifest)
    queue = FilesystemQueue(args.root)
    now = time.time()
    worker_id = f"acceptance-{args.contender}"
    session = WorkerRegistry(args.root).register(
        WorkerRegistration(
            worker_id=worker_id,
            hostname=socket.gethostname(),
            agent_version="cross-host-claim-probe",
            pid=os.getpid(),
            process_create_time=current_process_create_time(),
            capacity=ResourceCapacity(cpu_cores=1, ram_mib=1),
            registered_at="2026-08-14T00:00:00Z",
            registered_epoch=now,
        )
    )

    results: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=len(task_ids)) as executor:
        futures = [
            executor.submit(
                _claim,
                queue=queue,
                task_id=task_id,
                session=session,
                contender=args.contender,
                round_no=round_no,
                scheduled_epoch=args.start_epoch + round_no * args.round_interval,
            )
            for round_no, task_id in enumerate(task_ids)
        ]
        results = [future.result() for future in futures]

    for result_payload in results:
        round_no = int(result_payload["round"])
        result = args.control / "results" / str(round_no) / f"{args.contender}.json"
        result.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_json(result, result_payload)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
