from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from distributed_worker.monitoring import QueueMonitor


def build_summary(root: Path) -> dict[str, Any]:
    monitor = QueueMonitor(root)
    task_limit = max(
        1,
        sum(1 for path in monitor.queue.layout.tasks.iterdir() if path.is_dir()),
    )
    snapshot = monitor.snapshot(task_limit=task_limit)
    tasks = snapshot["tasks"]
    workers = snapshot["workers"]
    task_states = Counter(str(item.get("state", "UNKNOWN")) for item in tasks)
    worker_states = Counter(str(item.get("status", "UNKNOWN")) for item in workers)
    resources = {
        "cpu_available": 0,
        "ram_available_mib": 0,
        "gpus_total": 0,
        "gpus_available": 0,
    }
    worker_rows: list[dict[str, Any]] = []
    for worker in workers:
        registration = _mapping(worker.get("registration"))
        heartbeat = _mapping(worker.get("heartbeat"))
        resource_snapshot = _mapping(heartbeat.get("snapshot"))
        gpus = resource_snapshot.get("gpus")
        gpu_rows = gpus if isinstance(gpus, list) else []
        if worker.get("status") in {"ONLINE", "DRAINING"}:
            resources["cpu_available"] += _integer(
                resource_snapshot.get("cpu_available")
            )
            resources["ram_available_mib"] += _integer(
                resource_snapshot.get("ram_available_mib")
            )
            resources["gpus_total"] += len(gpu_rows)
            resources["gpus_available"] += sum(
                1 for gpu in gpu_rows if _mapping(gpu).get("available") is True
            )
        active_tasks = worker.get("active_tasks")
        task_rows = active_tasks if isinstance(active_tasks, list) else []
        worker_rows.append(
            {
                "worker_id": str(worker.get("worker_id", "")),
                "hostname": str(registration.get("hostname", "")),
                "status": str(worker.get("status", "UNKNOWN")),
                "control": str(_mapping(worker.get("control")).get("desired_state", "RUN")),
                "cpu_available": _integer(resource_snapshot.get("cpu_available")),
                "ram_available_mib": _integer(
                    resource_snapshot.get("ram_available_mib")
                ),
                "gpus_available": sum(
                    1 for gpu in gpu_rows if _mapping(gpu).get("available") is True
                ),
                "gpus_total": len(gpu_rows),
                "tasks": [
                    {
                        "task_id": str(_mapping(task).get("task_id", "")),
                        "name": str(_mapping(task).get("task_name", "")),
                    }
                    for task in task_rows
                ],
            }
        )
    return {
        "tasks": {"total": len(tasks), **dict(sorted(task_states.items()))},
        "workers": {
            "total": len(workers),
            "online": worker_states["ONLINE"],
            "draining": worker_states["DRAINING"],
            "offline": worker_states["OFFLINE"],
            "never_online": worker_states["NEVER_ONLINE"],
        },
        "resources": resources,
        "worker_rows": worker_rows,
    }


def format_summary(summary: Mapping[str, Any]) -> str:
    tasks = _mapping(summary.get("tasks"))
    workers = _mapping(summary.get("workers"))
    resources = _mapping(summary.get("resources"))
    lines = [
        (
            "Tasks   "
            f"total={tasks.get('total', 0)} queued={tasks.get('QUEUED', 0)} "
            f"running={tasks.get('RUNNING', 0)} retry={tasks.get('RETRY_WAIT', 0)} "
            f"succeeded={tasks.get('SUCCEEDED', 0)} failed={tasks.get('FAILED', 0)}"
        ),
        (
            "Workers "
            f"total={workers.get('total', 0)} online={workers.get('online', 0)} "
            f"draining={workers.get('draining', 0)} offline={workers.get('offline', 0)}"
        ),
        (
            "Free    "
            f"cpu={resources.get('cpu_available', 0)} "
            f"ram={_format_mib(_integer(resources.get('ram_available_mib')))} "
            f"gpu={resources.get('gpus_available', 0)}/{resources.get('gpus_total', 0)}"
        ),
        "",
        f"{'WORKER':<42} {'STATUS':<10} {'CPU':>5} {'RAM':>9} {'GPU':>7} TASKS",
    ]
    rows = summary.get("worker_rows")
    for raw in rows if isinstance(rows, list) else []:
        row = _mapping(raw)
        tasks_value = row.get("tasks")
        task_rows = tasks_value if isinstance(tasks_value, list) else []
        names = ", ".join(
            str(_mapping(task).get("name", ""))
            for task in task_rows
        )
        status = str(row.get("status", "UNKNOWN"))
        control = str(row.get("control", "RUN"))
        if control != "RUN":
            status = f"{status}/{control}"
        lines.append(
            f"{str(row.get('worker_id', '')):<42} {status:<10} "
            f"{_integer(row.get('cpu_available')):>5} "
            f"{_format_mib(_integer(row.get('ram_available_mib'))):>9} "
            f"{row.get('gpus_available', 0)}/{row.get('gpus_total', 0):<5} {names}"
        )
    return "\n".join(lines)


def _mapping(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _integer(value: object) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def _format_mib(value: int) -> str:
    return f"{value / 1024:.1f}GiB" if value >= 1024 else f"{value}MiB"
