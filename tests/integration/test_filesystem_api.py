from __future__ import annotations

import asyncio
import os
import socket
import time
from pathlib import Path

import httpx
import psutil

from distributed_worker.api import create_app
from distributed_worker.config import APISettings
from distributed_worker.domain.resources import (
    AssignedResources,
    ResourceCapacity,
    ResourceSnapshot,
)
from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.filesystem.models import WorkerRegistration
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry


def test_optional_api_reads_and_writes_the_same_filesystem_queue(tmp_path: Path) -> None:
    FilesystemQueue(tmp_path / "queue")
    app = create_app(APISettings(root=tmp_path / "queue", token="secret"))
    headers = {"Authorization": "Bearer secret"}
    spec = TaskSpec(
        name="api-smoke",
        execution=ExecutionSpec(argv=["echo", "api"], cwd=str(tmp_path)),
    )

    async def scenario() -> str:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/api/v1/health/ready")).status_code == 200
            assert (await client.get("/api/v1/tasks")).status_code == 401
            submitted = await client.post(
                "/api/v1/tasks", headers=headers, json=spec.model_dump(mode="json")
            )
            assert submitted.status_code == 201
            task_id = str(submitted.json()["task_id"])
            listed = await client.get("/api/v1/tasks", headers=headers)
            assert listed.status_code == 200
            assert listed.json()["items"][0]["task_id"] == task_id
            assert (await client.get("/api/v1/openapi.json")).status_code == 200
            return task_id

    task_id = asyncio.run(scenario())

    assert (tmp_path / f"queue/tasks/{task_id}/spec.json").is_file()


def test_api_worker_view_includes_current_task_from_shared_claim(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    queue = FilesystemQueue(root)
    registry = WorkerRegistry(root)
    now = time.time()
    session = registry.register(
        WorkerRegistration(
            worker_id="worker-api",
            hostname=socket.gethostname(),
            agent_version="test",
            pid=os.getpid(),
            process_create_time=psutil.Process().create_time(),
            capacity=ResourceCapacity(cpu_cores=2, ram_mib=2048),
            registered_at="2026-08-13T00:00:00Z",
            registered_epoch=now,
        )
    )
    task = queue.submit(
        TaskSpec(
            name="api-active",
            project="demo",
            execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        )
    )
    grant = queue.try_claim(
        str(task["task_id"]),
        worker_session=session,
        assigned_resources=AssignedResources(cpu_cores=1, ram_mib=1024),
        actor="test",
    )
    assert grant is not None
    registry.heartbeat(
        session,
        ResourceSnapshot(cpu_available=1, ram_available_mib=1024),
        [grant.attempt.attempt_id],
    )
    app = create_app(APISettings(root=root, token=None))

    async def scenario() -> dict[str, object]:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            response = await client.get("/api/v1/workers/worker-api")
            assert response.status_code == 200
            controlled = await client.post(
                "/api/v1/workers/worker-api:control",
                json={"desired_state": "DRAIN", "reason": "maintenance"},
            )
            assert controlled.status_code == 200
            return controlled.json()

    worker = asyncio.run(scenario())

    active_tasks = worker["active_tasks"]
    assert isinstance(active_tasks, list)
    assert active_tasks[0]["task_name"] == "api-active"
    assert active_tasks[0]["task_id"] == task["task_id"]
    assert worker["control"]["desired_state"] == "DRAIN"
