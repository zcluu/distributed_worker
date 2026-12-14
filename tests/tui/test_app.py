from __future__ import annotations

import asyncio
import os
import socket
import time
from pathlib import Path

import psutil
from textual.widgets import (
    Button,
    Checkbox,
    DataTable,
    Input,
    RichLog,
    Select,
    Static,
    TabbedContent,
)

from distributed_worker.domain.resources import (
    AssignedResources,
    GPUDevice,
    GPUStatus,
    ResourceCapacity,
    ResourceSnapshot,
)
from distributed_worker.domain.states import FailureReason, TaskState
from distributed_worker.domain.task_spec import ExecutionSpec, RetrySpec, TaskSpec
from distributed_worker.filesystem.models import WorkerRegistration, WorkerSession
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry
from distributed_worker.tui.app import (
    ConfirmationScreen,
    DistributedWorkerTUI,
    SubmitTaskScreen,
)


def _spec(cwd: Path, *, name: str = "training") -> TaskSpec:
    return TaskSpec(
        name=name,
        project="demo",
        execution=ExecutionSpec(argv=["python", "train.py", "--epochs", "10"], cwd=str(cwd)),
        retry=RetrySpec(max_attempts=2, initial_delay_seconds=0, max_delay_seconds=0),
    )


def _worker_session(registry: WorkerRegistry) -> WorkerSession:
    now = time.time()
    registration = WorkerRegistration(
        worker_id="worker-test",
        hostname=socket.gethostname(),
        agent_version="test",
        pid=os.getpid(),
        process_create_time=psutil.Process().create_time(),
        capacity=ResourceCapacity(
            cpu_cores=16,
            ram_mib=65_536,
            gpus=[
                GPUDevice(
                    index=0,
                    uuid="GPU-test",
                    model="Test GPU",
                    total_memory_mib=48_000,
                )
            ],
        ),
        registered_at="2026-08-12T00:00:00Z",
        registered_epoch=now,
    )
    session = registry.register(registration)
    registry.heartbeat(
        session,
        ResourceSnapshot(
            cpu_available=12,
            ram_available_mib=48_000,
            gpus=[
                GPUStatus(
                    index=0,
                    uuid="GPU-test",
                    free_memory_mib=40_000,
                    utilization_percent=3,
                    compute_processes=0,
                )
            ],
        ),
        [],
    )
    return session


def _attempt(queue: FilesystemQueue, task_id: str, session: WorkerSession) -> str:
    grant = queue.try_claim(
        task_id,
        worker_session=session,
        assigned_resources=AssignedResources(
            cpu_cores=2,
            ram_mib=4096,
            gpu_uuids=["GPU-test"],
        ),
        actor="test",
    )
    assert grant is not None
    Path(grant.attempt.stdout_path).write_text("epoch 1\ntraining complete\n", encoding="utf-8")
    Path(grant.attempt.stderr_path).write_text("warning from trainer\n", encoding="utf-8")
    Path(grant.attempt.agent_log_path).write_text(
        '{"event":"process_started"}\n', encoding="utf-8"
    )
    queue.mark_started(
        grant,
        pid=os.getpid(),
        process_create_time=psutil.Process().create_time(),
        argv=grant.task.execution.argv,
        actor="test",
    )
    queue.finish_attempt(grant, exit_code=0, actor="test")
    return grant.attempt.attempt_id


async def _settle(app: DistributedWorkerTUI, delay: float = 0.2) -> None:
    await app.workers.wait_for_complete()
    await asyncio.sleep(delay)
    await app.workers.wait_for_complete()


def _static_text(widget: Static) -> str:
    return str(widget.render())


def _log_text(widget: RichLog) -> str:
    return "\n".join(line.text for line in widget.lines)


def test_queue_views_render_at_narrow_width_and_exit_preserves_worker(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        queue = FilesystemQueue(root)
        registry = WorkerRegistry(root)
        session = _worker_session(registry)
        task_id = str(queue.submit(_spec(tmp_path))["task_id"])
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(44, 18)) as pilot:
            await _settle(app)

            assert app.screen.has_class("-narrow")
            assert app.selected_task_id == task_id
            assert app.query_one("#tasks-table", DataTable).row_count == 1
            assert app.query_one("#workers-table", DataTable).row_count == 1
            assert app.selected_worker_id == session.worker_id
            assert task_id in _static_text(app.query_one("#task-summary", Static))
            assert "1/1 workers online" in _static_text(
                app.query_one("#queue-status", Static)
            )

            await pilot.press("2")
            await pilot.pause()
            assert app.query_one("#main-tabs", TabbedContent).active == "workers-tab"

        session_payload = registry.layout.worker_dir(session.worker_id) / "session.json"
        assert session_payload.is_file()
        worker = registry.list_workers()[0]
        assert worker["status"] == "ONLINE"
        assert worker["session"]["session_token"] == session.session_token

    asyncio.run(scenario())


def test_worker_can_be_drained_and_resumed_from_tui(tmp_path: Path) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        registry = WorkerRegistry(root)
        session = _worker_session(registry)
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(100, 28)) as pilot:
            await _settle(app)
            await pilot.press("2", "d")
            await _settle(app)
            assert registry.get_control(session.worker_id).desired_state == "DRAIN"

            await pilot.press("u")
            await _settle(app)
            assert registry.get_control(session.worker_id).desired_state == "RUN"

    asyncio.run(scenario())


def test_attempt_and_each_log_stream_are_selectable(tmp_path: Path) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        queue = FilesystemQueue(root)
        registry = WorkerRegistry(root)
        session = _worker_session(registry)
        task_id = str(queue.submit(_spec(tmp_path))["task_id"])
        attempt_id = _attempt(queue, task_id, session)
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(100, 30)) as pilot:
            await _settle(app)
            assert app.selected_attempt_id == attempt_id

            await pilot.press("3")
            await pilot.pause()
            assert app.query_one("#main-tabs", TabbedContent).active == "attempts-tab"
            assert app.query_one("#attempts-table", DataTable).row_count == 1

            await pilot.press("4")
            await pilot.pause()
            assert "training complete" in _log_text(app.query_one("#log-view", RichLog))
            assert "stdout.log" in _static_text(app.query_one("#log-path", Static))

            app.query_one("#log-stream", Select).value = "stderr"
            await _settle(app)
            assert "warning from trainer" in _log_text(
                app.query_one("#log-view", RichLog)
            )

            app.query_one("#log-stream", Select).value = "agent"
            await _settle(app)
            assert "process_started" in _log_text(app.query_one("#log-view", RichLog))

    asyncio.run(scenario())


def test_cancel_requires_confirmation_and_writes_through_queue(tmp_path: Path) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        queue = FilesystemQueue(root)
        task_id = str(queue.submit(_spec(tmp_path))["task_id"])
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(90, 28)) as pilot:
            await _settle(app)
            await pilot.press("c")
            await pilot.pause()
            assert isinstance(app.screen, ConfirmationScreen)
            assert queue.get_task(task_id)["state"] == TaskState.QUEUED.value

            await pilot.press("n")
            await pilot.pause()
            assert not isinstance(app.screen, ConfirmationScreen)
            assert queue.get_task(task_id)["state"] == TaskState.QUEUED.value

            await pilot.press("c")
            await pilot.pause()
            await pilot.press("y")
            await _settle(app)
            assert queue.get_task(task_id)["state"] == TaskState.CANCELLED.value

    asyncio.run(scenario())


def test_retry_requires_confirmation_and_requeues_cancelled_task(tmp_path: Path) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        queue = FilesystemQueue(root)
        task_id = str(queue.submit(_spec(tmp_path))["task_id"])
        queue.cancel_task(task_id, actor="test")
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(90, 28)) as pilot:
            await _settle(app)
            await pilot.press("t")
            await pilot.pause()
            assert isinstance(app.screen, ConfirmationScreen)
            assert queue.get_task(task_id)["state"] == TaskState.CANCELLED.value

            await pilot.press("n")
            await pilot.press("t")
            await pilot.pause()
            await pilot.press("y")
            await _settle(app)
            assert queue.get_task(task_id)["state"] == TaskState.QUEUED.value

    asyncio.run(scenario())


def test_submit_form_writes_single_gpu_task_to_shared_queue(tmp_path: Path) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        queue = FilesystemQueue(root)
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(100, 40)) as pilot:
            await _settle(app)
            await pilot.press("s")
            await pilot.pause()
            assert isinstance(app.screen, SubmitTaskScreen)

            app.screen.query_one("#submit-name", Input).value = "tui-training"
            app.screen.query_one("#submit-project", Input).value = "demo"
            app.screen.query_one("#submit-cwd", Input).value = str(tmp_path)
            app.screen.query_one("#submit-command", Input).value = (
                "python train.py --label 'first run'"
            )
            app.screen.query_one("#submit-gpu", Checkbox).value = True
            app.screen.query_one("#submit-gpu-memory", Input).value = "16GiB"
            app.screen.query_one("#submit-cpu", Input).value = "4"
            app.screen.query_one("#submit-ram", Input).value = "32GiB"
            app.screen.query_one("#submit-timeout", Input).value = "12h"
            app.screen.query_one("#submit-attempts", Input).value = "3"
            app.screen.query_one("#submit-task", Button).press()
            await _settle(app)

            tasks = queue.list_tasks()
            assert len(tasks) == 1
            task_id = str(tasks[0]["task_id"])
            spec = queue.get_task(task_id)["spec"]
            assert spec["execution"]["argv"] == [
                "python",
                "train.py",
                "--label",
                "first run",
            ]
            assert spec["execution"]["cwd"] == str(tmp_path.resolve())
            assert spec["execution"]["timeout_seconds"] == 43_200
            assert spec["resources"] == {
                "gpu_count": 1,
                "gpu_memory_min_mib": 16 * 1024,
                "gpu_exclusive": True,
                "gpu_models": [],
                "gpu_max_utilization_percent": 20,
                "cpu_cores": 4,
                "ram_mib": 32 * 1024,
                "required_worker_labels": {},
                "forbidden_worker_ids": [],
            }
            assert spec["retry"]["max_attempts"] == 3
            assert root.joinpath("tasks", task_id, "spec.json").is_file()

    asyncio.run(scenario())


def test_failed_attempt_can_be_retried_from_tui(tmp_path: Path) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        queue = FilesystemQueue(root)
        registry = WorkerRegistry(root)
        session = _worker_session(registry)
        task_id = str(queue.submit(_spec(tmp_path))["task_id"])
        grant = queue.try_claim(
            task_id,
            worker_session=session,
            assigned_resources=AssignedResources(cpu_cores=1, ram_mib=1024),
            actor="test",
        )
        assert grant is not None
        queue.mark_started(
            grant,
            pid=os.getpid(),
            process_create_time=psutil.Process().create_time(),
            argv=grant.task.execution.argv,
            actor="test",
        )
        queue.finish_attempt(
            grant,
            exit_code=1,
            failure_reason=FailureReason.NONZERO_EXIT,
            actor="test",
        )
        queue.cancel_task(task_id, actor="test")
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(90, 28)) as pilot:
            await _settle(app)
            await pilot.press("t", "y")
            await _settle(app)
            assert queue.get_task(task_id)["state"] == TaskState.QUEUED.value

    asyncio.run(scenario())


def test_refresh_preserves_explicit_task_selection(tmp_path: Path) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        queue = FilesystemQueue(root)
        older_id = str(queue.submit(_spec(tmp_path, name="older"))["task_id"])
        newer_id = str(queue.submit(_spec(tmp_path, name="newer"))["task_id"])
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(100, 28)):
            await _settle(app)
            assert app.selected_task_id == newer_id
            table = app.query_one("#tasks-table", DataTable)
            older_row = table.get_row_index(older_id)
            table.move_cursor(row=older_row)
            await _settle(app)
            assert app.selected_task_id == older_id

            app.action_refresh()
            await _settle(app)
            assert app.selected_task_id == older_id
            assert table.cursor_row == table.get_row_index(older_id)

    asyncio.run(scenario())


def test_refresh_keeps_table_scroll_position(tmp_path: Path) -> None:
    async def scenario() -> None:
        root = tmp_path / "queue"
        queue = FilesystemQueue(root)
        for index in range(30):
            queue.submit(_spec(tmp_path, name=f"task-{index}"))
        app = DistributedWorkerTUI(root, refresh_interval_seconds=60)

        async with app.run_test(size=(100, 12)) as pilot:
            await _settle(app)
            table = app.query_one("#tasks-table", DataTable)
            table.scroll_to(y=5, animate=False)
            await pilot.pause()
            scroll_before = table.scroll_offset.y
            rows_before = table.row_count
            assert scroll_before > 0

            app.action_refresh()
            await _settle(app)

            assert table.row_count == rows_before
            assert table.scroll_offset.y == scroll_before

    asyncio.run(scenario())
