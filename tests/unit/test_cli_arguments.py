from __future__ import annotations

import json
import os
import socket
import time
from pathlib import Path
from types import SimpleNamespace

import psutil
import pytest

from distributed_worker.agent.cli import build_parser as agent_build_parser
from distributed_worker.agent.cli import main as agent_main
from distributed_worker.cli import app
from distributed_worker.config import load_user_config
from distributed_worker.domain.resources import (
    AssignedResources,
    ResourceCapacity,
    ResourceSnapshot,
)
from distributed_worker.domain.task_spec import ExecutionSpec, TaskSpec
from distributed_worker.filesystem.models import WorkerRegistration
from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.filesystem.workers import WorkerRegistry
from distributed_worker.runner import build_parser as runner_build_parser
from distributed_worker.server_cli import build_parser as api_build_parser
from distributed_worker.server_cli import main as api_main


@pytest.mark.parametrize(
    "arguments",
    [
        ["-r", "{root}", "queue", "doctor"],
        ["queue", "doctor", "-r", "{root}"],
        ["--root", "{root}", "task", "list", "-j"],
        ["task", "list", "--root", "{root}", "-j"],
        ["events", "-r", "{root}", "--limit", "1"],
        ["worker", "list", "-r", "{root}", "-j"],
    ],
)
def test_root_is_accepted_before_or_after_nested_commands(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    arguments: list[str],
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)
    argv = [value.format(root=root) for value in arguments]

    assert app(argv) == 0
    assert root.joinpath("VERSION").is_file()
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("root_position", ["global", "local", "equals"])
def test_init_accepts_root_in_all_supported_forms(tmp_path: Path, root_position: str) -> None:
    root = tmp_path / root_position / "queue"
    config = tmp_path / root_position / "config.toml"
    if root_position == "global":
        argv = ["-r", str(root), "init", "--config", str(config)]
    elif root_position == "local":
        argv = ["init", "-r", str(root), "--config", str(config)]
    else:
        argv = ["init", f"--root={root}", "--config", str(config)]

    assert app(argv) == 0
    assert load_user_config(config).root == root.resolve()


@pytest.mark.parametrize("root_before_command", [True, False])
def test_delegated_run_accepts_root_and_preserves_command_arguments(
    tmp_path: Path, root_before_command: bool
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)
    prefix = ["-r", str(root), "run"] if root_before_command else ["run", "-r", str(root)]

    assert (
        app(
            [
                *prefix,
                "-d",
                "--",
                "/bin/echo",
                "--root",
                "child-value",
            ]
        )
        == 0
    )

    queue = FilesystemQueue(root)
    task = queue.get_task(str(queue.list_tasks()[0]["task_id"]))
    assert task["spec"]["execution"]["argv"] == [
        "/bin/echo",
        "--root",
        "child-value",
    ]


def test_delegated_run_preserves_empty_arguments_and_never_consumes_child_root(
    tmp_path: Path,
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert (
        app(
            [
                "run",
                "-r",
                str(root),
                "-d",
                "--",
                "/bin/echo",
                "",
                "--root",
                "child-value",
            ]
        )
        == 0
    )

    task = FilesystemQueue(root).get_task(
        str(FilesystemQueue(root).list_tasks()[0]["task_id"])
    )
    assert task["spec"]["execution"]["argv"] == [
        "/bin/echo",
        "",
        "--root",
        "child-value",
    ]


def test_conflicting_root_values_are_rejected(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"

    assert app(["-r", str(first), "task", "list", "-r", str(second)]) == 2
    assert "conflicting --root values" in capsys.readouterr().err
    assert not first.exists()
    assert not second.exists()


def test_short_option_contracts() -> None:
    agent_parser = agent_build_parser()
    api_parser = api_build_parser()
    assert agent_parser.parse_args(["-x", "4"]).max_tasks == 4
    assert agent_parser.parse_args(["-G", "1"]).max_tasks_per_gpu == 1
    assert agent_parser.parse_args(["--gpu-max-tasks", "2"]).max_tasks_per_gpu == 2
    assert agent_parser.parse_args(["--max-tasks-per-gpu", "3"]).max_tasks_per_gpu == 3
    assert agent_parser.parse_args(["-k", "2.5"]).max_clock_skew_seconds == 2.5
    assert api_parser.parse_args(["-o", "9000"]).port == 9000
    with pytest.raises(SystemExit):
        agent_parser.parse_args(["-n", "4"])
    with pytest.raises(SystemExit):
        api_parser.parse_args(["-P", "9000"])
    run_args = runner_build_parser().parse_args(["-P", "7", "--", "/bin/true"])
    assert run_args.priority == 7
    assert run_args.command == ["--", "/bin/true"]


def test_agent_stop_waits_for_confirmed_exit_by_default(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed: list[float | None] = []

    class StubLifecycle:
        def __init__(self, root: Path, worker_id: str) -> None:
            assert root == (tmp_path / "queue").resolve()
            assert worker_id == "worker-stop-default"

        def stop(self, *, wait_seconds: float | None) -> object:
            observed.append(wait_seconds)
            return SimpleNamespace(
                worker_id="worker-stop-default",
                status="OFFLINE",
            )

    monkeypatch.setattr(
        "distributed_worker.agent.cli.AgentLifecycle",
        StubLifecycle,
    )

    assert (
        agent_main(
            [
                "stop",
                "--root",
                str(tmp_path / "queue"),
                "--worker-id",
                "worker-stop-default",
            ]
        )
        == 0
    )
    assert observed == [None]
    assert "Agent worker-stop-default is OFFLINE" in capsys.readouterr().out


def test_queue_doctor_returns_nonzero_when_clock_check_fails(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observed: list[float] = []

    def failed_doctor(
        self: FilesystemQueue, *, max_clock_skew_seconds: float = 5
    ) -> dict[str, object]:
        observed.append(max_clock_skew_seconds)
        return {
            "root": str(self.root),
            "checks": {"storage_clock": False},
            "clock": {"ok": False},
            "ok": False,
        }

    monkeypatch.setattr(FilesystemQueue, "doctor", failed_doctor)

    root = tmp_path / "queue"
    FilesystemQueue(root)
    assert app(["-r", str(root), "queue", "doctor", "-k", "2.5"]) == 2
    assert observed == [2.5]
    assert json.loads(capsys.readouterr().out)["checks"]["storage_clock"] is False


def test_json_outputs_remain_machine_readable(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert app(["task", "list", "-j", "-r", str(root)]) == 0

    assert json.loads(capsys.readouterr().out) == []


def test_read_command_rejects_an_uninitialized_root_without_creating_it(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "misspelled-queue"

    assert app(["task", "list", "-j", "-r", str(root)]) == 2

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "dw init" in captured.err
    assert not root.exists()


def test_web_cli_reports_an_unusable_shared_root_without_a_traceback(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    invalid_root = tmp_path / "not-a-directory"
    invalid_root.write_text("occupied", encoding="utf-8")

    assert api_main(["--root", str(invalid_root)]) == 2

    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("distributedworker-api: ")
    assert "Traceback" not in captured.err


def test_worker_json_and_table_include_active_task_mapping(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "queue"
    queue = FilesystemQueue(root)
    registry = WorkerRegistry(root)
    now = time.time()
    session = registry.register(
        WorkerRegistration(
            worker_id="worker-cli",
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
            name="cli-active",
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

    assert app(["worker", "list", "-j", "-r", str(root)]) == 0
    worker = json.loads(capsys.readouterr().out)[0]
    assert worker["active_tasks"][0]["task_name"] == "cli-active"

    assert app(["worker", "list", "-r", str(root)]) == 0
    output = capsys.readouterr().out
    assert "TASKS" in output
    assert "cli-active" in output

    assert (
        app(
            [
                "worker",
                "control",
                "worker-cli",
                "drain",
                "--reason",
                "maintenance",
                "-r",
                str(root),
            ]
        )
        == 0
    )
    control = json.loads(capsys.readouterr().out)
    assert control["desired_state"] == "DRAIN"
    assert control["reason"] == "maintenance"
