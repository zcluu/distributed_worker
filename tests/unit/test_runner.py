from __future__ import annotations

import json
from pathlib import Path

import pytest

from distributed_worker.filesystem.queue import FilesystemQueue
from distributed_worker.runner import (
    _default_name,
    _result_spec,
    _task_exit_code,
    build_parser,
    main,
)
from distributed_worker.units import parse_capacity_mib, parse_duration_seconds


def test_units_accept_terminal_friendly_values() -> None:
    assert parse_capacity_mib("20GiB") == 20 * 1024
    assert parse_capacity_mib("1 GB") == 954
    assert parse_duration_seconds("2h") == 7200
    assert parse_duration_seconds("500ms") == 0.5


def test_run_parser_uses_single_gpu_and_consistent_short_options() -> None:
    values = build_parser().parse_args(
        [
            "-r",
            "/shared/queue",
            "-n",
            "smoke",
            "-C",
            "/shared/project",
            "-g",
            "-m",
            "12GiB",
            "-c",
            "4",
            "-M",
            "8GiB",
            "-t",
            "2h",
            "-d",
            "--",
            "python",
            "train.py",
        ]
    )
    assert values.gpu is True
    assert values.gpu_memory == "12GiB"
    assert values.command[-2:] == ["python", "train.py"]


def test_run_requires_an_explicit_command_boundary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "queue"

    assert main(["-r", str(root), "-d", "/bin/echo", "hello"]) == 2

    assert "command must follow '--'" in capsys.readouterr().err
    assert not root.exists()


def test_run_options_cannot_be_abbreviated() -> None:
    with pytest.raises(SystemExit):
        build_parser().parse_args(["--gpu-memo", "1GiB", "--", "/bin/true"])


def test_run_help_does_not_require_a_child_command(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["--help"]) == 0
    output = capsys.readouterr().out
    assert output.startswith("usage: dw-run ")
    assert "--require-worker-label" in output


def test_run_errors_use_the_primary_command_name(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["--unknown"]) == 2
    assert capsys.readouterr().err.startswith("dw-run: ")


def test_run_rejects_an_uninitialized_root_without_creating_it(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "misspelled-queue"

    assert main(["-r", str(root), "-d", "--", "/bin/true"]) == 2

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "dw init" in captured.err
    assert not root.exists()


def test_child_help_is_preserved_after_the_command_boundary(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert main(["-r", str(root), "-d", "--", "/bin/echo", "--help"]) == 0

    queue = FilesystemQueue(root)
    task = queue.get_task(str(queue.list_tasks()[0]["task_id"]))
    assert task["spec"]["execution"]["argv"] == ["/bin/echo", "--help"]


def test_json_output_requires_detached_submission(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "queue"

    assert main(["-r", str(root), "--json", "--", "/bin/true"]) == 2

    assert "--json requires --detach" in capsys.readouterr().err
    assert not root.exists()


@pytest.mark.parametrize(
    "gpu_option",
    [
        ["--gpu-memory", "1GiB"],
        ["--gpu-model", "H100"],
        ["--gpu-shared"],
        ["--gpu-max-utilization", "10"],
    ],
)
def test_gpu_only_options_require_gpu(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    gpu_option: list[str],
) -> None:
    root = tmp_path / "queue"

    assert main(["-r", str(root), "-d", *gpu_option, "--", "/bin/true"]) == 2

    assert "requires --gpu" in capsys.readouterr().err
    assert not root.exists()


def test_gpu_defaults_to_zero_minimum_memory(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert main(["-r", str(root), "-d", "-g", "--", "/bin/true"]) == 0

    assert "submitted" in capsys.readouterr().out
    queue = FilesystemQueue(root)
    task = queue.list_tasks()[0]
    spec = queue.get_task(str(task["task_id"]))["spec"]
    assert spec["resources"]["gpu_count"] == 1
    assert spec["resources"]["gpu_memory_min_mib"] == 0


def test_gpu_accepts_explicit_zero_minimum_memory(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert (
        main(
            [
                "-r",
                str(root),
                "-d",
                "-g",
                "-m",
                "0MiB",
                "--",
                "/bin/true",
            ]
        )
        == 0
    )

    task = FilesystemQueue(root).get_task(
        str(FilesystemQueue(root).list_tasks()[0]["task_id"])
    )
    assert task["spec"]["resources"]["gpu_memory_min_mib"] == 0


def test_zero_capacity_remains_invalid_for_ram() -> None:
    with pytest.raises(ValueError, match="at least 1 MiB"):
        parse_capacity_mib("0MiB")


def test_gpu_accepts_zero_maximum_utilization(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert (
        main(
            [
                "-r",
                str(root),
                "-d",
                "-g",
                "--gpu-max-utilization",
                "0",
                "--",
                "/bin/true",
            ]
        )
        == 0
    )

    queue = FilesystemQueue(root)
    task = queue.get_task(str(queue.list_tasks()[0]["task_id"]))
    assert task["spec"]["resources"]["gpu_max_utilization_percent"] == 0


def test_required_worker_label_must_use_a_portable_key(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "queue"

    assert (
        main(
            [
                "-r",
                str(root),
                "-d",
                "--require-worker-label",
                "bad key=value",
                "--",
                "/bin/true",
            ]
        )
        == 2
    )

    assert "invalid label" in capsys.readouterr().err
    assert not root.exists()


def test_json_detached_submission_writes_only_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert main(["-r", str(root), "-d", "-j", "--", "/bin/true"]) == 0

    output = json.loads(capsys.readouterr().out)
    assert output["state"] == "QUEUED"


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        (["python", "/shared/project/train.py"], "train.py"),
        (["python3", "-u", "scripts/evaluate.py"], "evaluate.py"),
        (["/opt/venv/bin/python3.12", "-m", "package.training"], "package.training"),
        (["python", "-X", "dev", "train.py"], "train.py"),
        (["python", "-W", "ignore", "train.py"], "train.py"),
        (["python", "--check-hash-based-pycs", "always", "train.py"], "train.py"),
        (["bash", "scripts/train.sh"], "bash"),
    ],
)
def test_default_name_recognizes_python_scripts_and_modules(
    command: list[str], expected: str
) -> None:
    assert _default_name(command) == expected


def test_run_writes_every_launcher_parameter_to_the_public_task_spec(
    tmp_path: Path,
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)
    cwd = tmp_path / "project"
    cwd.mkdir()

    assert (
        main(
            [
                "--root",
                str(root),
                "--name",
                "complete-contract",
                "--project",
                "research",
                "--queue",
                "overnight",
                "--cwd",
                str(cwd),
                "--gpu",
                "--gpu-memory",
                "12GiB",
                "--gpu-model",
                "H100",
                "--gpu-model",
                "A100",
                "--gpu-shared",
                "--gpu-max-utilization",
                "17",
                "--cpu",
                "6",
                "--ram",
                "20GiB",
                "--priority",
                "42",
                "--timeout",
                "2h",
                "--terminate-grace",
                "11s",
                "--max-attempts",
                "4",
                "--retry-delay",
                "5s",
                "--retry-backoff",
                "3",
                "--retry-max-delay",
                "2m",
                "--env",
                "MODE=train",
                "--label",
                "owner=platform",
                "--require-worker-label",
                "rack=east",
                "--require-worker-label",
                "storage=nfs",
                "--forbid-worker",
                "worker-maintenance",
                "--retry-on",
                "NONZERO_EXIT",
                "--retry-on",
                "WORKER_LOST",
                "--prefer-different-worker-on",
                "WORKER_LOST",
                "--result-path",
                "{output_dir}/metrics.json",
                "--result-format",
                "json",
                "--result-optional",
                "--result-equals",
                'metrics.phase="validation"',
                "--result-equals",
                "metrics.epoch=12",
                "--result-nonempty",
                "metrics.values",
                "--detach",
                "--",
                "python",
                "train.py",
                "--message",
                "",
                "--payload",
                "{literal}",
            ]
        )
        == 0
    )

    queue = FilesystemQueue(root)
    item = queue.list_tasks()[0]
    spec = queue.get_task(str(item["task_id"]))["spec"]
    assert spec == {
        "schema_version": "distributedworker.task/v1",
        "name": "complete-contract",
        "project": "research",
        "queue": "overnight",
        "priority": 42,
        "labels": {"owner": "platform"},
        "execution": {
            "argv": [
                "python",
                "train.py",
                "--message",
                "",
                "--payload",
                "{literal}",
            ],
            "cwd": str(cwd),
            "env": {"MODE": "train"},
            "timeout_seconds": 7200.0,
            "terminate_grace_seconds": 11.0,
        },
        "resources": {
            "gpu_count": 1,
            "gpu_memory_min_mib": 12 * 1024,
            "gpu_exclusive": False,
            "gpu_models": ["H100", "A100"],
            "gpu_max_utilization_percent": 17,
            "cpu_cores": 6,
            "ram_mib": 20 * 1024,
            "required_worker_labels": {"rack": "east", "storage": "nfs"},
            "forbidden_worker_ids": ["worker-maintenance"],
        },
        "retry": {
            "max_attempts": 4,
            "initial_delay_seconds": 5.0,
            "backoff_multiplier": 3.0,
            "max_delay_seconds": 120.0,
            "retry_on": ["NONZERO_EXIT", "WORKER_LOST"],
            "prefer_different_worker_on": ["WORKER_LOST"],
        },
        "result": {
            "path": "{output_dir}/metrics.json",
            "format": "json",
            "required": False,
            "checks": {
                "equals": {"metrics.phase": "validation", "metrics.epoch": 12},
                "nonempty": ["metrics.values"],
            },
        },
    }


def test_result_contract_defaults_to_optional_none() -> None:
    assert _result_spec(None, None, False).format == "none"
    result = _result_spec("{output_dir}/metrics.json", None, False)
    assert result.format == "json"
    assert result.required is True


def test_result_checks_imply_a_required_json_result() -> None:
    result = _result_spec(
        None,
        None,
        False,
        equals=['status="ok"'],
        nonempty=["metrics.values"],
    )
    assert result.format == "json"
    assert result.required is True
    assert result.checks.equals == {"status": "ok"}
    assert result.checks.nonempty == ["metrics.values"]


def test_retry_on_none_disables_automatic_retries(tmp_path: Path) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert (
        main(
            [
                "--root",
                str(root),
                "--retry-on",
                "none",
                "--detach",
                "--",
                "/bin/false",
            ]
        )
        == 0
    )

    queue = FilesystemQueue(root)
    task_id = str(queue.list_tasks()[0]["task_id"])
    assert queue.get_task(task_id)["spec"]["retry"]["retry_on"] == []


@pytest.mark.parametrize(
    "options",
    [
        ["--retry-on", "none", "--retry-on", "NONZERO_EXIT"],
        [
            "--prefer-different-worker-on",
            "none",
            "--prefer-different-worker-on",
            "WORKER_LOST",
        ],
    ],
)
def test_none_cannot_be_mixed_with_failure_reasons(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    options: list[str],
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert main(["--root", str(root), *options, "--detach", "--", "/bin/true"]) == 2

    assert "'none' cannot be combined" in capsys.readouterr().err
    assert FilesystemQueue(root).list_tasks() == []


def test_result_equality_requires_valid_json(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert (
        main(
            [
                "--root",
                str(root),
                "--result-equals",
                "metrics.score=not-json",
                "--detach",
                "--",
                "/bin/true",
            ]
        )
        == 2
    )

    assert "invalid JSON value" in capsys.readouterr().err
    assert FilesystemQueue(root).list_tasks() == []


def test_result_equality_rejects_nonstandard_json_constants(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "queue"
    FilesystemQueue(root)

    assert (
        main(
            [
                "--root",
                str(root),
                "--result-equals",
                "metrics.score=NaN",
                "--detach",
                "--",
                "/bin/true",
            ]
        )
        == 2
    )

    assert "non-standard JSON constant" in capsys.readouterr().err
    assert FilesystemQueue(root).list_tasks() == []


def test_result_checks_reject_non_json_result_format() -> None:
    with pytest.raises(ValueError, match="require --result-format json"):
        _result_spec(
            "{output_dir}/artifact.bin",
            "file",
            False,
            nonempty=["metrics"],
        )


def test_task_exit_code_uses_shell_signal_convention() -> None:
    assert _task_exit_code({"state": "FAILED", "attempts": [{"exit_code": -15}]}) == 143
    assert _task_exit_code({"state": "FAILED", "attempts": [{"exit_code": -9}]}) == 137
