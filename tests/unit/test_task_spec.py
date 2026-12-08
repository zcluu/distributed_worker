from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from distributed_worker.domain.task_spec import (
    ExecutionSpec,
    ResourceSpec,
    ResultChecks,
    ResultSpec,
    TaskSpec,
    render_value,
)


def test_task_requires_absolute_shared_cwd(tmp_path: Path) -> None:
    spec = TaskSpec(
        name="smoke",
        execution=ExecutionSpec(argv=["python", "train.py"], cwd=str(tmp_path)),
    )

    assert spec.execution.cwd == str(tmp_path)
    assert spec.result.format == "none"

    with pytest.raises(ValidationError, match="absolute path"):
        ExecutionSpec(argv=["python", "train.py"], cwd="relative/path")


def test_execution_preserves_literal_braces_and_renders_known_runtime_values(
    tmp_path: Path,
) -> None:
    execution = ExecutionSpec(
        argv=["python", "train.py", "--output", "{output_dir}", "{literal}"],
        cwd=str(tmp_path),
        env={"RUN_ID": "{attempt_id}"},
    )

    assert render_value(execution.argv[-2], {"output_dir": "/shared/output"}) == (
        "/shared/output"
    )
    assert render_value(execution.argv[-1], {}, strict=False) == "{literal}"


def test_task_protocol_allows_at_most_one_gpu() -> None:
    assert ResourceSpec(gpu_count=1).gpu_count == 1
    with pytest.raises(ValidationError, match="less than or equal to 1"):
        ResourceSpec(gpu_count=2)


def test_argv_preserves_empty_child_arguments_but_rejects_empty_executable(
    tmp_path: Path,
) -> None:
    execution = ExecutionSpec(argv=["python", "-c", "", ""], cwd=str(tmp_path))

    assert execution.argv == ["python", "-c", "", ""]

    with pytest.raises(ValidationError, match=r"argv\[0\]"):
        ExecutionSpec(argv=["", "allowed-after-argv-zero"], cwd=str(tmp_path))


def test_required_worker_labels_use_the_same_contract_as_task_labels() -> None:
    assert ResourceSpec(required_worker_labels={"rack.zone": "east"}).required_worker_labels == {
        "rack.zone": "east"
    }

    with pytest.raises(ValidationError, match="invalid label"):
        ResourceSpec(required_worker_labels={"bad key": "value"})


def test_result_path_is_confined_to_the_attempt_output_directory() -> None:
    assert ResultSpec(path="nested/result.json", format="json").path == "nested/result.json"
    assert (
        ResultSpec(path="{output_dir}/results/{task_id}.json", format="json").path
        == "{output_dir}/results/{task_id}.json"
    )

    with pytest.raises(ValidationError, match="attempt output directory"):
        ResultSpec(path="{attempt_dir}/result.json", format="json")
    with pytest.raises(ValidationError, match="attempt output directory"):
        ResultSpec(path="../result.json", format="json")
    with pytest.raises(ValidationError, match="attempt output directory"):
        ResultSpec(path="/tmp/result.json", format="json")


def test_result_checks_require_json_format() -> None:
    with pytest.raises(ValidationError, match="JSON result format"):
        ResultSpec(
            path="result.bin",
            format="file",
            checks=ResultChecks(nonempty=["metrics"]),
        )
