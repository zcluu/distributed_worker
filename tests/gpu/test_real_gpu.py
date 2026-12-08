from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from distributed_worker.agent.inventory import HostInventory
from distributed_worker.filesystem.queue import FilesystemQueue

_MIN_FREE_MEMORY_MIB = 512
_MAX_IDLE_UTILIZATION_PERCENT = 5


@pytest.mark.gpu
def test_nvml_reports_real_devices_without_allocating_gpu_memory() -> None:
    with HostInventory(["all"]) as inventory:
        if not inventory.capacity.gpus:
            pytest.skip("NVML did not report any NVIDIA GPUs")
        snapshot = inventory.snapshot()
        assert len(snapshot.gpus) == len(inventory.capacity.gpus)
        assert {item.uuid for item in snapshot.gpus} == {
            item.uuid for item in inventory.capacity.gpus
        }
        assert all(item.total_memory_mib > 0 for item in inventory.capacity.gpus)


@pytest.mark.gpu
def test_real_agent_executes_one_process_on_one_idle_gpu(tmp_path: Path) -> None:
    selected_uuid = _idle_gpu_uuid()
    python = _cuda_python(selected_uuid)
    root = tmp_path / "queue"
    worker_id = f"worker-gpu-{uuid.uuid4().hex}"
    fixture = Path(__file__).parents[1] / "fixtures" / "single_gpu_smoke.py"
    agent = _start_agent(root, selected_uuid, worker_id)
    try:
        # CUDA preflight creates a short-lived context. Require the device to be idle again
        # before publishing work; the Agent repeats the exclusive check while claiming it.
        _require_gpu_idle(selected_uuid)
        completed = _run_task(root, tmp_path, python, fixture)
        assert completed.returncode == 0, _subprocess_diagnostics(completed, agent)
        assert "single-gpu-smoke stdout:" in completed.stdout
        assert "task " in completed.stdout and ": SUCCEEDED" in completed.stdout
        assert "single-gpu-smoke stderr" in completed.stderr

        queue = FilesystemQueue(root)
        tasks = queue.list_tasks()
        assert len(tasks) == 1
        task_id = str(tasks[0]["task_id"])
        snapshot = queue.get_task(task_id)
        assert snapshot["state"] == "SUCCEEDED"
        state_record = snapshot["state_record"]
        assert state_record["winning_attempt_id"] is not None
        assert state_record["attempt_count"] == 1
        assert state_record["execution_count"] == 1
        assert state_record["current_attempt_id"] is None
        assert len(snapshot["attempts"]) == 1

        attempt = snapshot["attempts"][0]
        attempt_id = str(attempt["attempt_id"])
        assert attempt["state"] == "SUCCEEDED"
        assert attempt["exit_code"] == 0
        assert attempt["failure_reason"] is None
        assert attempt["worker_id"] == worker_id
        assert attempt["assigned_resources"] == {
            "cpu_cores": 1,
            "ram_mib": 64,
            "gpu_uuids": [selected_uuid],
        }
        assert state_record["winning_attempt_id"] == attempt_id

        attempt_dir = Path(attempt["attempt_dir"])
        stdout_path = Path(attempt["stdout_path"])
        stderr_path = Path(attempt["stderr_path"])
        agent_log_path = Path(attempt["agent_log_path"])
        output_dir = Path(attempt["output_dir"])
        assert attempt_dir.parent.name == "attempts"
        assert stdout_path == attempt_dir / "logs" / "stdout.log"
        assert stderr_path == attempt_dir / "logs" / "stderr.log"
        assert agent_log_path == attempt_dir / "logs" / "agent.jsonl"
        assert output_dir == attempt_dir / "output"

        result_path = output_dir / "result.json"
        result = json.loads(result_path.read_text(encoding="utf-8"))
        assert result == {
            "attempt_id": attempt_id,
            "cwd": str(tmp_path),
            "device_count": 1,
            "device_name": result["device_name"],
            "gpu_uuids": selected_uuid,
            "task_id": task_id,
            "tensor_sum": 523776.0,
            "visible": selected_uuid,
            "worker_id": worker_id,
        }
        assert result["device_name"]
        assert attempt["result_manifest"]["path"] == str(result_path)
        assert attempt["result_manifest"]["size_bytes"] == result_path.stat().st_size
        assert attempt["result_manifest"]["result"] == result

        stdout = stdout_path.read_text(encoding="utf-8")
        stderr = stderr_path.read_text(encoding="utf-8")
        agent_events = [
            json.loads(line) for line in agent_log_path.read_text(encoding="utf-8").splitlines()
        ]
        assert "single-gpu-smoke stdout:" in stdout
        assert selected_uuid in stdout
        assert stderr.strip() == "single-gpu-smoke stderr"
        assert {event["event"] for event in agent_events} >= {
            "admission_started",
            "process_started",
            "process_finished",
        }
        assert all(event["attempt_id"] == attempt_id for event in agent_events)
        assert all(event["worker_id"] == worker_id for event in agent_events)

        final = json.loads((root / "tasks" / task_id / "final.json").read_text(encoding="utf-8"))
        assert final["winning_attempt_id"] == attempt_id
        assert final["output_dir"] == str(output_dir)
        assert final["result_manifest"] == attempt["result_manifest"]
    finally:
        _stop_process(agent)


def _idle_gpu_uuid() -> str:
    with HostInventory(["all"]) as inventory:
        snapshot = inventory.snapshot()
        candidates = [
            status.uuid
            for status in snapshot.gpus
            if _is_idle(status.model_dump(mode="python"))
        ]
    if not candidates:
        pytest.skip(
            "no idle GPU is available (requires zero compute processes, at least "
            f"{_MIN_FREE_MEMORY_MIB} MiB free, and at most "
            f"{_MAX_IDLE_UTILIZATION_PERCENT}% utilization)"
        )
    return candidates[0]


def _require_gpu_idle(gpu_uuid: str) -> None:
    with HostInventory([gpu_uuid]) as inventory:
        snapshot = inventory.snapshot()
        if len(snapshot.gpus) != 1 or not _is_idle(snapshot.gpus[0].model_dump(mode="python")):
            pytest.skip(f"selected GPU {gpu_uuid} is no longer idle; it will not be used")


def _is_idle(status: dict[str, Any]) -> bool:
    return bool(
        status["available"]
        and status["compute_processes"] == 0
        and status["free_memory_mib"] >= _MIN_FREE_MEMORY_MIB
        and status["utilization_percent"] <= _MAX_IDLE_UTILIZATION_PERCENT
    )


def _cuda_python(gpu_uuid: str) -> Path:
    value = os.environ.get("DW_GPU_TEST_PYTHON")
    if not value:
        pytest.skip("set DW_GPU_TEST_PYTHON to a CUDA-enabled PyTorch interpreter")
    python = Path(value)
    if not python.is_file():
        pytest.skip("set DW_GPU_TEST_PYTHON to a CUDA-enabled PyTorch interpreter")
    environment = os.environ.copy()
    environment["CUDA_VISIBLE_DEVICES"] = gpu_uuid
    completed = subprocess.run(
        [
            str(python),
            "-c",
            (
                "import torch; "
                "assert torch.cuda.is_available(); "
                "assert torch.cuda.device_count() == 1"
            ),
        ],
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
        env=environment,
    )
    if completed.returncode != 0:
        pytest.skip(
            f"{python} is not CUDA-capable for the selected GPU: {completed.stderr.strip()}"
        )
    return python


def _start_agent(root: Path, gpu_uuid: str, worker_id: str) -> subprocess.Popen[str]:
    FilesystemQueue(root)
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "distributed_worker.agent.cli",
            "--root",
            str(root),
            "--worker-id",
            worker_id,
            "--gpus",
            gpu_uuid,
            "--max-tasks",
            "1",
            "--poll-seconds",
            "0.05",
            "--heartbeat-seconds",
            "0.2",
            "--claim-stale-seconds",
            "3",
            "--worker-stale-seconds",
            "3",
            "--wrapper-watchdog-seconds",
            "0.5",
            "--orphan-terminate-grace-seconds",
            "0.5",
        ],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=os.environ.copy(),
    )
    heartbeat = root / "workers" / worker_id / "heartbeat.json"
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline and process.poll() is None:
        if heartbeat.is_file():
            return process
        time.sleep(0.05)
    diagnostics = _process_output(process)
    _stop_process(process)
    raise RuntimeError(f"GPU Agent did not register\n{diagnostics}")


def _run_task(
    root: Path,
    cwd: Path,
    python: Path,
    fixture: Path,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "distributed_worker.runner",
            "--root",
            str(root),
            "--name",
            "single-gpu-e2e",
            "--cwd",
            str(cwd),
            "--gpu",
            "--cpu",
            "1",
            "--ram",
            "64MiB",
            "--gpu-memory",
            f"{_MIN_FREE_MEMORY_MIB}MiB",
            "--gpu-max-utilization",
            str(_MAX_IDLE_UTILIZATION_PERCENT),
            "--max-attempts",
            "1",
            "--result-path",
            "{output_dir}/result.json",
            "--result-format",
            "json",
            "--",
            str(python),
            str(fixture),
        ],
        text=True,
        capture_output=True,
        timeout=90,
        check=False,
    )


def _subprocess_diagnostics(
    completed: subprocess.CompletedProcess[str], agent: subprocess.Popen[str]
) -> str:
    return (
        f"runner stdout:\n{completed.stdout}\nrunner stderr:\n{completed.stderr}\n"
        f"agent:\n{_process_output(agent)}"
    )


def _process_output(process: subprocess.Popen[str]) -> str:
    if process.poll() is None:
        return f"pid={process.pid} still running"
    stdout, stderr = process.communicate(timeout=1)
    return f"exit={process.returncode}\nstdout:\n{stdout}\nstderr:\n{stderr}"


def _stop_process(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
