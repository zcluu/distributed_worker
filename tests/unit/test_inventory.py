from __future__ import annotations

from typing import cast

from distributed_worker.agent.inventory import HostInventory, ResourcePool
from distributed_worker.domain.resources import (
    GPUDevice,
    GPUStatus,
    ResourceCapacity,
    ResourceSnapshot,
)
from distributed_worker.domain.task_spec import ExecutionSpec, ResourceSpec, TaskSpec


class _FixedInventory:
    def __init__(self) -> None:
        self.capacity = ResourceCapacity(
            cpu_cores=8,
            ram_mib=16_384,
            gpus=[
                GPUDevice(
                    index=0,
                    uuid="GPU-test",
                    model="Test GPU",
                    total_memory_mib=24_576,
                )
            ],
        )

    def snapshot(self) -> ResourceSnapshot:
        return ResourceSnapshot(
            cpu_available=8,
            ram_available_mib=16_384,
            gpus=[
                GPUStatus(
                    index=0,
                    uuid="GPU-test",
                    free_memory_mib=24_000,
                    utilization_percent=0,
                    compute_processes=0,
                )
            ],
        )


def test_worker_snapshot_marks_reserved_gpu_unavailable(tmp_path) -> None:
    inventory = cast(HostInventory, _FixedInventory())
    pool = ResourcePool(inventory, labels={})
    task = TaskSpec(
        name="gpu-task",
        execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        resources=ResourceSpec(gpu_count=1),
    )

    assigned = pool.reserve("task-1", task, worker_id="worker-1")

    assert assigned is not None
    assert assigned.gpu_uuids == ["GPU-test"]
    assert pool.snapshot().gpus[0].available is False


def test_max_tasks_per_gpu_limits_even_shared_tasks(tmp_path) -> None:
    inventory = cast(HostInventory, _FixedInventory())
    pool = ResourcePool(inventory, labels={}, max_tasks_per_gpu=2)
    task = TaskSpec(
        name="shared-gpu-task",
        execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        resources=ResourceSpec(
            gpu_count=1,
            gpu_memory_min_mib=1_000,
            gpu_exclusive=False,
        ),
    )

    assert pool.reserve("task-1", task, worker_id="worker-1") is not None
    assert pool.reserve("task-2", task, worker_id="worker-1") is not None
    assert pool.reserve("task-3", task, worker_id="worker-1") is None


def test_max_tasks_per_gpu_one_forces_one_task_per_gpu(tmp_path) -> None:
    inventory = cast(HostInventory, _FixedInventory())
    pool = ResourcePool(inventory, labels={}, max_tasks_per_gpu=1)
    task = TaskSpec(
        name="shared-gpu-task",
        execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        resources=ResourceSpec(
            gpu_count=1,
            gpu_memory_min_mib=1_000,
            gpu_exclusive=False,
        ),
    )

    assert pool.reserve("task-1", task, worker_id="worker-1") is not None
    assert pool.reserve("task-2", task, worker_id="worker-1") is None


class _TwoGpuInventory:
    """Two identical GPUs used to check load spreading across devices."""

    def __init__(self) -> None:
        self.capacity = ResourceCapacity(
            cpu_cores=8,
            ram_mib=16_384,
            gpus=[
                GPUDevice(index=0, uuid="GPU-a", model="GPU", total_memory_mib=24_576),
                GPUDevice(index=1, uuid="GPU-b", model="GPU", total_memory_mib=24_576),
            ],
        )

    def snapshot(self) -> ResourceSnapshot:
        return ResourceSnapshot(
            cpu_available=8,
            ram_available_mib=16_384,
            gpus=[
                GPUStatus(
                    index=0,
                    uuid="GPU-a",
                    free_memory_mib=24_000,
                    utilization_percent=0,
                    compute_processes=0,
                ),
                GPUStatus(
                    index=1,
                    uuid="GPU-b",
                    free_memory_mib=24_000,
                    utilization_percent=0,
                    compute_processes=0,
                ),
            ],
        )


def test_reserve_spreads_shared_tasks_across_gpus_before_refilling(tmp_path) -> None:
    inventory = cast(HostInventory, _TwoGpuInventory())
    pool = ResourcePool(inventory, labels={}, max_tasks_per_gpu=2)
    task = TaskSpec(
        name="shared-gpu-task",
        execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        resources=ResourceSpec(
            gpu_count=1,
            gpu_memory_min_mib=1_000,
            gpu_exclusive=False,
        ),
    )

    first = pool.reserve("task-1", task, worker_id="worker-1")
    second = pool.reserve("task-2", task, worker_id="worker-1")
    third = pool.reserve("task-3", task, worker_id="worker-1")

    assert first is not None and second is not None and third is not None
    # The first two tasks land on different GPUs, then the third refills.
    assert first.gpu_uuids != second.gpu_uuids
    assert sorted([first.gpu_uuids[0], second.gpu_uuids[0], third.gpu_uuids[0]]).count(
        first.gpu_uuids[0]
    ) == 2


def test_assign_cooldown_prefers_other_gpus_even_when_load_is_equal(tmp_path) -> None:
    """A just-assigned GPU is de-prioritized until its cooldown expires."""
    inventory = cast(HostInventory, _TwoGpuInventory())
    pool = ResourcePool(
        inventory,
        labels={},
        max_tasks_per_gpu=5,
        gpu_assign_cooldown_seconds=5.0,
    )
    task = TaskSpec(
        name="shared-gpu-task",
        execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        resources=ResourceSpec(gpu_count=1, gpu_memory_min_mib=1_000),
    )

    first = pool.reserve("task-1", task, worker_id="worker-1")
    assert first is not None
    pool.release("task-1")

    # Both GPUs are now idle; without the cooldown the same card would win
    # again because memory and UUID order are unchanged.
    second = pool.reserve("task-2", task, worker_id="worker-1")

    assert second is not None
    assert second.gpu_uuids != first.gpu_uuids


def test_assign_cooldown_zero_falls_back_to_load_then_memory(tmp_path) -> None:
    """With cooldown disabled, the least-loaded then smallest GPU wins."""
    inventory = cast(HostInventory, _TwoGpuInventory())
    pool = ResourcePool(
        inventory,
        labels={},
        max_tasks_per_gpu=5,
        gpu_assign_cooldown_seconds=0,
    )
    task = TaskSpec(
        name="shared-gpu-task",
        execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        resources=ResourceSpec(gpu_count=1, gpu_memory_min_mib=1_000),
    )

    first = pool.reserve("task-1", task, worker_id="worker-1")
    second = pool.reserve("task-2", task, worker_id="worker-1")

    assert first is not None and second is not None
    # Cooldown off + equal memory: the second card has fewer assignments.
    assert first.gpu_uuids != second.gpu_uuids


def test_max_tasks_per_gpu_zero_keeps_unlimited_sharing(tmp_path) -> None:
    inventory = cast(HostInventory, _FixedInventory())
    pool = ResourcePool(inventory, labels={})
    task = TaskSpec(
        name="shared-gpu-task",
        execution=ExecutionSpec(argv=["/bin/true"], cwd=str(tmp_path)),
        resources=ResourceSpec(
            gpu_count=1,
            gpu_memory_min_mib=1_000,
            gpu_exclusive=False,
        ),
    )

    assert pool.reserve("task-1", task, worker_id="worker-1") is not None
    assert pool.reserve("task-2", task, worker_id="worker-1") is not None
    assert pool.reserve("task-3", task, worker_id="worker-1") is not None
