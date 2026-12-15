from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any

import psutil
import pynvml  # type: ignore[import-untyped]

from distributed_worker.domain.resources import (
    AssignedResources,
    GPUDevice,
    GPUStatus,
    ResourceCapacity,
    ResourceSnapshot,
)
from distributed_worker.domain.task_spec import ResourceSpec, TaskSpec
from distributed_worker.errors import DistributedWorkerError

_MIB = 1024 * 1024


class InventoryError(DistributedWorkerError):
    def __init__(self, message: str) -> None:
        super().__init__("INVENTORY_ERROR", message)


class HostInventory:
    def __init__(self, gpu_selectors: list[str]) -> None:
        self._lock = threading.RLock()
        self._nvml_available = False
        self._handles: dict[str, Any] = {}
        self._devices: list[GPUDevice] = []
        try:
            pynvml.nvmlInit()
            self._nvml_available = True
            all_devices = self._query_devices()
            self._devices = _select_devices(all_devices, gpu_selectors)
        except pynvml.NVMLError as exc:
            if gpu_selectors not in ([], ["all"]):
                raise InventoryError(f"NVML initialization failed: {exc}") from exc
            self._devices = []
        cpu_cores = psutil.cpu_count(logical=True) or 1
        total_ram_mib = int(psutil.virtual_memory().total) // _MIB
        self._capacity = ResourceCapacity(
            cpu_cores=cpu_cores,
            ram_mib=max(1, total_ram_mib),
            gpus=self._devices,
        )

    @property
    def capacity(self) -> ResourceCapacity:
        return self._capacity

    def snapshot(self) -> ResourceSnapshot:
        with self._lock:
            statuses: list[GPUStatus] = []
            if self._nvml_available:
                for device in self._devices:
                    handle = self._handles.get(device.uuid)
                    if handle is None:
                        statuses.append(
                            GPUStatus(
                                index=device.index,
                                uuid=device.uuid,
                                free_memory_mib=0,
                                utilization_percent=100,
                                compute_processes=0,
                                available=False,
                            )
                        )
                        continue
                    try:
                        memory = pynvml.nvmlDeviceGetMemoryInfo(handle)
                        utilization = pynvml.nvmlDeviceGetUtilizationRates(handle)
                        processes = pynvml.nvmlDeviceGetComputeRunningProcesses(handle)
                        statuses.append(
                            GPUStatus(
                                index=device.index,
                                uuid=device.uuid,
                                free_memory_mib=int(memory.free) // _MIB,
                                utilization_percent=int(utilization.gpu),
                                compute_processes=len(processes),
                            )
                        )
                    except pynvml.NVMLError:
                        statuses.append(
                            GPUStatus(
                                index=device.index,
                                uuid=device.uuid,
                                free_memory_mib=0,
                                utilization_percent=100,
                                compute_processes=0,
                                available=False,
                            )
                        )
            return ResourceSnapshot(
                cpu_available=self._capacity.cpu_cores,
                ram_available_mib=max(0, int(psutil.virtual_memory().available) // _MIB),
                gpus=statuses,
            )

    def close(self) -> None:
        with self._lock:
            if not self._nvml_available:
                return
            try:
                pynvml.nvmlShutdown()
            finally:
                self._nvml_available = False
                self._handles.clear()

    def __enter__(self) -> HostInventory:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def _query_devices(self) -> list[GPUDevice]:
        devices: list[GPUDevice] = []
        count = int(pynvml.nvmlDeviceGetCount())
        for index in range(count):
            handle = pynvml.nvmlDeviceGetHandleByIndex(index)
            uuid = _text(pynvml.nvmlDeviceGetUUID(handle))
            name = _text(pynvml.nvmlDeviceGetName(handle))
            memory = pynvml.nvmlDeviceGetMemoryInfo(handle)
            try:
                major, minor = pynvml.nvmlDeviceGetCudaComputeCapability(handle)
                capability = f"{int(major)}.{int(minor)}"
            except pynvml.NVMLError:
                capability = None
            device = GPUDevice(
                index=index,
                uuid=uuid,
                model=name,
                total_memory_mib=int(memory.total) // _MIB,
                compute_capability=capability,
            )
            devices.append(device)
            self._handles[uuid] = handle
        return devices


@dataclass(frozen=True, slots=True)
class LocalReservation:
    assigned: AssignedResources
    gpu_memory_mib: int
    gpu_exclusive: bool


class ResourcePool:
    def __init__(
        self,
        inventory: HostInventory,
        labels: dict[str, str],
        *,
        max_tasks_per_gpu: int = 0,
        gpu_assign_cooldown_seconds: float = 5.0,
    ) -> None:
        if max_tasks_per_gpu < 0:
            raise ValueError("max_tasks_per_gpu must be non-negative")
        if gpu_assign_cooldown_seconds < 0:
            raise ValueError("gpu_assign_cooldown_seconds must be non-negative")
        self.inventory = inventory
        self.labels = labels
        self.max_tasks_per_gpu = max_tasks_per_gpu
        self.gpu_assign_cooldown_seconds = gpu_assign_cooldown_seconds
        self._reservations: dict[str, LocalReservation] = {}
        self._last_assignment: dict[str, float] = {}
        self._lock = threading.Lock()

    def reserve(self, key: str, task: TaskSpec, *, worker_id: str) -> AssignedResources | None:
        with self._lock:
            if key in self._reservations:
                return self._reservations[key].assigned
            resources = task.resources
            if worker_id in resources.forbidden_worker_ids:
                return None
            if any(
                self.labels.get(name) != value
                for name, value in resources.required_worker_labels.items()
            ):
                return None
            snapshot = self.inventory.snapshot()
            reserved_cpu = sum(item.assigned.cpu_cores for item in self._reservations.values())
            reserved_ram = sum(item.assigned.ram_mib for item in self._reservations.values())
            if self.inventory.capacity.cpu_cores - reserved_cpu < resources.cpu_cores:
                return None
            if min(
                snapshot.ram_available_mib,
                self.inventory.capacity.ram_mib - reserved_ram,
            ) < resources.ram_mib:
                return None
            gpu_uuids = self._select_gpus(resources, snapshot)
            if gpu_uuids is None:
                return None
            assigned = AssignedResources(
                cpu_cores=resources.cpu_cores,
                ram_mib=resources.ram_mib,
                gpu_uuids=gpu_uuids,
            )
            self._reservations[key] = LocalReservation(
                assigned=assigned,
                gpu_memory_mib=resources.gpu_memory_min_mib,
                gpu_exclusive=resources.gpu_exclusive,
            )
            return assigned

    def release(self, key: str) -> None:
        with self._lock:
            self._reservations.pop(key, None)

    def snapshot(self) -> ResourceSnapshot:
        with self._lock:
            raw = self.inventory.snapshot()
            reserved_cpu = sum(item.assigned.cpu_cores for item in self._reservations.values())
            reserved_ram = sum(item.assigned.ram_mib for item in self._reservations.values())
            reserved_gpus = {
                uuid
                for reservation in self._reservations.values()
                for uuid in reservation.assigned.gpu_uuids
            }
            return raw.model_copy(
                update={
                    "cpu_available": max(0, raw.cpu_available - reserved_cpu),
                    "ram_available_mib": max(0, raw.ram_available_mib - reserved_ram),
                    "gpus": [
                        status.model_copy(
                            update={
                                "available": bool(
                                    status.available
                                    and status.compute_processes == 0
                                    and status.uuid not in reserved_gpus
                                )
                            }
                        )
                        for status in raw.gpus
                    ],
                }
            )

    def _select_gpus(
        self, resources: ResourceSpec, snapshot: ResourceSnapshot
    ) -> list[str] | None:
        if resources.gpu_count == 0:
            return []
        devices = {device.uuid: device for device in self.inventory.capacity.gpus}
        active_by_gpu: dict[str, list[LocalReservation]] = {}
        for reservation in self._reservations.values():
            for uuid in reservation.assigned.gpu_uuids:
                active_by_gpu.setdefault(uuid, []).append(reservation)
        now = time.monotonic()
        candidates: list[tuple[int, int, int, str]] = []
        for status in snapshot.gpus:
            device = devices.get(status.uuid)
            if device is None or not status.available:
                continue
            if status.free_memory_mib < resources.gpu_memory_min_mib:
                continue
            if status.utilization_percent > resources.gpu_max_utilization_percent:
                continue
            if resources.gpu_models and device.model not in resources.gpu_models:
                continue
            active = active_by_gpu.get(status.uuid, [])
            if self.max_tasks_per_gpu and len(active) >= self.max_tasks_per_gpu:
                continue
            reserved_memory_mib = sum(item.gpu_memory_mib for item in active)
            if (
                status.free_memory_mib - reserved_memory_mib
                < resources.gpu_memory_min_mib
            ):
                continue
            if resources.gpu_exclusive and (active or status.compute_processes > 0):
                continue
            if any(item.gpu_exclusive for item in active):
                continue
            # A freshly assigned GPU is de-prioritized for a short cooldown so
            # consecutive attempts spread across devices while each task is
            # still starting up. The cooldown is a soft preference: when every
            # eligible GPU is cooling down, the least-loaded one still wins.
            cooling_down = (
                now - self._last_assignment.get(status.uuid, 0.0)
                < self.gpu_assign_cooldown_seconds
            )
            candidates.append(
                (
                    int(cooling_down),
                    len(active),
                    device.total_memory_mib,
                    status.uuid,
                )
            )
        candidates.sort()
        if len(candidates) < resources.gpu_count:
            return None
        selected = [uuid for *_keys, uuid in candidates[: resources.gpu_count]]
        for uuid in selected:
            self._last_assignment[uuid] = now
        return selected


def _select_devices(devices: list[GPUDevice], selectors: list[str]) -> list[GPUDevice]:
    if not selectors or selectors == ["all"]:
        return devices
    if "all" in selectors:
        raise InventoryError("GPU selector 'all' cannot be combined with other selectors")
    by_index = {str(device.index): device for device in devices}
    by_uuid = {device.uuid: device for device in devices}
    selected: list[GPUDevice] = []
    seen: set[str] = set()
    for selector in selectors:
        device = by_index.get(selector) or by_uuid.get(selector)
        if device is None:
            raise InventoryError(f"GPU selector does not exist: {selector}")
        if device.uuid in seen:
            raise InventoryError(f"GPU selected more than once: {selector}")
        selected.append(device)
        seen.add(device.uuid)
    return selected


def _text(value: str | bytes) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else value
