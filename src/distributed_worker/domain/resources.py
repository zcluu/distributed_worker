from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class ResourceModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class GPUDevice(ResourceModel):
    index: int = Field(ge=0)
    uuid: str = Field(min_length=1)
    model: str = Field(min_length=1)
    total_memory_mib: int = Field(ge=0)
    compute_capability: str | None = None


class GPUStatus(ResourceModel):
    index: int = Field(ge=0)
    uuid: str = Field(min_length=1)
    free_memory_mib: int = Field(ge=0)
    utilization_percent: int = Field(ge=0, le=100)
    compute_processes: int = Field(ge=0)
    available: bool = True


class ResourceCapacity(ResourceModel):
    cpu_cores: int = Field(ge=1)
    ram_mib: int = Field(ge=1)
    gpus: list[GPUDevice] = Field(default_factory=list)


class ResourceSnapshot(ResourceModel):
    cpu_available: int = Field(ge=0)
    ram_available_mib: int = Field(ge=0)
    gpus: list[GPUStatus] = Field(default_factory=list)


class AssignedResources(ResourceModel):
    cpu_cores: int = Field(ge=1)
    ram_mib: int = Field(ge=1)
    gpu_uuids: list[str] = Field(default_factory=list)
