from __future__ import annotations

import json
import os
import tomllib
from pathlib import Path
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from distributed_worker.domain.task_spec import validate_labels
from distributed_worker.errors import DistributedWorkerError
from distributed_worker.filesystem.atomic import atomic_write_text


class ConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class AgentConfigFile(ConfigModel):
    gpu_selectors: list[str] = Field(default_factory=lambda: ["all"])
    max_concurrent_tasks: int | None = Field(default=None, ge=1, le=256)
    max_tasks_per_gpu: int | None = Field(default=None, ge=0, le=256)
    gpu_assign_cooldown_seconds: float = Field(default=5.0, ge=0, le=300)
    accepted_queues: list[str] = Field(default_factory=lambda: ["default"])
    labels: dict[str, str] = Field(default_factory=dict)

    @field_validator("labels")
    @classmethod
    def validate_worker_labels(cls, value: dict[str, str]) -> dict[str, str]:
        return validate_labels(value, owner="Worker")


class UserConfig(ConfigModel):
    root: Path | None = None
    agent: AgentConfigFile = Field(default_factory=AgentConfigFile)


class AgentSettings(ConfigModel):
    root: Path
    worker_id: str
    gpu_selectors: list[str] = Field(default_factory=lambda: ["all"])
    max_concurrent_tasks: int | None = Field(default=None, ge=1, le=256)
    max_tasks_per_gpu: int | None = Field(default=None, ge=0, le=256)
    gpu_assign_cooldown_seconds: float = Field(default=5.0, ge=0, le=300)
    accepted_queues: list[str] = Field(default_factory=lambda: ["default"])
    labels: dict[str, str] = Field(default_factory=dict)
    poll_interval_seconds: float = Field(default=1, gt=0, le=60)
    heartbeat_interval_seconds: float = Field(default=10, gt=0, le=60)
    claim_stale_seconds: float = Field(default=90, ge=3, le=86_400)
    worker_stale_seconds: float = Field(default=45, ge=3, le=86_400)
    max_clock_skew_seconds: float = Field(default=5, ge=0, le=300)
    shutdown_grace_seconds: float = Field(default=30, ge=0, le=3600)
    wrapper_watchdog_seconds: float = Field(default=45, ge=0.1, le=3600)
    orphan_terminate_grace_seconds: float = Field(default=5, ge=0, le=300)

    @field_validator("labels")
    @classmethod
    def validate_worker_labels(cls, value: dict[str, str]) -> dict[str, str]:
        return validate_labels(value, owner="Worker")

    @model_validator(mode="after")
    def validate_timing_relationships(self) -> Self:
        minimum_lease = self.heartbeat_interval_seconds * 3
        if self.claim_stale_seconds < minimum_lease:
            raise ValueError(
                "claim_stale_seconds must be at least three times "
                "heartbeat_interval_seconds"
            )
        if self.worker_stale_seconds < minimum_lease:
            raise ValueError(
                "worker_stale_seconds must be at least three times "
                "heartbeat_interval_seconds"
            )
        orphan_cleanup = (
            self.wrapper_watchdog_seconds
            + self.orphan_terminate_grace_seconds
            + 1.0
        )
        if self.claim_stale_seconds < orphan_cleanup:
            raise ValueError(
                "claim_stale_seconds must cover wrapper_watchdog_seconds, "
                "orphan_terminate_grace_seconds, and a 1 second recovery margin"
            )
        return self


def resolve_concurrency_limits(
    *,
    max_concurrent_tasks: int | None,
    max_tasks_per_gpu: int | None,
    gpu_count: int,
) -> tuple[int, int]:
    """Resolve total and per-GPU concurrency from the two optional limits.

    - both omitted: one task per GPU (one total when no GPU is visible)
    - only ``max_concurrent_tasks``: that total, with no per-GPU cap
    - only ``max_tasks_per_gpu``: total is cap x GPU count
    - both: both constraints apply (intersection)
    """
    gpus = max(0, gpu_count)
    if max_concurrent_tasks is not None:
        per_gpu = 0 if max_tasks_per_gpu is None else max_tasks_per_gpu
        return max_concurrent_tasks, per_gpu
    if max_tasks_per_gpu is not None:
        if gpus == 0:
            return 1, max_tasks_per_gpu
        if max_tasks_per_gpu == 0:
            return gpus, 0
        total = max_tasks_per_gpu * gpus
        if total > 256:
            raise ValueError(
                "max_tasks_per_gpu times visible GPU count exceeds 256; "
                "set --max-tasks explicitly"
            )
        return total, max_tasks_per_gpu
    return max(1, gpus), 1



class APISettings(ConfigModel):
    root: Path
    host: str = "127.0.0.1"
    port: int = Field(default=8765, ge=1, le=65535)
    token: str | None = None


def default_config_path() -> Path:
    config_home = Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config"))
    return config_home / "distributedworker" / "config.toml"


def load_user_config(path: Path | None = None) -> UserConfig:
    config_path = path or default_config_path()
    if not config_path.exists():
        return UserConfig()
    try:
        with config_path.open("rb") as source:
            payload = tomllib.load(source)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise DistributedWorkerError(
            "CONFIG_INVALID", f"cannot read configuration {config_path}: {exc}"
        ) from exc
    return UserConfig.model_validate(payload)


def resolve_root(value: str | Path | None, *, config_path: Path | None = None) -> Path:
    candidate: str | Path | None = value or os.environ.get("DW_ROOT")
    if candidate is None:
        candidate = load_user_config(config_path).root
    if candidate is None:
        raise DistributedWorkerError(
            "ROOT_REQUIRED",
            "set DW_ROOT, pass --root, or configure ~/.config/distributedworker/config.toml",
        )
    return Path(candidate).expanduser().resolve()


def save_root_config(
    root: Path,
    *,
    path: Path | None = None,
    overwrite: bool = False,
) -> Path:
    config_path = (path or default_config_path()).expanduser().resolve()
    if config_path.exists() and not overwrite:
        raise DistributedWorkerError(
            "CONFIG_EXISTS",
            f"configuration already exists: {config_path}; use --force to replace it",
        )
    encoded_root = json.dumps(str(root.expanduser().resolve()), ensure_ascii=False)
    atomic_write_text(
        config_path,
        f"root = {encoded_root}\n",
        mode=0o600,
    )
    return config_path
