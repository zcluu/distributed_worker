from __future__ import annotations

import hashlib
import json
import re
from pathlib import PurePath
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from distributed_worker.domain.states import FailureReason

SCHEMA_VERSION = "distributedworker.task/v1"
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")
ALLOWED_PLACEHOLDERS = frozenset(
    {"task_id", "attempt_id", "attempt_no", "attempt_dir", "output_dir", "gpu_ids"}
)


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ExecutionSpec(StrictModel):
    argv: list[str] = Field(min_length=1, max_length=4096)
    cwd: str
    env: dict[str, str] = Field(default_factory=dict)
    timeout_seconds: float = Field(default=0, ge=0)
    terminate_grace_seconds: float = Field(default=30, ge=0, le=3600)

    @field_validator("argv")
    @classmethod
    def validate_argv(cls, value: list[str]) -> list[str]:
        if not value[0]:
            raise ValueError("argv[0] must be a non-empty executable")
        if any("\x00" in item for item in value):
            raise ValueError("argv entries cannot contain NUL")
        return value

    @field_validator("cwd")
    @classmethod
    def validate_cwd(cls, value: str) -> str:
        if not value or "\x00" in value:
            raise ValueError("cwd must be non-empty and cannot contain NUL")
        if not PurePath(value).is_absolute():
            raise ValueError("cwd must be an absolute path visible on every worker")
        return value

    @field_validator("env")
    @classmethod
    def validate_environment(cls, value: dict[str, str]) -> dict[str, str]:
        for name, item in value.items():
            if not _ENV_NAME.fullmatch(name):
                raise ValueError(f"invalid environment variable name: {name}")
            if "\x00" in item:
                raise ValueError(f"environment variable {name} contains NUL")
        return value


class ResourceSpec(StrictModel):
    gpu_count: int = Field(default=0, ge=0, le=1)
    gpu_memory_min_mib: int = Field(default=0, ge=0)
    gpu_exclusive: bool = True
    gpu_models: list[str] = Field(default_factory=list)
    gpu_max_utilization_percent: int = Field(default=20, ge=0, le=100)
    cpu_cores: int = Field(default=1, ge=1)
    ram_mib: int = Field(default=1024, ge=1)
    required_worker_labels: dict[str, str] = Field(default_factory=dict)
    forbidden_worker_ids: list[str] = Field(default_factory=list)

    @field_validator("required_worker_labels")
    @classmethod
    def validate_required_worker_labels(cls, value: dict[str, str]) -> dict[str, str]:
        return validate_labels(value, owner="resource requirement")

    @model_validator(mode="after")
    def validate_gpu_fields(self) -> Self:
        if self.gpu_count == 0 and (self.gpu_memory_min_mib or self.gpu_models):
            raise ValueError("GPU memory/model constraints require gpu_count > 0")
        return self


class RetrySpec(StrictModel):
    max_attempts: int = Field(default=2, ge=1, le=100)
    initial_delay_seconds: float = Field(default=30, ge=0)
    backoff_multiplier: float = Field(default=2, ge=1, le=100)
    max_delay_seconds: float = Field(default=900, ge=0)
    retry_on: list[FailureReason] = Field(
        default_factory=lambda: [
            FailureReason.NONZERO_EXIT,
            FailureReason.OOM,
            FailureReason.WORKER_LOST,
            FailureReason.TIMEOUT,
            FailureReason.AGENT_SHUTDOWN,
        ]
    )
    prefer_different_worker_on: list[FailureReason] = Field(
        default_factory=lambda: [FailureReason.OOM, FailureReason.WORKER_LOST]
    )

    @model_validator(mode="after")
    def validate_delays(self) -> Self:
        if self.max_delay_seconds < self.initial_delay_seconds:
            raise ValueError("max_delay_seconds must be >= initial_delay_seconds")
        return self


class ResultChecks(StrictModel):
    equals: dict[str, Any] = Field(default_factory=dict)
    nonempty: list[str] = Field(default_factory=list)


class ResultSpec(StrictModel):
    path: str = "{output_dir}/result.json"
    format: Literal["json", "file", "none"] = "none"
    required: bool = False
    checks: ResultChecks = Field(default_factory=ResultChecks)

    @field_validator("path")
    @classmethod
    def validate_path(cls, value: str) -> str:
        if not value or "\x00" in value:
            raise ValueError("result path must be non-empty and cannot contain NUL")
        _validate_placeholders([value])
        placeholders = set(_PLACEHOLDER.findall(value))
        if "attempt_dir" in placeholders:
            raise ValueError("result path must stay inside the attempt output directory")
        relative = value
        if value == "{output_dir}":
            relative = "."
        elif value.startswith("{output_dir}/"):
            relative = value.removeprefix("{output_dir}/")
        elif "output_dir" in placeholders:
            raise ValueError("result path must stay inside the attempt output directory")
        path = PurePath(relative)
        if path.is_absolute() or ".." in path.parts:
            raise ValueError("result path must stay inside the attempt output directory")
        return value

    @model_validator(mode="after")
    def validate_none_contract(self) -> Self:
        if self.format == "none" and self.required:
            raise ValueError("a result with format=none cannot be required")
        if (self.checks.equals or self.checks.nonempty) and self.format != "json":
            raise ValueError("result checks require JSON result format")
        return self


class TaskSpec(StrictModel):
    schema_version: Literal["distributedworker.task/v1"] = "distributedworker.task/v1"
    name: str = Field(min_length=1, max_length=256)
    project: str = "default"
    queue: str = "default"
    priority: int = Field(default=0, ge=-1_000_000, le=1_000_000)
    labels: dict[str, str] = Field(default_factory=dict)
    execution: ExecutionSpec
    resources: ResourceSpec = Field(default_factory=ResourceSpec)
    retry: RetrySpec = Field(default_factory=RetrySpec)
    result: ResultSpec = Field(default_factory=ResultSpec)

    @field_validator("project", "queue")
    @classmethod
    def validate_identifier(cls, value: str) -> str:
        if not _IDENTIFIER.fullmatch(value):
            raise ValueError("project and queue must be portable identifiers")
        return value

    @field_validator("labels")
    @classmethod
    def validate_labels(cls, value: dict[str, str]) -> dict[str, str]:
        return validate_labels(value, owner="task")

    def digest(self) -> str:
        canonical = json.dumps(
            self.model_dump(mode="json"),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return f"sha256:{hashlib.sha256(canonical).hexdigest()}"


def render_value(
    value: str,
    replacements: dict[str, str],
    *,
    strict: bool = True,
) -> str:
    unknown = set(_PLACEHOLDER.findall(value)).difference(replacements)
    if strict and unknown:
        raise ValueError(f"no values supplied for placeholders: {sorted(unknown)}")
    return _PLACEHOLDER.sub(
        lambda match: replacements.get(match.group(1), match.group(0)),
        value,
    )


def _validate_placeholders(values: Any) -> None:
    for value in values:
        unknown = set(_PLACEHOLDER.findall(value)).difference(ALLOWED_PLACEHOLDERS)
        if unknown:
            raise ValueError(f"unsupported placeholders: {sorted(unknown)}")


def validate_labels(value: dict[str, str], *, owner: str) -> dict[str, str]:
    if len(value) > 128:
        raise ValueError(f"a {owner} can have at most 128 labels")
    for key, item in value.items():
        if not _IDENTIFIER.fullmatch(key) or len(item) > 512:
            raise ValueError(f"invalid label: {key}")
    return value
