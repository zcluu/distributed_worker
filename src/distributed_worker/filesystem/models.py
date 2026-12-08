from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from distributed_worker.domain.resources import (
    AssignedResources,
    ResourceCapacity,
    ResourceSnapshot,
)
from distributed_worker.domain.states import AttemptState, FailureReason, TaskState
from distributed_worker.domain.task_spec import TaskSpec


class FilesystemModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TaskStateRecord(FilesystemModel):
    schema_version: Literal["distributedworker.state/v1"] = "distributedworker.state/v1"
    task_id: str
    state: TaskState = TaskState.QUEUED
    attempt_count: int = Field(default=0, ge=0)
    execution_count: int = Field(default=0, ge=0)
    current_attempt_id: str | None = None
    winning_attempt_id: str | None = None
    next_eligible_epoch: float = Field(default=0, ge=0)
    cancel_reason: str = ""
    avoid_worker_id: str | None = None
    avoid_worker_until_epoch: float = Field(default=0, ge=0)
    last_failure_reason: FailureReason | None = None
    last_error: str = ""
    created_at: str
    created_epoch: float
    updated_at: str
    updated_epoch: float


class AttemptRecord(FilesystemModel):
    schema_version: Literal["distributedworker.attempt/v1"] = "distributedworker.attempt/v1"
    attempt_id: str
    attempt_no: int = Field(ge=1)
    task_id: str
    state: AttemptState
    worker_id: str
    worker_session_token: str
    claim_token_hash: str
    assigned_resources: AssignedResources
    resolved_cwd: str
    attempt_dir: str
    stdout_path: str
    stderr_path: str
    agent_log_path: str
    output_dir: str
    pid: int | None = None
    process_create_time: float | None = None
    started_at: str | None = None
    finished_at: str | None = None
    exit_code: int | None = None
    failure_reason: FailureReason | None = None
    error_message: str = ""
    result_manifest: dict[str, Any] = Field(default_factory=dict)
    claimed_at: str
    claimed_epoch: float
    last_heartbeat_at: str
    last_heartbeat_epoch: float


class ClaimOwner(FilesystemModel):
    schema_version: Literal["distributedworker.claim/v1"] = "distributedworker.claim/v1"
    task_id: str
    attempt_id: str
    attempt_no: int
    worker_id: str
    worker_session_token: str
    claim_token: str
    assigned_resources: AssignedResources
    claimed_at: str
    claimed_epoch: float
    heartbeat_at: str
    heartbeat_epoch: float
    recovery_timeout_seconds: float = Field(default=90, ge=1)


class ClaimGrant(FilesystemModel):
    task: TaskSpec
    state: TaskStateRecord
    attempt: AttemptRecord
    claim_token: str


class ProcessStatus(FilesystemModel):
    schema_version: Literal["distributedworker.process-status/v1"] = (
        "distributedworker.process-status/v1"
    )
    task_id: str
    attempt_id: str
    attempt_no: int = Field(ge=1)
    claim_token_hash: str
    command_started: bool
    exit_code: int
    launch_error: str = ""
    supervision_lost: bool = False
    finished_epoch: float


class WorkerRegistration(FilesystemModel):
    schema_version: Literal["distributedworker.worker/v1"] = "distributedworker.worker/v1"
    worker_id: str
    hostname: str
    agent_version: str
    pid: int = Field(ge=1)
    process_create_time: float
    labels: dict[str, str] = Field(default_factory=dict)
    capacity: ResourceCapacity
    registered_at: str
    registered_epoch: float


class WorkerSession(FilesystemModel):
    schema_version: Literal["distributedworker.worker-session/v1"] = (
        "distributedworker.worker-session/v1"
    )
    worker_id: str
    session_token: str
    pid: int = Field(ge=1)
    process_create_time: float
    started_at: str
    started_epoch: float


class WorkerHeartbeat(FilesystemModel):
    schema_version: Literal["distributedworker.worker-heartbeat/v1"] = (
        "distributedworker.worker-heartbeat/v1"
    )
    worker_id: str
    session_token: str
    pid: int = Field(ge=1)
    snapshot: ResourceSnapshot
    active_attempt_ids: list[str] = Field(default_factory=list)
    status: Literal["ONLINE", "DRAINING", "OFFLINE"] = "ONLINE"
    heartbeat_at: str
    heartbeat_epoch: float


class WorkerControl(FilesystemModel):
    schema_version: Literal["distributedworker.worker-control/v1"] = (
        "distributedworker.worker-control/v1"
    )
    worker_id: str
    desired_state: Literal["RUN", "DRAIN", "STOP"] = "RUN"
    generation: int = Field(default=0, ge=0)
    reason: str = ""
    requested_by: str = ""
    requested_at: str = ""
    requested_epoch: float = Field(default=0, ge=0)
