export type TaskState =
  | 'QUEUED'
  | 'RUNNING'
  | 'RETRY_WAIT'
  | 'CANCELLING'
  | 'SUCCEEDED'
  | 'FAILED'
  | 'CANCELLED'

export interface AssignedResources {
  cpu_cores: number
  ram_mib: number
  gpu_uuids: string[]
}

export interface Attempt {
  attempt_id: string
  attempt_no: number
  task_id: string
  state: string
  worker_id: string
  assigned_resources: AssignedResources
  resolved_cwd: string
  stdout_path: string
  stderr_path: string
  agent_log_path: string
  output_dir: string
  pid: number | null
  started_at: string | null
  finished_at: string | null
  exit_code: number | null
  failure_reason: string | null
  error_message: string
  claimed_at: string
  last_heartbeat_at: string
}

export interface TaskSummary {
  task_id: string
  name: string
  project: string
  queue: string
  priority: number
  state: TaskState
  attempt_count: number
  current_attempt_id: string | null
  winning_attempt_id: string | null
  created_at: string
  updated_at: string
  last_failure_reason: string | null
  last_error: string
}

export interface TaskSpec {
  schema_version: 'distributedworker.task/v1'
  name: string
  project: string
  queue: string
  priority: number
  labels: Record<string, string>
  execution: {
    argv: string[]
    cwd: string
    env: Record<string, string>
    timeout_seconds: number
    terminate_grace_seconds: number
  }
  resources: {
    gpu_count: 0 | 1
    gpu_memory_min_mib: number
    gpu_exclusive: boolean
    gpu_models: string[]
    gpu_max_utilization_percent: number
    cpu_cores: number
    ram_mib: number
    required_worker_labels: Record<string, string>
    forbidden_worker_ids: string[]
  }
  retry: {
    max_attempts: number
    initial_delay_seconds: number
    backoff_multiplier: number
    max_delay_seconds: number
    retry_on: string[]
    prefer_different_worker_on: string[]
  }
  result: {
    path: string
    format: 'none'
    required: false
    checks: { equals: Record<string, unknown>; nonempty: string[] }
  }
}

export interface TaskDetail {
  task_id: string
  name: string
  project: string
  queue: string
  priority: number
  state: TaskState
  spec: TaskSpec
  state_record: {
    attempt_count: number
    execution_count: number
    created_at: string
    updated_at: string
    last_failure_reason: string | null
    last_error: string
    [key: string]: unknown
  }
  current_attempt: Attempt | null
  attempts: Attempt[]
}

export interface GPUDevice {
  index: number
  uuid: string
  model: string
  total_memory_mib: number
}

export interface GPUStatus {
  index: number
  uuid: string
  free_memory_mib: number
  utilization_percent: number
  compute_processes: number
  available: boolean
}

export interface WorkerActiveTask {
  task_id: string
  task_name: string
  project: string
  state: TaskState
  attempt_id: string
  attempt_no: number | null
  started_at: string | null
  assigned_resources: AssignedResources
}

export type WorkerDesiredState = 'RUN' | 'DRAIN' | 'STOP'

export interface WorkerControl {
  desired_state: WorkerDesiredState
  generation: number
  requested_at: string
  requested_by: string
  reason: string
}

export interface Worker {
  worker_id: string
  status: string
  registration: {
    hostname: string
    agent_version: string
    labels: Record<string, string>
    capacity: { cpu_cores: number; ram_mib: number; gpus: GPUDevice[] }
    registered_at: string
  }
  heartbeat: {
    snapshot: { cpu_available: number; ram_available_mib: number; gpus: GPUStatus[] }
    active_attempt_ids: string[]
    heartbeat_at: string
  } | null
  active_tasks: WorkerActiveTask[]
  control: WorkerControl | null
}

export interface LogPage {
  attempt_id: string | null
  stream: 'stdout' | 'stderr' | 'agent'
  data: string
  next_cursor: number
  path?: string
}

export interface ReadyState {
  status: string
  version: string
  queue_root: string
  queue_schema: string
}

export interface ApiErrorBody {
  error?: { code?: string; message?: string; request_id?: string }
  detail?: string | Array<{ msg?: string; loc?: Array<string | number> }>
}
