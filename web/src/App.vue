<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import {
  CirclePlus,
  Key,
  Monitor,
  Remove,
  Refresh,
  RefreshRight,
  Search,
  SwitchButton,
  Tickets,
  VideoPause,
  VideoPlay,
} from '@element-plus/icons-vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { parseArgsStringToArgv } from 'string-argv'
import { api, ApiError } from './api'
import type {
  Attempt,
  LogPage,
  TaskDetail,
  TaskSpec,
  TaskState,
  TaskSummary,
  Worker,
  WorkerDesiredState,
} from './types'

type ConsoleView = 'tasks' | 'workers'
type LogStream = 'stdout' | 'stderr' | 'agent'

const TERMINAL_STATES = new Set<TaskState>(['SUCCEEDED', 'FAILED', 'CANCELLED'])
const CANCEL_STATES = new Set<TaskState>(['QUEUED', 'RUNNING', 'RETRY_WAIT', 'CANCELLING'])
const RETRY_STATES = new Set<TaskState>(['FAILED', 'CANCELLED'])
const STATE_OPTIONS: Array<{ value: TaskState | ''; label: string }> = [
  { value: '', label: 'All states' },
  { value: 'QUEUED', label: 'Queued' },
  { value: 'RUNNING', label: 'Running' },
  { value: 'RETRY_WAIT', label: 'Retry wait' },
  { value: 'CANCELLING', label: 'Cancelling' },
  { value: 'SUCCEEDED', label: 'Succeeded' },
  { value: 'FAILED', label: 'Failed' },
  { value: 'CANCELLED', label: 'Cancelled' },
]

const view = ref<ConsoleView>('tasks')
const tasks = ref<TaskSummary[]>([])
const workers = ref<Worker[]>([])
const selectedTask = ref<TaskDetail | null>(null)
const selectedAttemptId = ref('')
const logStream = ref<LogStream>('stdout')
const logPage = ref<LogPage | null>(null)
const loading = ref(false)
const detailLoading = ref(false)
const logLoading = ref(false)
const submitting = ref(false)
const serviceReady = ref(false)
const serviceVersion = ref('')
const queueRoot = ref('')
const refreshedAt = ref<Date | null>(null)
const autoRefresh = ref(true)
const refreshSeconds = ref(5)
const compactWorkers = ref(false)
const submitVisible = ref(false)
const tokenVisible = ref(false)
const detailVisible = ref(false)
const tokenDraft = ref(api.getToken())
const filters = reactive({ project: '', state: '' })
const workerControlPending = reactive<Record<string, boolean>>({})
let refreshTimer: number | undefined
let logRequestSequence = 0

const submitForm = reactive({
  name: '',
  project: 'default',
  queue: 'default',
  cwd: '',
  command: '',
  env: '',
  gpu: 1 as 0 | 1,
  gpuMemoryGib: 0,
  gpuModel: '',
  cpu: 1,
  ramGib: 4,
  priority: 0,
  timeoutMinutes: 0,
  maxAttempts: 2,
})

const taskCounts = computed(() => {
  const counts: Record<string, number> = { total: tasks.value.length, active: 0, queued: 0, failed: 0 }
  for (const task of tasks.value) {
    if (!TERMINAL_STATES.has(task.state)) counts.active += 1
    if (task.state === 'QUEUED' || task.state === 'RETRY_WAIT') counts.queued += 1
    if (task.state === 'FAILED') counts.failed += 1
  }
  return counts
})

const workerCounts = computed(() => ({
  total: workers.value.length,
  online: workers.value.filter((item) => ['ONLINE', 'DRAINING'].includes(item.status)).length,
  active: workers.value.reduce((total, item) => total + item.active_tasks.length, 0),
  gpus: workers.value.reduce(
    (total, item) => total + (item.registration.capacity.gpus.length ?? 0),
    0,
  ),
}))

const selectedAttempt = computed<Attempt | null>(() => {
  const attempts = selectedTask.value?.attempts ?? []
  return attempts.find((item) => item.attempt_id === selectedAttemptId.value) ?? attempts.at(-1) ?? null
})

function normalizeError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 401) tokenVisible.value = true
    return error.code ? `${error.code}: ${error.message}` : error.message
  }
  return error instanceof Error ? error.message : String(error)
}

async function loadHealth(): Promise<void> {
  try {
    const ready = await api.getReady()
    serviceReady.value = ready.status === 'ready'
    serviceVersion.value = ready.version
    queueRoot.value = ready.queue_root
  } catch {
    serviceReady.value = false
  }
}

async function loadConsole(showError = true): Promise<void> {
  if (loading.value) return
  loading.value = true
  try {
    const [taskResult, workerResult] = await Promise.all([
      api.listTasks({ project: filters.project, state: filters.state, limit: 500 }),
      api.listWorkers(),
    ])
    tasks.value = taskResult.items
    workers.value = workerResult.items
    refreshedAt.value = new Date()
    if (selectedTask.value && detailVisible.value) await refreshTaskDetail(false)
  } catch (error) {
    if (showError) ElMessage.error(normalizeError(error))
  } finally {
    loading.value = false
  }
}

async function refreshTaskDetail(showError = true): Promise<void> {
  if (!selectedTask.value || detailLoading.value) return
  detailLoading.value = true
  try {
    const task = await api.getTask(selectedTask.value.task_id)
    selectedTask.value = task
    if (!task.attempts.some((item) => item.attempt_id === selectedAttemptId.value)) {
      selectedAttemptId.value = task.current_attempt?.attempt_id ?? task.attempts.at(-1)?.attempt_id ?? ''
    }
    await loadLog(false)
  } catch (error) {
    if (showError) ElMessage.error(normalizeError(error))
  } finally {
    detailLoading.value = false
  }
}

async function openTask(task: Pick<TaskSummary, 'task_id'>): Promise<void> {
  detailVisible.value = true
  detailLoading.value = true
  logPage.value = null
  try {
    const detail = await api.getTask(task.task_id)
    selectedTask.value = detail
    selectedAttemptId.value = detail.current_attempt?.attempt_id ?? detail.attempts.at(-1)?.attempt_id ?? ''
    await loadLog(false)
  } catch (error) {
    ElMessage.error(normalizeError(error))
    detailVisible.value = false
  } finally {
    detailLoading.value = false
  }
}

async function loadLog(showError = true): Promise<void> {
  if (!selectedTask.value) return
  const requestSequence = ++logRequestSequence
  const taskId = selectedTask.value.task_id
  const attemptId = selectedAttemptId.value || undefined
  const stream = logStream.value
  logLoading.value = true
  try {
    const page = await api.readLog(taskId, {
      attempt_id: attemptId,
      stream,
      after: 0,
      limit_bytes: 1_048_576,
    })
    if (requestSequence === logRequestSequence) logPage.value = page
  } catch (error) {
    if (showError && requestSequence === logRequestSequence) {
      ElMessage.error(normalizeError(error))
    }
  } finally {
    if (requestSequence === logRequestSequence) logLoading.value = false
  }
}

async function cancelTask(task: TaskSummary | TaskDetail): Promise<void> {
  try {
    await ElMessageBox.confirm(
      `Cancel ${task.name}? The running process will receive a termination signal.`,
      'Cancel task',
      { confirmButtonText: 'Cancel task', cancelButtonText: 'Keep running', type: 'warning' },
    )
    const result = await api.cancelTask(task.task_id)
    if (selectedTask.value?.task_id === result.task_id) selectedTask.value = result
    ElMessage.success('Cancellation requested')
    await loadConsole(false)
  } catch (error) {
    if (error !== 'cancel' && error !== 'close') ElMessage.error(normalizeError(error))
  }
}

async function retryTask(task: TaskSummary | TaskDetail): Promise<void> {
  try {
    const result = await api.retryTask(task.task_id)
    if (selectedTask.value?.task_id === result.task_id) selectedTask.value = result
    ElMessage.success('Task queued for retry')
    await loadConsole(false)
  } catch (error) {
    ElMessage.error(normalizeError(error))
  }
}

function desiredWorkerState(worker: Worker): WorkerDesiredState {
  return worker.control?.desired_state ?? 'RUN'
}

async function controlWorker(worker: Worker, desiredState: WorkerDesiredState): Promise<void> {
  if (workerControlPending[worker.worker_id] || desiredWorkerState(worker) === desiredState) return
  try {
    if (desiredState === 'DRAIN') {
      await ElMessageBox.confirm(
        `Drain ${worker.worker_id}? It will stop claiming new tasks while current attempts continue.`,
        'Drain worker',
        { confirmButtonText: 'Drain worker', cancelButtonText: 'Keep running', type: 'warning' },
      )
    } else if (desiredState === 'STOP') {
      await ElMessageBox.confirm(
        `Stop ${worker.worker_id}? Active attempts will follow the Agent shutdown and retry policy.`,
        'Stop worker',
        { confirmButtonText: 'Stop worker', cancelButtonText: 'Keep running', type: 'warning' },
      )
    }

    workerControlPending[worker.worker_id] = true
    const reason = `${stateLabel(desiredState)} requested from web console`
    const result = await api.controlWorker(worker.worker_id, desiredState, reason)
    const index = workers.value.findIndex((item) => item.worker_id === result.worker_id)
    if (index >= 0) workers.value.splice(index, 1, result)
    ElMessage.success(`Worker ${worker.worker_id}: ${stateLabel(desiredState)}`)
  } catch (error) {
    if (error !== 'cancel' && error !== 'close') ElMessage.error(normalizeError(error))
  } finally {
    delete workerControlPending[worker.worker_id]
  }
}

function parseEnvironment(value: string): Record<string, string> {
  const environment: Record<string, string> = {}
  for (const [index, line] of value.split('\n').entries()) {
    const normalized = line.trim()
    if (!normalized || normalized.startsWith('#')) continue
    const separator = normalized.indexOf('=')
    if (separator < 1) throw new Error(`Environment line ${index + 1} must use KEY=VALUE`)
    environment[normalized.slice(0, separator).trim()] = normalized.slice(separator + 1)
  }
  return environment
}

function createTaskSpec(): TaskSpec {
  const argv = parseArgsStringToArgv(submitForm.command)
  if (!submitForm.name.trim()) throw new Error('Task name is required')
  if (!submitForm.cwd.startsWith('/')) throw new Error('Working directory must be an absolute path')
  if (!argv.length) throw new Error('Command is required')
  return {
    schema_version: 'distributedworker.task/v1',
    name: submitForm.name.trim(),
    project: submitForm.project.trim() || 'default',
    queue: submitForm.queue.trim() || 'default',
    priority: submitForm.priority,
    labels: {},
    execution: {
      argv,
      cwd: submitForm.cwd.trim(),
      env: parseEnvironment(submitForm.env),
      timeout_seconds: submitForm.timeoutMinutes * 60,
      terminate_grace_seconds: 30,
    },
    resources: {
      gpu_count: submitForm.gpu,
      gpu_memory_min_mib: submitForm.gpu === 1 ? Math.round(submitForm.gpuMemoryGib * 1024) : 0,
      gpu_exclusive: true,
      gpu_models:
        submitForm.gpu === 1 && submitForm.gpuModel.trim() ? [submitForm.gpuModel.trim()] : [],
      gpu_max_utilization_percent: 20,
      cpu_cores: submitForm.cpu,
      ram_mib: Math.round(submitForm.ramGib * 1024),
      required_worker_labels: {},
      forbidden_worker_ids: [],
    },
    retry: {
      max_attempts: submitForm.maxAttempts,
      initial_delay_seconds: 30,
      backoff_multiplier: 2,
      max_delay_seconds: 900,
      retry_on: ['NONZERO_EXIT', 'OOM', 'WORKER_LOST', 'TIMEOUT', 'AGENT_SHUTDOWN'],
      prefer_different_worker_on: ['OOM', 'WORKER_LOST'],
    },
    result: {
      path: '{output_dir}/result.json',
      format: 'none',
      required: false,
      checks: { equals: {}, nonempty: [] },
    },
  }
}

async function submitTask(): Promise<void> {
  submitting.value = true
  try {
    const result = await api.submitTask(createTaskSpec())
    submitVisible.value = false
    ElMessage.success(`Task ${result.task_id} submitted`)
    await loadConsole(false)
    await openTask(result)
  } catch (error) {
    ElMessage.error(normalizeError(error))
  } finally {
    submitting.value = false
  }
}

function saveToken(): void {
  api.setToken(tokenDraft.value)
  tokenVisible.value = false
  void loadConsole()
}

function formatDate(value: string | null | undefined): string {
  if (!value) return '—'
  const date = new Date(value)
  return Number.isNaN(date.valueOf()) ? value : date.toLocaleString([], { hour12: false })
}

function formatMemory(mib: number | null | undefined): string {
  if (mib === null || mib === undefined) return '—'
  return mib >= 1024 ? `${(mib / 1024).toFixed(mib % 1024 ? 1 : 0)} GiB` : `${mib} MiB`
}

function stateTagType(state: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (state === 'SUCCEEDED' || state === 'ONLINE' || state === 'RUN') return 'success'
  if (state === 'FAILED' || state === 'LOST' || state === 'OFFLINE' || state === 'STOP') return 'danger'
  if (state === 'RUNNING' || state === 'CLAIMED') return 'primary'
  if (state === 'QUEUED' || state === 'RETRY_WAIT' || state === 'CANCELLING' || state === 'DRAIN' || state === 'DRAINING') return 'warning'
  return 'info'
}

function stateLabel(state: string): string {
  return state.replaceAll('_', ' ').toLowerCase().replace(/^./, (value: string) => value.toUpperCase())
}

function resetTimer(): void {
  if (refreshTimer !== undefined) window.clearInterval(refreshTimer)
  refreshTimer = undefined
  if (autoRefresh.value) {
    refreshTimer = window.setInterval(() => void loadConsole(false), refreshSeconds.value * 1000)
  }
}

function updateCompactWorkers(): void {
  compactWorkers.value = window.innerWidth <= 560
}

watch([autoRefresh, refreshSeconds], resetTimer)
watch([selectedAttemptId, logStream], () => void loadLog())
watch(() => [filters.project, filters.state], () => void loadConsole(false))

onMounted(async () => {
  updateCompactWorkers()
  window.addEventListener('resize', updateCompactWorkers)
  await loadHealth()
  await loadConsole()
  resetTimer()
})

onBeforeUnmount(() => {
  window.removeEventListener('resize', updateCompactWorkers)
  if (refreshTimer !== undefined) window.clearInterval(refreshTimer)
})
</script>

<template>
  <div class="console-shell">
    <aside class="sidebar">
      <div class="brand" aria-label="DistributedWorker">
        <div class="brand-mark">DW</div>
        <div class="brand-copy">
          <strong>DistributedWorker</strong>
          <span>Operations console</span>
        </div>
      </div>

      <nav class="nav-list" aria-label="Console navigation">
        <button :class="{ active: view === 'tasks' }" type="button" @click="view = 'tasks'">
          <el-icon><Tickets /></el-icon><span>Tasks</span>
        </button>
        <button :class="{ active: view === 'workers' }" type="button" @click="view = 'workers'">
          <el-icon><Monitor /></el-icon><span>Workers</span>
        </button>
      </nav>

      <div class="service-block">
        <div class="service-line">
          <span :class="['status-dot', { ready: serviceReady }]" />
          <span>{{ serviceReady ? 'API connected' : 'API unavailable' }}</span>
        </div>
        <div class="service-meta">v{{ serviceVersion || '—' }}</div>
      </div>
    </aside>

    <main class="workspace">
      <header class="topbar">
        <div>
          <h1>{{ view === 'tasks' ? 'Tasks' : 'Workers' }}</h1>
          <p :title="queueRoot">{{ queueRoot || 'Shared queue unavailable' }}</p>
        </div>
        <div class="topbar-actions">
          <el-tooltip content="API token" placement="bottom">
            <el-button :icon="Key" circle aria-label="API token" @click="tokenVisible = true" />
          </el-tooltip>
          <el-tooltip content="Refresh now" placement="bottom">
            <el-button
              :icon="Refresh"
              circle
              aria-label="Refresh now"
              :loading="loading"
              @click="loadConsole()"
            />
          </el-tooltip>
          <el-button
            v-if="view === 'tasks'"
            type="primary"
            :icon="CirclePlus"
            aria-label="Submit task"
            @click="submitVisible = true"
          >
            Submit task
          </el-button>
        </div>
      </header>

      <section v-if="view === 'tasks'" class="view-content" aria-labelledby="task-list-title">
        <div class="metric-strip" aria-label="Task status summary">
          <div><span>Total</span><strong>{{ taskCounts.total }}</strong></div>
          <div><span>Active</span><strong>{{ taskCounts.active }}</strong></div>
          <div><span>Queued</span><strong>{{ taskCounts.queued }}</strong></div>
          <div><span>Failed</span><strong :class="{ danger: taskCounts.failed > 0 }">{{ taskCounts.failed }}</strong></div>
        </div>

        <div class="table-toolbar">
          <div class="table-title">
            <h2 id="task-list-title">Task queue</h2>
            <span>{{ refreshedAt ? `Updated ${formatDate(refreshedAt.toISOString())}` : 'Not updated' }}</span>
          </div>
          <div class="filters">
            <el-input v-model="filters.project" clearable placeholder="Project" :prefix-icon="Search" />
            <el-select v-model="filters.state" aria-label="Task state">
              <el-option v-for="option in STATE_OPTIONS" :key="option.value" :label="option.label" :value="option.value" />
            </el-select>
            <div class="auto-refresh">
              <el-switch v-model="autoRefresh" aria-label="Automatic refresh" />
              <span>Refresh</span>
              <el-select v-model="refreshSeconds" :disabled="!autoRefresh" aria-label="Refresh interval">
                <el-option :value="3" label="3 s" />
                <el-option :value="5" label="5 s" />
                <el-option :value="10" label="10 s" />
                <el-option :value="30" label="30 s" />
              </el-select>
            </div>
          </div>
        </div>

        <div class="data-surface">
          <el-table
            v-loading="loading"
            :data="tasks"
            row-key="task_id"
            empty-text="No tasks match the current filters"
            class="task-table"
            @row-click="openTask"
          >
            <el-table-column label="Task" min-width="245">
              <template #default="{ row }">
                <div class="primary-cell">
                  <strong>{{ row.name }}</strong>
                  <code>{{ row.task_id }}</code>
                </div>
              </template>
            </el-table-column>
            <el-table-column prop="project" label="Project" min-width="130" />
            <el-table-column label="State" width="126">
              <template #default="{ row }">
                <el-tag :type="stateTagType(row.state)" effect="plain" size="small">
                  {{ stateLabel(row.state) }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="Attempts" width="96" align="right">
              <template #default="{ row }">{{ row.attempt_count }}</template>
            </el-table-column>
            <el-table-column prop="queue" label="Queue" min-width="110" />
            <el-table-column label="Updated" min-width="178">
              <template #default="{ row }">{{ formatDate(row.updated_at) }}</template>
            </el-table-column>
            <el-table-column label="Actions" width="116" fixed="right" align="right">
              <template #default="{ row }">
                <el-tooltip v-if="CANCEL_STATES.has(row.state)" content="Cancel task">
                  <el-button
                    :icon="VideoPause"
                    circle
                    text
                    aria-label="Cancel task"
                    @click.stop="cancelTask(row)"
                  />
                </el-tooltip>
                <el-tooltip v-if="RETRY_STATES.has(row.state)" content="Retry task">
                  <el-button
                    :icon="RefreshRight"
                    circle
                    text
                    aria-label="Retry task"
                    @click.stop="retryTask(row)"
                  />
                </el-tooltip>
              </template>
            </el-table-column>
          </el-table>
        </div>
      </section>

      <section v-else class="view-content" aria-labelledby="worker-list-title">
        <div class="metric-strip" aria-label="Worker status summary">
          <div><span>Registered</span><strong>{{ workerCounts.total }}</strong></div>
          <div><span>Online</span><strong>{{ workerCounts.online }}</strong></div>
          <div><span>Active attempts</span><strong>{{ workerCounts.active }}</strong></div>
          <div><span>GPU capacity</span><strong>{{ workerCounts.gpus }}</strong></div>
        </div>

        <div class="table-toolbar">
          <div class="table-title">
            <h2 id="worker-list-title">Worker registry</h2>
            <span>Shared-filesystem heartbeat status</span>
          </div>
        </div>
        <div class="data-surface">
          <el-table v-loading="loading" :data="workers" row-key="worker_id" empty-text="No workers registered">
            <el-table-column type="expand">
              <template #default="{ row }">
                <div class="gpu-grid">
                  <div v-if="row.control" class="worker-control-detail">
                    <strong>Control generation {{ row.control.generation }}</strong>
                    <span>Requested by {{ row.control.requested_by || 'unknown' }} at {{ formatDate(row.control.requested_at) }}</span>
                    <span v-if="row.control.reason">{{ row.control.reason }}</span>
                  </div>
                  <div class="worker-detail-line">
                    <strong>State</strong>
                    <span>{{ stateLabel(row.status) }} / {{ stateLabel(desiredWorkerState(row)) }}</span>
                  </div>
                  <div class="worker-detail-line">
                    <strong>Resources</strong>
                    <span>
                      {{ row.heartbeat?.snapshot.cpu_available ?? '—' }} / {{ row.registration.capacity.cpu_cores }} CPU,
                      {{ formatMemory(row.heartbeat?.snapshot.ram_available_mib) }} RAM
                    </span>
                  </div>
                  <div class="worker-detail-line">
                    <strong>Current tasks</strong>
                    <div v-if="row.active_tasks.length" class="worker-task-list">
                      <button
                        v-for="task in row.active_tasks"
                        :key="task.attempt_id"
                        type="button"
                        :aria-label="`Open task ${task.task_name}`"
                        @click.stop="openTask(task)"
                      >
                        <strong>{{ task.task_name }}</strong>
                        <code>{{ task.task_id }}</code>
                      </button>
                    </div>
                    <span v-else>Idle</span>
                  </div>
                  <div class="worker-detail-line worker-mobile-controls">
                    <strong>Controls</strong>
                    <div class="worker-controls">
                      <el-button
                        size="small"
                        :icon="VideoPlay"
                        :loading="workerControlPending[row.worker_id]"
                        :disabled="desiredWorkerState(row) === 'RUN'"
                        :aria-label="`Resume worker ${row.worker_id} from details`"
                        @click.stop="controlWorker(row, 'RUN')"
                      >Resume</el-button>
                      <el-button
                        size="small"
                        :icon="Remove"
                        :loading="workerControlPending[row.worker_id]"
                        :disabled="desiredWorkerState(row) === 'DRAIN'"
                        :aria-label="`Drain worker ${row.worker_id} from details`"
                        @click.stop="controlWorker(row, 'DRAIN')"
                      >Drain</el-button>
                      <el-button
                        size="small"
                        type="danger"
                        plain
                        :icon="SwitchButton"
                        :loading="workerControlPending[row.worker_id]"
                        :disabled="desiredWorkerState(row) === 'STOP'"
                        :aria-label="`Stop worker ${row.worker_id} from details`"
                        @click.stop="controlWorker(row, 'STOP')"
                      >Stop</el-button>
                    </div>
                  </div>
                  <div v-for="gpu in row.registration.capacity.gpus" :key="gpu.uuid" class="gpu-row">
                    <div><strong>GPU {{ gpu.index }}</strong><span>{{ gpu.model }}</span></div>
                    <code>{{ gpu.uuid }}</code>
                    <div>
                      <span>Free {{ formatMemory(row.heartbeat?.snapshot.gpus.find((item: { uuid: string }) => item.uuid === gpu.uuid)?.free_memory_mib) }}</span>
                      <span>{{ row.heartbeat?.snapshot.gpus.find((item: { uuid: string }) => item.uuid === gpu.uuid)?.utilization_percent ?? '—' }}% util.</span>
                    </div>
                  </div>
                  <p v-if="row.registration.capacity.gpus.length === 0" class="empty-inline">CPU-only worker</p>
                </div>
              </template>
            </el-table-column>
            <el-table-column label="Worker" min-width="260">
              <template #default="{ row }">
                <div class="primary-cell"><strong>{{ row.worker_id }}</strong><span>{{ row.registration.hostname }}</span></div>
              </template>
            </el-table-column>
            <el-table-column v-if="!compactWorkers" label="State" width="110">
              <template #default="{ row }">
                <el-tag :type="stateTagType(row.status)" effect="plain" size="small">{{ stateLabel(row.status) }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column v-if="!compactWorkers" label="Desired" width="112">
              <template #default="{ row }">
                <div class="worker-desired-state">
                  <el-tag :type="stateTagType(desiredWorkerState(row))" effect="plain" size="small">
                    {{ stateLabel(desiredWorkerState(row)) }}
                  </el-tag>
                  <span>{{ row.control ? `Gen ${row.control.generation}` : 'Default' }}</span>
                </div>
              </template>
            </el-table-column>
            <el-table-column v-if="!compactWorkers" label="Available CPU" min-width="130">
              <template #default="{ row }">
                {{ row.heartbeat?.snapshot.cpu_available ?? '—' }} / {{ row.registration.capacity.cpu_cores }}
              </template>
            </el-table-column>
            <el-table-column v-if="!compactWorkers" label="Available RAM" min-width="140">
              <template #default="{ row }">{{ formatMemory(row.heartbeat?.snapshot.ram_available_mib) }}</template>
            </el-table-column>
            <el-table-column v-if="!compactWorkers" label="GPUs" width="82" align="right">
              <template #default="{ row }">{{ row.registration.capacity.gpus.length }}</template>
            </el-table-column>
            <el-table-column v-if="!compactWorkers" label="Current tasks" min-width="230">
              <template #default="{ row }">
                <div v-if="row.active_tasks.length" class="worker-task-list">
                  <button
                    v-for="task in row.active_tasks"
                    :key="task.attempt_id"
                    type="button"
                    :aria-label="`Open task ${task.task_name}`"
                    @click.stop="openTask(task)"
                  >
                    <strong>{{ task.task_name }}</strong>
                    <code>{{ task.task_id }}</code>
                  </button>
                </div>
                <span v-else class="empty-worker-tasks">Idle</span>
              </template>
            </el-table-column>
            <el-table-column v-if="!compactWorkers" label="Heartbeat" min-width="178">
              <template #default="{ row }">{{ formatDate(row.heartbeat?.heartbeat_at) }}</template>
            </el-table-column>
            <el-table-column v-if="!compactWorkers" label="Controls" width="260" align="right">
              <template #default="{ row }">
                <div class="worker-controls">
                  <el-button
                    size="small"
                    :icon="VideoPlay"
                    :loading="workerControlPending[row.worker_id]"
                    :disabled="desiredWorkerState(row) === 'RUN'"
                    :aria-label="`Resume worker ${row.worker_id}`"
                    @click.stop="controlWorker(row, 'RUN')"
                  >Resume</el-button>
                  <el-button
                    size="small"
                    :icon="Remove"
                    :loading="workerControlPending[row.worker_id]"
                    :disabled="desiredWorkerState(row) === 'DRAIN'"
                    :aria-label="`Drain worker ${row.worker_id}`"
                    @click.stop="controlWorker(row, 'DRAIN')"
                  >Drain</el-button>
                  <el-button
                    size="small"
                    type="danger"
                    plain
                    :icon="SwitchButton"
                    :loading="workerControlPending[row.worker_id]"
                    :disabled="desiredWorkerState(row) === 'STOP'"
                    :aria-label="`Stop worker ${row.worker_id}`"
                    @click.stop="controlWorker(row, 'STOP')"
                  >Stop</el-button>
                </div>
              </template>
            </el-table-column>
          </el-table>
        </div>
      </section>
    </main>

    <el-drawer v-model="detailVisible" size="min(880px, 100%)" destroy-on-close class="task-drawer">
      <template #header>
        <div v-if="selectedTask" class="drawer-heading">
          <div><h2>{{ selectedTask.name }}</h2><code>{{ selectedTask.task_id }}</code></div>
          <el-tag :type="stateTagType(selectedTask.state)" effect="plain">{{ stateLabel(selectedTask.state) }}</el-tag>
        </div>
      </template>
      <div v-if="selectedTask" v-loading="detailLoading" class="detail-content">
        <div class="detail-actions">
          <el-button
            v-if="CANCEL_STATES.has(selectedTask.state)"
            :icon="VideoPause"
            @click="cancelTask(selectedTask)"
          >Cancel</el-button>
          <el-button
            v-if="RETRY_STATES.has(selectedTask.state)"
            :icon="RefreshRight"
            @click="retryTask(selectedTask)"
          >Retry</el-button>
          <el-button :icon="Refresh" @click="refreshTaskDetail()">Refresh</el-button>
        </div>

        <el-descriptions :column="2" border class="task-descriptions">
          <el-descriptions-item label="Project">{{ selectedTask.project }}</el-descriptions-item>
          <el-descriptions-item label="Queue">{{ selectedTask.queue }}</el-descriptions-item>
          <el-descriptions-item label="Working directory" :span="2"><code>{{ selectedTask.spec.execution.cwd }}</code></el-descriptions-item>
          <el-descriptions-item label="Command" :span="2"><code>{{ selectedTask.spec.execution.argv.join(' ') }}</code></el-descriptions-item>
          <el-descriptions-item label="Resources">
            {{ selectedTask.spec.resources.cpu_cores }} CPU · {{ formatMemory(selectedTask.spec.resources.ram_mib) }} ·
            {{ selectedTask.spec.resources.gpu_count }} GPU
          </el-descriptions-item>
          <el-descriptions-item label="Attempts">
            {{ selectedTask.state_record.execution_count }} / {{ selectedTask.spec.retry.max_attempts }}
          </el-descriptions-item>
        </el-descriptions>

        <section class="detail-section">
          <div class="section-heading"><h3>Attempts</h3><span>{{ selectedTask.attempts.length }} recorded</span></div>
          <div class="attempt-list">
            <button
              v-for="attempt in selectedTask.attempts"
              :key="attempt.attempt_id"
              type="button"
              :class="{ selected: selectedAttemptId === attempt.attempt_id }"
              @click="selectedAttemptId = attempt.attempt_id"
            >
              <span class="attempt-index">#{{ attempt.attempt_no }}</span>
              <span class="attempt-summary">
                <strong>{{ attempt.worker_id }}</strong>
                <code>{{ attempt.attempt_id }}</code>
              </span>
              <el-tag :type="stateTagType(attempt.state)" effect="plain" size="small">{{ stateLabel(attempt.state) }}</el-tag>
              <span class="attempt-time">{{ formatDate(attempt.started_at || attempt.claimed_at) }}</span>
            </button>
            <p v-if="selectedTask.attempts.length === 0" class="empty-inline">No attempts have been claimed.</p>
          </div>
          <el-descriptions v-if="selectedAttempt" :column="2" border class="attempt-descriptions">
            <el-descriptions-item label="Worker">{{ selectedAttempt.worker_id }}</el-descriptions-item>
            <el-descriptions-item label="Exit code">{{ selectedAttempt.exit_code ?? '—' }}</el-descriptions-item>
            <el-descriptions-item label="Failure">
              {{ selectedAttempt.failure_reason ? stateLabel(selectedAttempt.failure_reason) : '—' }}
            </el-descriptions-item>
            <el-descriptions-item label="Assigned GPUs">
              {{ selectedAttempt.assigned_resources.gpu_uuids.join(', ') || 'CPU only' }}
            </el-descriptions-item>
            <el-descriptions-item label="Execution directory" :span="2">
              <code>{{ selectedAttempt.resolved_cwd }}</code>
            </el-descriptions-item>
            <el-descriptions-item label="Output directory" :span="2">
              <code>{{ selectedAttempt.output_dir }}</code>
            </el-descriptions-item>
            <el-descriptions-item v-if="selectedAttempt.error_message" label="Error" :span="2">
              {{ selectedAttempt.error_message }}
            </el-descriptions-item>
          </el-descriptions>
        </section>

        <section class="detail-section log-section">
          <div class="section-heading log-heading">
            <div><h3>Logs</h3><span v-if="selectedAttempt">{{ selectedAttempt.worker_id }} · attempt {{ selectedAttempt.attempt_no }}</span></div>
            <div class="log-tools">
              <el-radio-group v-model="logStream" size="small">
                <el-radio-button value="stdout">stdout</el-radio-button>
                <el-radio-button value="stderr">stderr</el-radio-button>
                <el-radio-button value="agent">agent</el-radio-button>
              </el-radio-group>
              <el-tooltip content="Reload log">
                <el-button :icon="Refresh" circle size="small" :loading="logLoading" aria-label="Reload log" @click="loadLog()" />
              </el-tooltip>
            </div>
          </div>
          <div class="log-path"><code>{{ logPage?.path || 'Log file is not available yet' }}</code></div>
          <pre class="log-view" tabindex="0">{{ logPage?.data || 'No log output.' }}</pre>
        </section>
      </div>
    </el-drawer>

    <el-dialog v-model="submitVisible" title="Submit task" width="min(720px, calc(100% - 32px))" destroy-on-close>
      <el-form label-position="top" @submit.prevent="submitTask">
        <div class="form-grid two">
          <el-form-item label="Name" required><el-input v-model="submitForm.name" maxlength="256" /></el-form-item>
          <el-form-item label="Project"><el-input v-model="submitForm.project" /></el-form-item>
        </div>
        <el-form-item label="Working directory" required>
          <el-input v-model="submitForm.cwd" placeholder="/shared/projects/experiment" />
        </el-form-item>
        <el-form-item label="Command" required>
          <el-input v-model="submitForm.command" type="textarea" :rows="3" placeholder="python train.py --epochs 100" />
        </el-form-item>
        <div class="form-grid resources">
          <el-form-item label="GPUs">
            <el-segmented v-model="submitForm.gpu" :options="[{ label: 'CPU only', value: 0 }, { label: '1 GPU', value: 1 }]" />
          </el-form-item>
          <el-form-item label="Minimum GPU memory">
            <el-input-number v-model="submitForm.gpuMemoryGib" :disabled="submitForm.gpu === 0" :min="0" :max="256" :step="1" />
            <span class="unit">GiB</span>
          </el-form-item>
          <el-form-item label="GPU model">
            <el-input v-model="submitForm.gpuModel" :disabled="submitForm.gpu === 0" placeholder="Any model" />
          </el-form-item>
        </div>
        <div class="form-grid four">
          <el-form-item label="CPU cores"><el-input-number v-model="submitForm.cpu" :min="1" :max="256" /></el-form-item>
          <el-form-item label="RAM"><el-input-number v-model="submitForm.ramGib" :min="1" :max="2048" /><span class="unit">GiB</span></el-form-item>
          <el-form-item label="Timeout"><el-input-number v-model="submitForm.timeoutMinutes" :min="0" :max="100000" /><span class="unit">min</span></el-form-item>
          <el-form-item label="Attempts"><el-input-number v-model="submitForm.maxAttempts" :min="1" :max="100" /></el-form-item>
        </div>
        <el-collapse>
          <el-collapse-item title="Advanced settings" name="advanced">
            <div class="form-grid two">
              <el-form-item label="Queue"><el-input v-model="submitForm.queue" /></el-form-item>
              <el-form-item label="Priority"><el-input-number v-model="submitForm.priority" :min="-1000000" :max="1000000" /></el-form-item>
            </div>
            <el-form-item label="Environment">
              <el-input v-model="submitForm.env" type="textarea" :rows="4" placeholder="DATA_ROOT=/shared/data" />
            </el-form-item>
          </el-collapse-item>
        </el-collapse>
      </el-form>
      <template #footer>
        <el-button @click="submitVisible = false">Cancel</el-button>
        <el-button type="primary" :loading="submitting" @click="submitTask">Submit task</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="tokenVisible" title="API token" width="min(440px, calc(100% - 32px))">
      <el-form label-position="top" @submit.prevent="saveToken">
        <el-form-item label="Bearer token">
          <el-input v-model="tokenDraft" type="password" show-password autocomplete="current-password" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="tokenVisible = false">Cancel</el-button>
        <el-button type="primary" @click="saveToken">Apply</el-button>
      </template>
    </el-dialog>
  </div>
</template>
