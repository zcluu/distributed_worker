import { flushPromises, mount, type VueWrapper } from '@vue/test-utils'
import ElementPlus, { ElMessageBox, type MessageBoxData } from 'element-plus'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import App from './App.vue'
import type { Attempt, TaskDetail, TaskSpec, TaskSummary, Worker } from './types'

const apiMock = vi.hoisted(() => ({
  getToken: vi.fn(() => ''),
  setToken: vi.fn(),
  getReady: vi.fn(),
  listTasks: vi.fn(),
  getTask: vi.fn(),
  listAttempts: vi.fn(),
  readLog: vi.fn(),
  listWorkers: vi.fn(),
  controlWorker: vi.fn(),
  submitTask: vi.fn(),
  cancelTask: vi.fn(),
  retryTask: vi.fn(),
}))

vi.mock('./api', async (importOriginal) => {
  const original = await importOriginal<typeof import('./api')>()
  return { ...original, api: apiMock }
})

const summary: TaskSummary = {
  task_id: 'tsk_1', name: 'training task', project: 'vision', queue: 'default', priority: 0,
  state: 'RUNNING', attempt_count: 2, current_attempt_id: 'att_2', winning_attempt_id: null,
  created_at: '2026-08-12T00:00:00Z', updated_at: '2026-08-12T00:01:00Z',
  last_failure_reason: null, last_error: '',
}

const attempts: Attempt[] = [1, 2].map((attemptNo) => ({
  attempt_id: `att_${attemptNo}`, attempt_no: attemptNo, task_id: summary.task_id,
  state: attemptNo === 2 ? 'RUNNING' : 'FAILED', worker_id: `worker-${attemptNo}`,
  assigned_resources: { cpu_cores: 4, ram_mib: 8192, gpu_uuids: [`GPU-${attemptNo}`] },
  resolved_cwd: '/shared/vision', stdout_path: `/logs/${attemptNo}.out`,
  stderr_path: `/logs/${attemptNo}.err`, agent_log_path: `/logs/${attemptNo}.jsonl`,
  output_dir: `/output/${attemptNo}`, pid: 1234, started_at: '2026-08-12T00:00:10Z',
  finished_at: null, exit_code: null, failure_reason: null, error_message: '',
  claimed_at: '2026-08-12T00:00:05Z', last_heartbeat_at: '2026-08-12T00:01:00Z',
}))

const spec: TaskSpec = {
  schema_version: 'distributedworker.task/v1', name: summary.name, project: summary.project,
  queue: summary.queue, priority: 0, labels: {},
  execution: { argv: ['python', 'train.py'], cwd: '/shared/vision', env: {}, timeout_seconds: 0, terminate_grace_seconds: 30 },
  resources: { gpu_count: 1, gpu_memory_min_mib: 0, gpu_exclusive: true, gpu_models: [],
    gpu_max_utilization_percent: 20, cpu_cores: 4, ram_mib: 8192,
    required_worker_labels: {}, forbidden_worker_ids: [] },
  retry: { max_attempts: 2, initial_delay_seconds: 30, backoff_multiplier: 2,
    max_delay_seconds: 900, retry_on: ['NONZERO_EXIT'], prefer_different_worker_on: [] },
  result: { path: '{output_dir}/result.json', format: 'none', required: false,
    checks: { equals: {}, nonempty: [] } },
}

const detail: TaskDetail = {
  task_id: summary.task_id, name: summary.name, project: summary.project, queue: summary.queue,
  priority: summary.priority, state: summary.state, spec,
  state_record: { attempt_count: 2, execution_count: 2, created_at: summary.created_at,
    updated_at: summary.updated_at, last_failure_reason: null, last_error: '' },
  current_attempt: attempts[1], attempts,
}

const worker: Worker = {
  worker_id: 'worker-2',
  status: 'ONLINE',
  registration: {
    hostname: 'compute-02',
    agent_version: '1.0.0',
    labels: {},
    capacity: {
      cpu_cores: 32,
      ram_mib: 131072,
      gpus: [{ index: 0, uuid: 'GPU-2', model: 'Test GPU', total_memory_mib: 24576 }],
    },
    registered_at: '2026-08-12T00:00:00Z',
  },
  heartbeat: {
    snapshot: {
      cpu_available: 28,
      ram_available_mib: 122880,
      gpus: [{
        index: 0,
        uuid: 'GPU-2',
        free_memory_mib: 20480,
        utilization_percent: 18,
        compute_processes: 1,
        available: false,
      }],
    },
    active_attempt_ids: ['att_2'],
    heartbeat_at: '2026-08-12T00:01:00Z',
  },
  active_tasks: [{
    task_id: summary.task_id,
    task_name: summary.name,
    project: summary.project,
    state: summary.state,
    attempt_id: 'att_2',
    attempt_no: 2,
    started_at: '2026-08-12T00:00:10Z',
    assigned_resources: attempts[1].assigned_resources,
  }],
  control: {
    desired_state: 'RUN',
    generation: 3,
    requested_at: '2026-08-12T00:00:30Z',
    requested_by: 'cli',
    reason: 'Ready for tasks',
  },
}

let wrapper: VueWrapper | undefined

async function mountConsole(): Promise<VueWrapper> {
  wrapper = mount(App, { attachTo: document.body, global: { plugins: [ElementPlus] } })
  await flushPromises()
  return wrapper
}

function enter(element: HTMLInputElement | HTMLTextAreaElement, value: string): void {
  element.value = value
  element.dispatchEvent(new Event('input', { bubbles: true }))
}

beforeEach(() => {
  vi.clearAllMocks()
  apiMock.getReady.mockResolvedValue({ status: 'ready', version: '1.0.0', queue_root: '/shared/dw', queue_schema: '1' })
  apiMock.listTasks.mockResolvedValue({ items: [summary] })
  apiMock.listWorkers.mockResolvedValue({ items: [] })
  apiMock.getTask.mockResolvedValue(detail)
  apiMock.readLog.mockImplementation(async (_id: string, request: { attempt_id?: string; stream?: string }) => ({
    attempt_id: request.attempt_id ?? null, stream: request.stream ?? 'stdout',
    data: `${request.attempt_id}:${request.stream}`, next_cursor: 10,
    path: `/logs/${request.attempt_id}.${request.stream}`,
  }))
  apiMock.submitTask.mockResolvedValue(detail)
  apiMock.cancelTask.mockResolvedValue({ ...detail, state: 'CANCELLING' })
  apiMock.retryTask.mockResolvedValue({ ...detail, state: 'QUEUED' })
  apiMock.controlWorker.mockImplementation(
    async (_workerId: string, desiredState: 'RUN' | 'DRAIN' | 'STOP', reason: string) => ({
      ...worker,
      control: {
        desired_state: desiredState,
        generation: worker.control!.generation + 1,
        requested_at: '2026-08-12T00:02:00Z',
        requested_by: 'api:local',
        reason,
      },
    }),
  )
})

afterEach(() => {
  wrapper?.unmount()
  document.body.innerHTML = ''
})

describe('operations console', () => {
  it('loads the queue and opens detail, attempts, and logs', async () => {
    const view = await mountConsole()
    expect(apiMock.listTasks).toHaveBeenCalledWith({ project: '', state: '', limit: 500 })
    expect(apiMock.listWorkers).toHaveBeenCalledOnce()
    expect(view.text()).toContain('training task')

    await view.get('.el-table__row').trigger('click')
    await flushPromises()
    expect(apiMock.getTask).toHaveBeenCalledWith('tsk_1')
    expect(apiMock.readLog).toHaveBeenCalledWith('tsk_1', {
      attempt_id: 'att_2', stream: 'stdout', after: 0, limit_bytes: 1_048_576,
    })
    expect(document.body.textContent).toContain('att_2:stdout')

    const firstAttempt = Array.from(document.querySelectorAll<HTMLButtonElement>('.attempt-list button'))
      .find((button) => button.textContent?.includes('att_1'))
    firstAttempt?.click()
    await flushPromises()
    expect(apiMock.readLog).toHaveBeenLastCalledWith('tsk_1', {
      attempt_id: 'att_1', stream: 'stdout', after: 0, limit_bytes: 1_048_576,
    })
  })

  it('shows each worker current task and opens the task detail', async () => {
    apiMock.listWorkers.mockResolvedValue({ items: [worker] })
    const consoleView = await mountConsole()

    await consoleView.findAll('button').find((button) => button.text().includes('Workers'))!.trigger('click')
    await flushPromises()

    expect(consoleView.text()).toContain('compute-02')
    expect(consoleView.text()).toContain('training task')
    expect(consoleView.text()).toContain('tsk_1')

    await consoleView.get('button[aria-label="Open task training task"]').trigger('click')
    await flushPromises()

    expect(apiMock.getTask).toHaveBeenCalledWith('tsk_1')
    expect(document.body.textContent).toContain('python train.py')
  })

  it('confirms drain and stop controls and writes the requested worker state', async () => {
    apiMock.listWorkers.mockResolvedValue({ items: [worker] })
    vi.spyOn(ElMessageBox, 'confirm').mockResolvedValue('confirm' as unknown as MessageBoxData)
    const consoleView = await mountConsole()

    await consoleView.findAll('button').find((button) => button.text().includes('Workers'))!.trigger('click')
    await consoleView.get('button[aria-label="Drain worker worker-2"]').trigger('click')
    await flushPromises()

    expect(ElMessageBox.confirm).toHaveBeenLastCalledWith(
      expect.stringContaining('stop claiming new tasks'),
      'Drain worker',
      expect.objectContaining({ confirmButtonText: 'Drain worker', type: 'warning' }),
    )
    expect(apiMock.controlWorker).toHaveBeenLastCalledWith(
      'worker-2',
      'DRAIN',
      'Drain requested from web console',
    )
    expect(consoleView.text()).toContain('Gen 4')

    await consoleView.get('button[aria-label="Stop worker worker-2"]').trigger('click')
    await flushPromises()

    expect(ElMessageBox.confirm).toHaveBeenLastCalledWith(
      expect.stringContaining('shutdown and retry policy'),
      'Stop worker',
      expect.objectContaining({ confirmButtonText: 'Stop worker', type: 'warning' }),
    )
    expect(apiMock.controlWorker).toHaveBeenLastCalledWith(
      'worker-2',
      'STOP',
      'Stop requested from web console',
    )
  })

  it('resumes a drained worker without a confirmation dialog', async () => {
    const drainedWorker: Worker = {
      ...worker,
      status: 'DRAINING',
      control: { ...worker.control!, desired_state: 'DRAIN', reason: 'Maintenance' },
    }
    apiMock.listWorkers.mockResolvedValue({ items: [drainedWorker] })
    const confirm = vi.spyOn(ElMessageBox, 'confirm')
    const consoleView = await mountConsole()

    await consoleView.findAll('button').find((button) => button.text().includes('Workers'))!.trigger('click')
    await consoleView.get('button[aria-label="Resume worker worker-2"]').trigger('click')
    await flushPromises()

    expect(confirm).not.toHaveBeenCalled()
    expect(apiMock.controlWorker).toHaveBeenCalledWith(
      'worker-2',
      'RUN',
      'Run requested from web console',
    )
  })

  it('submits a normalized single-GPU task payload', async () => {
    const view = await mountConsole()
    await view.findAll('button').find((button) => button.text().includes('Submit task'))!.trigger('click')
    await flushPromises()
    const dialog = Array.from(document.querySelectorAll<HTMLElement>('.el-dialog'))
      .find((item) => item.textContent?.includes('Working directory'))!
    const nameItem = Array.from(dialog.querySelectorAll<HTMLElement>('.el-form-item'))
      .find((item) => item.querySelector('label')?.textContent?.trim() === 'Name')!
    enter(nameItem.querySelector('input')!, 'web training')
    enter(dialog.querySelector('input[placeholder="/shared/projects/experiment"]')!, '/shared/project')
    enter(dialog.querySelector('textarea[placeholder="python train.py --epochs 100"]')!, 'python train.py --epochs 12')
    await flushPromises()
    Array.from(dialog.querySelectorAll<HTMLButtonElement>('button'))
      .find((button) => button.textContent?.trim() === 'Submit task')!.click()
    await flushPromises()

    const submitted = apiMock.submitTask.mock.calls[0][0] as TaskSpec
    expect(submitted).toMatchObject({
      name: 'web training',
      execution: { cwd: '/shared/project', argv: ['python', 'train.py', '--epochs', '12'] },
      resources: { gpu_count: 1, gpu_exclusive: true, ram_mib: 4096 },
    })
  })

  it('auto-refreshes after the configured interval', async () => {
    vi.useFakeTimers()
    try {
      await mountConsole()
      const calls = apiMock.listTasks.mock.calls.length
      await vi.advanceTimersByTimeAsync(5_000)
      await flushPromises()
      expect(apiMock.listTasks.mock.calls.length).toBeGreaterThan(calls)
    } finally {
      vi.useRealTimers()
    }
  })

  it('confirms cancellation and sends the task action', async () => {
    vi.spyOn(ElMessageBox, 'confirm').mockResolvedValue('confirm' as unknown as MessageBoxData)
    const view = await mountConsole()

    await view.get('button[aria-label="Cancel task"]').trigger('click')
    await flushPromises()

    expect(ElMessageBox.confirm).toHaveBeenCalledOnce()
    expect(apiMock.cancelTask).toHaveBeenCalledWith('tsk_1')
  })

  it('retries a failed task from the task table', async () => {
    apiMock.listTasks.mockResolvedValue({ items: [{ ...summary, state: 'FAILED' }] })
    const view = await mountConsole()

    await view.get('button[aria-label="Retry task"]').trigger('click')
    await flushPromises()

    expect(apiMock.retryTask).toHaveBeenCalledWith('tsk_1')
  })

  it('keeps the newest log when an older request finishes last', async () => {
    let resolveOldRequest: ((value: object) => void) | undefined
    apiMock.readLog.mockImplementation(
      async (_id: string, request: { attempt_id?: string; stream?: string }) => {
        if (request.attempt_id === 'att_2') {
          return await new Promise((resolve) => {
            resolveOldRequest = resolve
          })
        }
        return {
          attempt_id: request.attempt_id ?? null,
          stream: request.stream ?? 'stdout',
          data: 'newest-log',
          next_cursor: 10,
          path: '/logs/newest',
        }
      },
    )
    const view = await mountConsole()
    await view.get('.el-table__row').trigger('click')
    await flushPromises()

    const firstAttempt = Array.from(
      document.querySelectorAll<HTMLButtonElement>('.attempt-list button'),
    ).find((button) => button.textContent?.includes('att_1'))
    firstAttempt?.click()
    await flushPromises()
    expect(document.body.textContent).toContain('newest-log')

    resolveOldRequest?.({
      attempt_id: 'att_2',
      stream: 'stdout',
      data: 'stale-log',
      next_cursor: 9,
      path: '/logs/stale',
    })
    await flushPromises()

    expect(document.body.textContent).toContain('newest-log')
    expect(document.body.textContent).not.toContain('stale-log')
  })
})
