import { beforeEach, describe, expect, it, vi } from 'vitest'

import { api } from './api'
import type { TaskSpec } from './types'

const fetchMock = vi.fn<typeof fetch>()

function jsonResponse(body: unknown, init: ResponseInit = {}): Response {
  return new Response(JSON.stringify(body), {
    status: init.status ?? 200,
    statusText: init.statusText,
    headers: { 'Content-Type': 'application/json', ...init.headers },
  })
}

function requestAt(index = 0): Request {
  const [input, init] = fetchMock.mock.calls[index]
  return new Request(new URL(String(input), window.location.origin), init)
}

const singleGpuSpec: TaskSpec = {
  schema_version: 'distributedworker.task/v1',
  name: 'train-resnet',
  project: 'vision',
  queue: 'default',
  priority: 10,
  labels: { owner: 'test' },
  execution: {
    argv: ['python', 'train.py', '--epochs', '10'],
    cwd: '/shared/projects/vision',
    env: { PYTHONUNBUFFERED: '1' },
    timeout_seconds: 3600,
    terminate_grace_seconds: 30,
  },
  resources: {
    gpu_count: 1,
    gpu_memory_min_mib: 20480,
    gpu_exclusive: true,
    gpu_models: ['NVIDIA A40'],
    gpu_max_utilization_percent: 20,
    cpu_cores: 8,
    ram_mib: 32768,
    required_worker_labels: {},
    forbidden_worker_ids: [],
  },
  retry: {
    max_attempts: 2,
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

describe('api client', () => {
  beforeEach(() => {
    fetchMock.mockReset()
    vi.stubGlobal('fetch', fetchMock)
  })

  it('persists the API token for the browser session and authenticates requests', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ items: [] }))

    api.setToken('  secret-token  ')
    expect(api.getToken()).toBe('secret-token')
    await api.listTasks({ project: 'vision', state: 'RUNNING', limit: 25 })

    const request = requestAt()
    expect(request.url).toBe(
      'http://localhost:3000/api/v1/tasks?project=vision&state=RUNNING&limit=25',
    )
    expect(request.headers.get('Authorization')).toBe('Bearer secret-token')
    expect(request.headers.get('Accept')).toBe('application/json')

    api.setToken(' ')
    expect(api.getToken()).toBe('')
  })

  it('encodes task and attempt identifiers when loading details and logs', async () => {
    fetchMock
      .mockResolvedValueOnce(jsonResponse({ task_id: 'task/a b' }))
      .mockResolvedValueOnce(jsonResponse({ items: [] }))
      .mockResolvedValueOnce(
        jsonResponse({
          attempt_id: 'att/1',
          stream: 'stderr',
          data: 'failed',
          next_cursor: 29,
        }),
      )

    await api.getTask('task/a b')
    await api.listAttempts('task/a b')
    await api.readLog('task/a b', {
      attempt_id: 'att/1',
      stream: 'stderr',
      after: 9,
      limit_bytes: 20,
    })

    expect(requestAt(0).url).toBe('http://localhost:3000/api/v1/tasks/task%2Fa%20b')
    expect(requestAt(1).url).toBe(
      'http://localhost:3000/api/v1/tasks/task%2Fa%20b/attempts',
    )
    expect(requestAt(2).url).toBe(
      'http://localhost:3000/api/v1/tasks/task%2Fa%20b/logs?attempt_id=att%2F1&stream=stderr&after=9&limit_bytes=20',
    )
  })

  it('submits the complete single-GPU task specification without rewriting it', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ task_id: 'tsk_1' }, { status: 201 }))

    await api.submitTask(singleGpuSpec)

    const request = requestAt()
    expect(request.method).toBe('POST')
    expect(request.url).toBe('http://localhost:3000/api/v1/tasks')
    expect(request.headers.get('Content-Type')).toBe('application/json')
    expect(await request.json()).toEqual(singleGpuSpec)
    expect(singleGpuSpec.resources.gpu_count).toBe(1)
  })

  it('sends cancel and retry commands using the filesystem API action endpoints', async () => {
    fetchMock
      .mockResolvedValueOnce(jsonResponse({ task_id: 'task/a' }))
      .mockResolvedValueOnce(jsonResponse({ task_id: 'task/a' }))

    await api.cancelTask('task/a', 'no longer needed')
    await api.retryTask('task/a')

    const cancelRequest = requestAt(0)
    expect(cancelRequest.method).toBe('POST')
    expect(cancelRequest.url).toBe('http://localhost:3000/api/v1/tasks/task%2Fa:cancel')
    expect(await cancelRequest.json()).toEqual({ reason: 'no longer needed' })

    const retryRequest = requestAt(1)
    expect(retryRequest.method).toBe('POST')
    expect(retryRequest.url).toBe('http://localhost:3000/api/v1/tasks/task%2Fa:retry')
    expect(retryRequest.headers.get('Content-Type')).toBeNull()
  })

  it('encodes worker identifiers and sends the shared-filesystem control request', async () => {
    fetchMock.mockResolvedValueOnce(jsonResponse({ worker_id: 'worker/a b' }))

    await api.controlWorker('worker/a b', 'DRAIN', 'Scheduled maintenance')

    const request = requestAt()
    expect(request.method).toBe('POST')
    expect(request.url).toBe('http://localhost:3000/api/v1/workers/worker%2Fa%20b:control')
    expect(await request.json()).toEqual({
      desired_state: 'DRAIN',
      reason: 'Scheduled maintenance',
    })
  })

  it('surfaces structured API and validation errors', async () => {
    fetchMock
      .mockResolvedValueOnce(
        jsonResponse(
          {
            error: {
              code: 'TASK_CONFLICT',
              message: 'task cannot be retried',
              request_id: 'req_123',
            },
          },
          { status: 409 },
        ),
      )
      .mockResolvedValueOnce(
        jsonResponse(
          { detail: [{ loc: ['body', 'execution', 'cwd'], msg: 'must be absolute' }] },
          { status: 422 },
        ),
      )

    await expect(api.retryTask('tsk_1')).rejects.toMatchObject({
      name: 'ApiError',
      status: 409,
      code: 'TASK_CONFLICT',
      message: 'task cannot be retried',
      requestId: 'req_123',
    })
    await expect(api.submitTask(singleGpuSpec)).rejects.toMatchObject({
      status: 422,
      code: 'HTTP_422',
      message: 'must be absolute',
    })
  })
})
