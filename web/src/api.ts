import type {
  ApiErrorBody,
  LogPage,
  ReadyState,
  TaskDetail,
  TaskSpec,
  TaskSummary,
  Worker,
  WorkerDesiredState,
} from './types'

const TOKEN_KEY = 'distributedworker.api-token'

export class ApiError extends Error {
  constructor(
    message: string,
    public readonly status: number,
    public readonly code: string,
    public readonly requestId = '',
  ) {
    super(message)
    this.name = 'ApiError'
  }
}

function getToken(): string {
  return sessionStorage.getItem(TOKEN_KEY) ?? ''
}

function setToken(token: string): void {
  const normalized = token.trim()
  if (normalized) sessionStorage.setItem(TOKEN_KEY, normalized)
  else sessionStorage.removeItem(TOKEN_KEY)
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers)
  headers.set('Accept', 'application/json')
  const token = getToken()
  if (token) headers.set('Authorization', `Bearer ${token}`)
  if (init.body) headers.set('Content-Type', 'application/json')
  const response = await fetch(path, { ...init, headers })
  if (!response.ok) {
    let body: ApiErrorBody = {}
    try {
      body = (await response.json()) as ApiErrorBody
    } catch {
      // Non-JSON proxy errors are represented by the HTTP status text.
    }
    const validation = Array.isArray(body.detail)
      ? body.detail.map((item) => item.msg).filter(Boolean).join('; ')
      : body.detail
    throw new ApiError(
      body.error?.message || validation || response.statusText || 'Request failed',
      response.status,
      body.error?.code || `HTTP_${response.status}`,
      body.error?.request_id,
    )
  }
  return (await response.json()) as T
}

function query(params: Record<string, string | number | undefined>): string {
  const values = new URLSearchParams()
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== '') values.set(key, String(value))
  })
  const encoded = values.toString()
  return encoded ? `?${encoded}` : ''
}

export const api = {
  getToken,
  setToken,
  getReady: () => request<ReadyState>('/api/v1/health/ready'),
  listTasks: (params: { project?: string; state?: string; limit?: number } = {}) =>
    request<{ items: TaskSummary[] }>(`/api/v1/tasks${query(params)}`),
  getTask: (taskId: string) => request<TaskDetail>(`/api/v1/tasks/${encodeURIComponent(taskId)}`),
  listAttempts: (taskId: string) =>
    request<{ items: TaskDetail['attempts'] }>(
      `/api/v1/tasks/${encodeURIComponent(taskId)}/attempts`,
    ),
  readLog: (
    taskId: string,
    params: { attempt_id?: string; stream?: string; after?: number; limit_bytes?: number },
  ) =>
    request<LogPage>(
      `/api/v1/tasks/${encodeURIComponent(taskId)}/logs${query(params)}`,
    ),
  listWorkers: () => request<{ items: Worker[] }>('/api/v1/workers'),
  controlWorker: (workerId: string, desiredState: WorkerDesiredState, reason: string) =>
    request<Worker>(`/api/v1/workers/${encodeURIComponent(workerId)}:control`, {
      method: 'POST',
      body: JSON.stringify({ desired_state: desiredState, reason }),
    }),
  submitTask: (spec: TaskSpec) =>
    request<TaskDetail>('/api/v1/tasks', { method: 'POST', body: JSON.stringify(spec) }),
  cancelTask: (taskId: string, reason = 'Cancelled from web console') =>
    request<TaskDetail>(`/api/v1/tasks/${encodeURIComponent(taskId)}:cancel`, {
      method: 'POST',
      body: JSON.stringify({ reason }),
    }),
  retryTask: (taskId: string) =>
    request<TaskDetail>(`/api/v1/tasks/${encodeURIComponent(taskId)}:retry`, {
      method: 'POST',
    }),
}
