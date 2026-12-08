# Web 与 API

Web/API 是共享队列的可选展示与控制层。它可以在任何能够访问 `DW_ROOT` 的服务器启动，并可随时停止或迁移。Agent 注册、任务认领和任务执行不通过 HTTP。

## 安装与启动

默认一键安装包含 Web/API。仅安装终端核心后，可使用 `api` extra：

```bash
./install-distributedworker --extras api
```

本机访问：

```bash
dw web
```

默认监听 loopback 地址。服务入口包括：

| 地址 | 用途 |
| --- | --- |
| `http://127.0.0.1:8765/` | Vue 运维控制台 |
| `http://127.0.0.1:8765/api/v1` | REST API 前缀 |
| `http://127.0.0.1:8765/api/v1/docs` | OpenAPI 交互文档 |

兼容入口为 `distributedworker-api`。

| 参数 | 含义 | 默认值 |
| --- | --- | --- |
| `-r, --root PATH` | 共享队列根目录 | 根目录解析规则 |
| `-H, --host ADDRESS` | 监听地址 | `127.0.0.1` 或 `DW_API_HOST` |
| `-o, --port PORT` | 监听端口 | `8765` 或 `DW_API_PORT` |
| `--token TOKEN` | Bearer token | `DW_API_TOKEN` 或无 |
| `--allow-unauthenticated` | 允许非 loopback 无认证监听 | 关闭 |
| `--log-level LEVEL` | 服务日志级别 | `info` |

## Web 控制台

控制台使用 Vue 3、Element Plus 和 Vite 构建，提供：

- 任务状态汇总、筛选和详情；
- Attempt 历史与失败原因；
- stdout、stderr 和 agent 日志；
- Worker 在线状态、资源、心跳与当前任务，可从 Worker 直接打开任务详情；
- Worker 恢复、排空和停止控制；
- CPU 或单 GPU 任务提交；
- 任务取消与重试；
- 自动刷新。

Web 页面不是独立数据库客户端。每次读写都通过同一进程中的文件队列核心操作
`DW_ROOT`。提交、取消和重试不会向 Agent 发 HTTP 指令；Agent 从共享目录观察状态
变化。Web 后端可以在任意能访问该目录的服务器按需启动和停止。

## 网络访问与认证

绑定非 loopback 地址时必须配置 Bearer token：

```bash
export DW_API_TOKEN='replace-with-a-random-secret'
dw web --host 0.0.0.0 --token "$DW_API_TOKEN"
```

浏览器通过右上角的钥匙按钮录入 token。token 只保存在当前标签页的 `sessionStorage`，不会写入共享目录。关闭标签页后需要重新录入。

在非 loopback 地址上使用 `--allow-unauthenticated` 会使能够访问该端口的主体获得队列控制能力，不适用于生产网络。跨主机访问应在 TLS 反向代理和防火墙后部署。

## REST API

除健康检查和 OpenAPI 描述外，配置 token 时受保护接口要求：

```http
Authorization: Bearer <token>
```

### 健康检查

```text
GET /api/v1/health/live
GET /api/v1/health/ready
```

`ready` 会验证共享队列可初始化并返回当前 queue schema。

### 任务

```text
POST /api/v1/tasks
GET  /api/v1/tasks?project=<id>&state=<state>&limit=<n>
GET  /api/v1/tasks/<task-id>
GET  /api/v1/tasks/<task-id>/attempts
POST /api/v1/tasks/<task-id>:cancel
POST /api/v1/tasks/<task-id>:retry
GET  /api/v1/tasks/<task-id>/logs
```

提交请求体是版本化 TaskSpec。示例：

```json
{
  "schema_version": "distributedworker.task/v1",
  "name": "baseline",
  "project": "example",
  "queue": "default",
  "priority": 0,
  "labels": {},
  "execution": {
    "argv": ["python", "train.py", "--epochs", "10"],
    "cwd": "/shared/projects/example",
    "env": {},
    "timeout_seconds": 43200,
    "terminate_grace_seconds": 30
  },
  "resources": {
    "gpu_count": 1,
    "gpu_memory_min_mib": 12288,
    "gpu_exclusive": true,
    "gpu_models": [],
    "gpu_max_utilization_percent": 20,
    "cpu_cores": 8,
    "ram_mib": 32768,
    "required_worker_labels": {},
    "forbidden_worker_ids": []
  },
  "retry": {
    "max_attempts": 2,
    "initial_delay_seconds": 30,
    "backoff_multiplier": 2,
    "max_delay_seconds": 900,
    "retry_on": ["NONZERO_EXIT", "OOM", "WORKER_LOST", "TIMEOUT", "AGENT_SHUTDOWN"],
    "prefer_different_worker_on": ["OOM", "WORKER_LOST"]
  },
  "result": {
    "path": "{output_dir}/result.json",
    "format": "none",
    "required": false,
    "checks": {"equals": {}, "nonempty": []}
  }
}
```

日志接口参数：

| 参数 | 含义 |
| --- | --- |
| `attempt_id` | 指定 Attempt；未指定时选择当前或最近 Attempt |
| `stream` | `stdout`、`stderr` 或 `agent` |
| `after` | 起始字节偏移 |
| `limit_bytes` | 单次读取字节数，最大 1 MiB |

### Worker 与事件

```text
GET /api/v1/workers
GET /api/v1/workers/<worker-id>
POST /api/v1/workers/<worker-id>:control
GET /api/v1/events?limit=<n>
GET /api/v1/events/stream
```

Worker 响应包含 `active_tasks` 数组，用于关联当前 Attempt 与任务。每项包含
`task_id`、`task_name`、`project`、`state`、`attempt_id`、`attempt_no`、
`started_at` 和 `assigned_resources`。

Worker 控制请求体为：

```json
{"desired_state": "DRAIN", "reason": "scheduled maintenance"}
```

`desired_state` 可取 `RUN`、`DRAIN` 或 `STOP`。响应返回更新后的 Worker 视图。

事件流使用 Server-Sent Events。客户端应保存最近的事件 ID，并在重连时通过 `after` 恢复。

## 错误格式

结构化错误使用一致格式，并在响应头与正文中提供请求 ID：

```json
{
  "error": {
    "code": "NOT_FOUND",
    "message": "task not found",
    "details": {},
    "request_id": "req_example"
  }
}
```

客户端可以传入 `X-Request-ID` 关联日志；未提供时服务端生成新 ID。

## 前端开发

```bash
cd web
npm ci
npm run build
```

构建产物位于 `web/dist`，API 服务会自动发现并同源托管。部署系统也可以通过 `DW_WEB_DIST` 指向经过验证的构建目录。API 路由优先于 SPA 回退，前端深链接会返回 `index.html`。

若前端产物不存在，REST API 仍可独立运行；根页面会明确报告 Web 资源未安装。
