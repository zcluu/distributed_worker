# 共享文件系统架构

## 设计原则

DistributedWorker 的控制面由共享目录本身构成：

- CLI 通过原子目录发布任务；
- Agent 通过目录登记注册与心跳；
- 多个 Agent 通过独占 `mkdir` 竞争 claim；
- 状态快照通过临时文件和 `os.replace()` 更新；
- 每个事件写入独立不可变文件；
- CLI、TUI 与 Web/API 只是同一目录协议的客户端。

因此，不存在必须在线的调度服务器。任何能够访问 `DW_ROOT` 的主机均可按需启动 Web/API，停止或迁移该进程不需要转移状态。

## 控制路径

三种操作界面共享相同的文件队列实现：

| 操作 | CLI | TUI | Web/API | 共享目录结果 |
| --- | --- | --- | --- | --- |
| 提交 | `dw run` / `dw task submit` | `s` 提交表单 | `POST /api/v1/tasks` | 原子发布 `tasks/<task-id>/` |
| 取消 | `dw task cancel` | `c` 并确认 | `POST ...:cancel` | 先提交终止/取消状态，再发布 `control/cancel.json` |
| 重试 | `dw task retry` | `t` 并确认 | `POST ...:retry` | 先删除取消标记，再把状态改为 `QUEUED` |
| Worker 控制 | `dw worker control` | `u` / `d` / `x` | `POST ...:control` | 更新 `workers/<id>/control.json` |

Web 后端直接调用文件队列，不保存独立数据库；Agent 只轮询共享目录，不连接 Web
后端。SSH 不属于任务控制协议，只可作为服务器维护手段。

## 目录协议

```text
$DW_ROOT/
├── VERSION
├── tasks/
│   └── <task-id>/
│       ├── spec.json
│       ├── state.json
│       ├── control/
│       │   └── cancel.json
│       ├── attempts/
│       │   └── <number>-<attempt-id>/
│       │       ├── attempt.json
│       │       ├── start.json
│       │       ├── process-status.json
│       │       ├── completion.json
│       │       ├── logs/
│       │       └── output/
│       └── final.json
├── claims/
│   └── <task-id>.claim/
│       └── owner.json
├── workers/
│   └── <worker-id>/
│       ├── registration.json
│       ├── session.json
│       ├── heartbeat.json
│       ├── active.json
│       ├── control.json
│       └── logs/
│           └── agent.log
├── locks/
│   ├── tasks/
│   ├── workers/
│   └── submit/
├── events/
├── archive/
│   ├── claims/
│   ├── locks/
│   └── worker-sessions/
└── tmp/
```

`VERSION` 固化队列 schema。只有 `dw init` 会创建这些协议目录和版本文件。CLI 的其他
命令、TUI、Web/API 与 Agent 均以只打开现有队列的方式启动；根目录不存在、协议目录
不完整或 schema 不兼容时会拒绝访问，不会隐式初始化或修复队列。这一边界防止路径
拼写错误或不同软件版本在共享目录中产生另一套权威状态。

## 任务发布

提交端执行以下协议：

1. 校验 TaskSpec 和绝对 `cwd`；
2. 在 `$DW_ROOT/tmp` 创建随机 staging 目录；
3. 原子写入 `spec.json` 与初始 `state.json`；
4. 创建 `control` 和 `attempts`；
5. 在同一挂载中 rename 为最终任务目录；
6. 写入独立的 `TASK_SUBMITTED` 事件。

`spec.json` 发布后不可修改。当前状态只保存在 `state.json`，每次写入都使用临时文件加原子替换。

## Worker 注册

Agent 不调用 HTTP API。启动时它直接创建 Worker 目录并写入：

- `registration.json`：主机名、Agent 版本、静态资源和标签；
- `session.json`：进程标识、启动时间和随机 session token；
- `heartbeat.json`：动态资源、状态和心跳时间；
- `active.json`：当前活跃 Attempt 列表。
- `control.json`：期望状态 `RUN`、`DRAIN` 或 `STOP` 及递增 generation。

相同 Worker ID 的新进程只有在旧 session 不再有效时才能接管。PID 与进程创建时间共同用于同主机进程识别，避免 PID 复用造成误判。

监控界面将 `heartbeat.json` 中的活跃 Attempt 与 `claims/*/owner.json`、任务
`spec.json` 和 Attempt 状态关联，显示每台 Worker 当前执行的任务。关联过程只扫描
当前 claim，不随历史任务总量线性增长。

Agent 轮询自身 `control.json`。`RUN` 允许继续认领；`DRAIN` 保持心跳和现有任务，
但停止新认领；`STOP` 由 Agent 自行进入关停流程。控制端只发布期望状态，不通过
SSH、PID 或远程 shell 操作 Worker。

`dw agent start|stop|status|logs` 是本机生命周期适配器。启动和状态仍以共享 session 与
heartbeat 为权威；停止仍只发布 `control.json=STOP`。生命周期适配器不会形成第二套
注册协议或调度控制面。

## 认领与 fencing

Agent 按优先级和提交时间扫描符合队列及资源条件的候选任务。认领协议包括：

1. 获取任务目录锁并重新读取状态；
2. 原子创建 `$DW_ROOT/claims/<task-id>.claim`；
3. 生成随机 claim token；
4. 创建新的 Attempt、日志和输出目录；
5. 在 `owner.json` 和 Attempt 中记录 token 证明；
6. 把任务切换为 `RUNNING`。

只有同时持有匹配 Worker session 和 claim token 的 Agent 才能更新、完成该 Attempt。
队列在进入任务锁前检查 Worker session，并在持有任务锁、提交状态变更前再次检查；
claim token 也必须与当前 owner 匹配。这一双重 fencing 规则防止已被新 session 取代的
旧 Agent，或 claim 被回收后的旧执行，覆盖新的权威状态。

## 取消与人工重试的提交顺序

取消与人工重试在任务锁内采用故障安全的固定顺序：

1. 取消先把任务提交为终止状态（运行中任务为 `CANCELLING`，尚未运行的任务为终态），
   随后才原子发布 `control/cancel.json`；
2. 人工重试先删除已有 `control/cancel.json`，随后才把任务状态改为 `QUEUED`。

因此，中途故障不会留下“已发布取消请求但任务仍可被当作普通 `QUEUED` 任务认领”，
也不会留下“任务已重新排队但旧取消标记仍会终止新 Attempt”的可见组合。读取旧版本
遗留数据时，队列还会协调 `QUEUED` 状态与取消标记的冲突，但这不等同于自动修复任意
损坏的权威 JSON。

## 任务与 Attempt

Task 表示用户提交的逻辑工作，Attempt 表示一次具体执行。两者必须分离：

- Task 的重试策略与最终状态保持不变；
- 每次认领生成新的 Attempt ID；
- 每个 Attempt 固化实际 Worker、资源、cwd、argv、日志和结果目录；
- 失败 Attempt 永久保留；
- 成功时 `final.json` 只引用获胜 Attempt，不复制结果。

该模型确保自动重试和人工重试均不会覆盖历史证据。

wrapper 在收到启动授权前不会执行用户命令。启动授权只在 `start.json` 与执行计数持久
提交并再次验证当前 Worker session 后发送。wrapper 完成后写入带 Attempt 与 claim
身份的 `process-status.json`；若 Agent 在最终写回前中断，租约回收器验证该记录并
恢复相同的成功、失败、结果校验和重试语义。

## 调度边界

当前调度器提供资源准入和竞争认领，不提供全局资源预留服务。每个 Agent 根据本机实时快照与自己的活跃预留决定是否认领：

- CPU 和 RAM 必须满足请求；
- GPU 必须符合型号、空闲显存和利用率条件；
- 默认拒绝已存在计算进程的设备；
- 单 GPU 任务通过设备标识注入 `CUDA_VISIBLE_DEVICES`；
- Worker 标签和逻辑队列提供基础路由。

多节点协同训练、跨 Worker gang scheduling 和共享网络端口分配不属于当前协议。

## 文件系统要求

共享存储必须在所有参与主机上提供一致路径，并正确支持：

- 同一挂载内的原子 rename；
- 原子且排他的目录创建；
- 创建后在合理时间内对其他客户端可见；
- 常规文件和目录权限；
- 稳定的主机时钟。

在每个生产挂载上运行 `dw queue doctor` 和真实多进程 NFS 测试。doctor 检查原子 JSON、同挂载目录 rename、排他目录创建、内核文件锁，并以共享文件 mtime 估算本机与存储时钟偏差。所有服务器还必须通过 NTP 或 chrony 持续保持时间同步。测试通过只能证明被测挂载与当时配置，不应推断其他存储后端具有相同语义。
