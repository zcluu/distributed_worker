# `dw` 命令总表

本页汇总 DistributedWorker `0.1.0` 的全部 `dw` 命令、参数和功能，用于快速定位入口。
参数及默认值以当前 CLI 实现和实际 `--help` 输出为准；完整行为和故障语义见
[命令行参考](cli.md)。

## 阅读约定

- 所有命令都支持 `-h, --help`，表中不重复列出。
- `-r, --root ROOT` 是通用选项，可放在 `dw` 之后或叶子命令之后；解析优先级为
  显式参数、`DW_ROOT`、用户配置。
- 方括号表示可选参数，尖括号表示必填位置参数，“可重复”表示同一选项可传多次。
- `dw run` 必须使用 `--` 分隔启动器参数与实际任务命令。
- 短参数依赖命令上下文：`-f` 在 `dw init` 中表示 `--force`，在日志命令中表示
  `--follow`；`-l` 在 `dw run` 中表示 `--label`，在 `dw task list` 中表示
  `--limit`。自动化脚本优先使用长参数。

## 命令矩阵

| 命令 | 参数 | 功能 |
| --- | --- | --- |
| `dw` | `-r, --root ROOT`：指定共享队列根目录。 | 顶层终端入口。选择子命令，并允许统一指定 `DW_ROOT`。单独执行时需要提供子命令。 |
| `dw init` | `-r, --root ROOT`：共享根目录，**必填**。<br>`--config PATH`：写入的 TOML 配置路径，默认 `~/.config/distributedworker/config.toml`。<br>`-f, --force`：覆盖已有配置。<br>`-k, --max-clock-skew-seconds SEC`：允许的最大本机/共享存储时钟偏差，默认 `5`。 | 唯一允许创建队列协议目录的命令。完成共享文件系统自检并保存根目录配置；检查失败返回 `2`。 |
| `dw agent` | `-r, --root ROOT`：共享根目录。<br>`--config PATH`：可选用户配置。<br>`-w, --worker-id ID`：稳定 Worker ID，默认根据主机生成。<br>`-g, --gpus LIST`：逗号分隔的 GPU 索引/UUID 或 `all`，默认配置值或 `all`。<br>`-x, --max-tasks N`：最大并发任务数；未指定时按 `-G` 与可见 GPU 数推导。<br>`-G, --gpu-max-tasks N`：每张 GPU 最多并发任务数；`0` 表示不限制；两者都未指定时每卡 `1`。<br>`--gpu-assign-cooldown-seconds SEC`：刚分配过的 GPU 冷却时间，期间优先选其他卡，默认 `5`，`0` 禁用。<br>`-q, --queues LIST`：接受的队列，默认配置值或 `default`。<br>`--label KEY=VALUE`：Worker 标签，可重复。<br>`--poll-seconds SEC`：队列扫描周期，默认 `1`。<br>`--heartbeat-seconds SEC`：心跳周期，默认 `10`。<br>`--claim-stale-seconds SEC`：claim 过期阈值，默认 `90`。<br>`--worker-stale-seconds SEC`：Worker 离线阈值，默认 `45`。<br>`-k, --max-clock-skew-seconds SEC`：启动时钟偏差阈值，默认 `5`。<br>`--shutdown-grace-seconds SEC`：关停等待时间，默认 `30`。<br>`--wrapper-watchdog-seconds SEC`：wrapper 失去 Agent 监督的检测阈值，默认 `45`。<br>`--orphan-terminate-grace-seconds SEC`：孤儿任务收到 `SIGTERM` 后到 `SIGKILL` 的等待时间，默认 `5`。<br>`--log-level DEBUG/INFO/WARNING`：日志级别，默认 `INFO`。 | 前台运行 Worker Agent，适合诊断或交给 systemd 等进程管理器。注册 Worker、认领任务并监督子进程；`SIGINT`/`SIGTERM` 触发受控关停。兼容入口：`distributedworker-agent`。 |
| `dw agent start` | 包含 `dw agent` 的全部参数。<br>`--wait-seconds SEC`：等待新 session 与 heartbeat 就绪的时限，默认 `30`。 | 幂等地后台启动本机 Agent 并等待就绪，输出 PID 和固定日志路径；日常运行的首选入口。 |
| `dw agent stop` | `-r, --root ROOT`：共享根目录。<br>`--config PATH`：用户配置。<br>`-w, --worker-id ID`：目标 Worker，默认本机稳定 ID。<br>`--wait-seconds SEC`：等待确认退出的最长时间，默认无截止时间。 | 通过共享目录写入 `STOP`，等待本机 Agent 及其任务清理，不使用 SSH 或进程名扫描。超时只停止等待，不撤销 `STOP`。 |
| `dw agent status` | `-r, --root ROOT`：共享根目录。<br>`--config PATH`：用户配置。<br>`-w, --worker-id ID`：目标 Worker。<br>`-j, --json`：输出机器可读 JSON。 | 查看本机 Agent 进程、共享 session、控制状态、活动任务数和日志路径。运行中返回 `0`，未运行返回 `1`，错误返回 `2`。 |
| `dw agent logs` | `-r, --root ROOT`：共享根目录。<br>`--config PATH`：用户配置。<br>`-w, --worker-id ID`：目标 Worker。<br>`-f, --follow`：持续跟随。 | 读取 `$DW_ROOT/workers/<worker-id>/logs/agent.log`；不读取具体任务 Attempt 日志。 |
| `dw run` | <strong>命令：</strong>`-- COMMAND [ARG ...]`，强制边界，任务 argv 原样保存。<br><strong>标识：</strong>`-r, --root ROOT`；`-n, --name NAME`（默认从命令推导）；`-p, --project ID`（`default`）；`-q, --queue ID`（`default`）；`-C, --cwd PATH`（提交端当前目录）；`-P, --priority N`（`0`）。<br><strong>环境与约束：</strong>`-e, --env KEY=VALUE`（可重复）；`-l, --label KEY=VALUE`（可重复）；`--require-worker-label KEY=VALUE`（可重复）；`--forbid-worker WORKER_ID`（可重复）。<br><strong>资源：</strong>`-g, --gpu`（申请一张 GPU）；`-m, --gpu-memory SIZE`（默认 `0MiB`）；`--gpu-model MODEL`（可重复）；`--gpu-shared`（允许非独占）；`--gpu-max-utilization N`（默认 `20`）；`-c, --cpu N`（`1`）；`-M, --ram SIZE`（`1GiB`）。<br><strong>超时与重试：</strong>`-t, --timeout DURATION`（`0s`）；`--terminate-grace DURATION`（`30s`）；`-a, --max-attempts N`（`2`）；`--retry-delay DURATION`（`30s`）；`--retry-backoff FACTOR`（`2`）；`--retry-max-delay DURATION`（`15m`）；`--retry-on REASON`（可重复或 `none`）；`--prefer-different-worker-on REASON`（可重复或 `none`）。<br><strong>结果契约：</strong>`--result-path PATH`；`--result-format json/file/none`；`--result-optional`；`--result-equals PATH=JSON`（可重复）；`--result-nonempty PATH`（可重复）。<br><strong>提交模式：</strong>`-d, --detach`；`-j, --json`（要求同时使用 `--detach`）；`--cancel-on-interrupt`。 | 参数化提交单进程、最多单 GPU 的任务。默认跟随 stdout/stderr 并返回任务退出状态；`--detach` 只提交。GPU 专属参数要求同时使用 `--gpu`。兼容入口：`dw-run`、`distributedworker-run`。 |
| `dw console` | `-r, --root ROOT`：共享根目录。<br>`-i, --interval SEC`：界面刷新周期，默认 `2.0`。 | 启动直接读写共享目录的 TUI 控制台；退出界面不会停止 Agent 或任务。兼容入口：`dw tui`、`distributedworker-tui`。 |
| `dw web` | `-r, --root ROOT`：共享根目录。<br>`-H, --host ADDRESS`：监听地址，默认 `DW_API_HOST` 或 `127.0.0.1`。<br>`-o, --port PORT`：端口，默认 `DW_API_PORT` 或 `8765`。<br>`--token TOKEN`：Bearer token，默认 `DW_API_TOKEN`。<br>`--allow-unauthenticated`：显式允许非 loopback 无认证监听。<br>`--log-level LEVEL`：Uvicorn 日志级别，默认 `info`。 | 按需启动 Vue 控制台与 REST API。非 loopback 地址必须配置 token 或显式允许无认证。兼容入口：`dw api`、`distributedworker-api`。 |
| `dw task list` | `-r, --root ROOT`：共享根目录。<br>`-p, --project ID`：按项目过滤。<br>`--state STATE`：按任务状态过滤。<br>`-l, --limit N`：最大条目数，默认 `100`。<br>`-j, --json`：输出 JSON。 | 列出任务 ID、状态、项目和名称；支持项目、状态及数量过滤。 |
| `dw task show <task-id>` | `task_id`：任务 ID，**必填**。<br>`-r, --root ROOT`：共享根目录。<br>`-j, --json`：输出完整机器可读任务视图。 | 查看任务规范、状态、Attempt、失败原因、日志路径和输出目录。 |
| `dw task logs <task-id>` | `task_id`：任务 ID，**必填**。<br>`-r, --root ROOT`：共享根目录。<br>`-f, --follow`：持续跟随。<br>`--stream stdout/stderr/agent`：日志流，默认 `stdout`。<br>`--attempt-id ID`：单次读取时指定 Attempt，默认当前或最近 Attempt。 | 读取指定任务的 stdout、stderr 或 Agent Attempt 日志。单次读取最多返回末尾 `1 MiB`；`--follow` 持续输出后续内容。 |
| `dw task cancel <task-id>` | `task_id`：任务 ID，**必填**。<br>`-r, --root ROOT`：共享根目录。<br>`--reason TEXT`：取消原因，默认空。 | 原子提交取消请求。运行中的 wrapper 观察共享取消标记并清理进程组。 |
| `dw task retry <task-id>` | `task_id`：任务 ID，**必填**。<br>`-r, --root ROOT`：共享根目录。 | 对允许显式重试的终态任务清理旧取消标记并重新排队，创建新的 Attempt，而不复用旧 Attempt 目录。 |
| `dw task submit <spec.json>` | `spec`：完整 TaskSpec JSON 文件，**必填**。<br>`-r, --root ROOT`：共享根目录。<br>`-d, --detach`：提交后立即返回；默认跟随日志。 | 提交版本化的完整 TaskSpec，适合自动化系统。日常实验优先使用 `dw run`。 |
| `dw worker list` | `-r, --root ROOT`：共享根目录。<br>`-j, --json`：输出完整 JSON。 | 列出 Worker 在线状态、主机、活动 Attempt 和当前任务；数据来自共享 heartbeat/claim，不连接 Worker。 |
| `dw worker show <worker-id>` | `worker_id`：Worker ID，**必填**。<br>`-r, --root ROOT`：共享根目录。 | 以 JSON 显示单个 Worker 的注册、session、heartbeat、资源和活动任务。 |
| `dw worker control <worker-id> <state>` | `worker_id`：Worker ID，**必填**。<br>`state`：`run`、`drain` 或 `stop`，**必填**。<br>`-r, --root ROOT`：共享根目录。<br>`--reason TEXT`：控制原因，默认空。 | 原子更新共享 `control.json`：`run` 正常认领，`drain` 停止认领新任务，`stop` 由 Agent 自行退出。 |
| `dw queue doctor` | `-r, --root ROOT`：共享根目录。<br>`-k, --max-clock-skew-seconds SEC`：最大允许时钟偏差，默认 `5`。 | 检查原子 JSON、同挂载 rename、排他目录、文件锁及共享存储时钟。输出 JSON；任一检查失败返回 `2`。 |
| `dw events` | `-r, --root ROOT`：共享根目录。<br>`--limit N`：最近事件数，默认 `100`。 | 以 JSON 输出最近的不可变事件，用于审计任务、Attempt 和 Worker 状态变化。 |
| `dw summary` | `-r, --root ROOT`：共享根目录。<br>`-j, --json`：输出机器可读快照。 | 汇总任务状态、Worker 在线状态、CPU/RAM/GPU 容量和每台 Worker 的当前任务。 |

## 常用值域

任务状态可取 `QUEUED`、`RUNNING`、`RETRY_WAIT`、`CANCELLING`、`SUCCEEDED`、
`FAILED`、`CANCELLED`。

`--retry-on` 与 `--prefer-different-worker-on` 接受
`NONZERO_EXIT`、`OOM`、`TIMEOUT`、`RESULT_INVALID`、`WORKER_LOST`、
`LAUNCH_ERROR`、`LOCAL_ADMISSION_FAILED`、`CWD_UNAVAILABLE`、`PROCESS_LOST`、
`CANCELLED_BY_USER`、`AGENT_SHUTDOWN`、`UNKNOWN` 或 `none`。默认自动重试
`NONZERO_EXIT`、`OOM`、`WORKER_LOST`、`TIMEOUT`、`AGENT_SHUTDOWN`；默认在
`OOM`、`WORKER_LOST` 后优先更换 Worker。

容量参数接受 `MiB`、`GiB` 等单位；时间参数接受 `ms`、`s`、`m`、`h` 等单位。
