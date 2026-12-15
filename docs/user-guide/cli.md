# 命令行参考

需要快速检索全部命令、参数和功能时，先查看[`dw` 命令总表](commands.md)。

`dw` 是首选入口。独立可执行文件用于脚本兼容，行为与对应的 `dw` 子命令一致。

只有 `dw init` 创建队列协议结构。所有其他 CLI 命令以及 TUI、Web/API 和 Agent 都会
拒绝未初始化、结构不完整或 schema 不兼容的 `DW_ROOT`，不会因访问某个路径而隐式
创建或修复队列。

| 首选命令 | 兼容入口 | 用途 |
| --- | --- | --- |
| `dw init` | - | 初始化共享队列和用户配置 |
| `dw agent start` | `distributedworker-agent` | 后台运行 Worker Agent；独立入口默认前台 |
| `dw run` | `dw-run`、`distributedworker-run` | 参数化提交任务并可选跟随日志 |
| `dw console` | `distributedworker-tui` | 启动 TUI |
| `dw web` | `distributedworker-api` | 启动 Web/API 服务 |

## 参数命名规则

同一概念在不同命令中使用同一长参数。短参数只分配给高频且含义明确的选项。

| 短参数 | 长参数 | 统一含义 |
| --- | --- | --- |
| `-r` | `--root` | 共享队列根目录 |
| `-n` | `--name` | 任务名称 |
| `-p` | `--project` | 项目标识 |
| `-q` | `--queue` | 任务目标队列 |
| `-C` | `--cwd` | 任务执行目录 |
| `-g` | `--gpu` | 请求一张 GPU |
| `-m` | `--gpu-memory` | 所需最小空闲显存 |
| `-c` | `--cpu` | 所需 CPU 核数 |
| `-M` | `--ram` | 所需内存 |
| `-t` | `--timeout` | 执行超时 |
| `-P` | `--priority` | 调度优先级 |
| `-a` | `--max-attempts` | 最大执行次数 |
| `-e` | `--env` | 任务环境变量 |
| `-l` | `--label` | 任务或 Worker 标签 |
| `-d` | `--detach` | 提交后立即返回 |
| `-j` | `--json` | 输出机器可读 JSON |
| `-f` | `--follow` | 持续跟随日志 |

短参数的含义受命令上下文约束。例如 Agent 的 `-g/--gpus` 选择本机可供调度的设备，而 `dw run` 的 `-g/--gpu` 表示任务请求一张设备。

`-r/--root` 可以放在 `dw` 全局位置，也可以放在对应子命令或叶子命令之后：

```bash
dw -r /shared/distributedworker task list
dw task list -r /shared/distributedworker
dw queue doctor -r /shared/distributedworker
dw run -r /shared/distributedworker -- python train.py
```

## `dw init`

```bash
dw init -r ROOT [--config PATH] [-f] [-k SECONDS]
```

初始化队列目录并记录共享根。生产部署建议显式提供绝对路径：

```bash
dw init -r /shared/distributedworker
```

`--config` 选择要写入的用户配置文件；`-f/--force` 允许替换已存在的配置；`-k/--max-clock-skew-seconds` 设置相对共享存储的最大估算时钟偏差，默认 `5` 秒。

## `dw agent`

```bash
dw agent [OPTIONS]                         # 前台诊断
dw agent start [OPTIONS]                   # 后台启动并等待就绪
dw agent stop [-r ROOT] [-w ID]            # 共享文件 STOP 并等待退出
dw agent status [-r ROOT] [-w ID] [-j]     # 本机进程与共享状态
dw agent logs [-r ROOT] [-w ID] [-f]       # 固定 Agent 日志
```

生产日常使用推荐 `dw agent start`。重复启动是幂等操作；相同 Worker 已在线时返回
当前进程，不创建第二个 Agent。`start` 会把该 Worker 持久化的 `STOP` 恢复为 `RUN`，
以独立会话启动当前安装环境中的 Agent，并等待新的 session 与 heartbeat 同时就绪。
`stop` 只更新 `$DW_ROOT/workers/<worker-id>/control.json`，不调用 SSH，也不按进程名
扫描系统进程。进程身份使用 Worker session 中的主机名、PID 和进程创建时间校验。

| 参数 | 含义 | 默认值 |
| --- | --- | --- |
| `-r, --root PATH` | 共享队列根目录 | 根目录解析规则 |
| `--config PATH` | 用户配置文件 | XDG 配置路径 |
| `-w, --worker-id ID` | 稳定 Worker ID | 根据主机生成 |
| `-g, --gpus LIST` | GPU 索引/标识列表或 `all` | 配置文件或 `all` |
| `-x, --max-tasks N` | 最大并发任务数 | 未指定时按 `-G` 与可见 GPU 数推导 |
| `-G, --gpu-max-tasks N` | 每张 GPU 最多并发任务数；`0` 表示不限制（`--max-tasks-per-gpu` 为兼容别名） | 未指定时：有 `-x` 则每卡不限；两者都未指定则每卡 `1` |
| `--gpu-assign-cooldown-seconds SEC` | 刚分配过的 GPU 冷却时间，期间优先选其他卡；`0` 表示禁用 | `5` |
| `-q, --queues LIST` | 接受的逗号分隔队列 | `default` |
| `--label KEY=VALUE` | Worker 标签，可重复 | 无 |
| `--poll-seconds SEC` | 队列扫描周期 | `1` |
| `--heartbeat-seconds SEC` | Worker 心跳周期 | `10` |
| `--claim-stale-seconds SEC` | claim 过期阈值 | `90` |
| `--worker-stale-seconds SEC` | Worker 离线阈值 | `45` |
| `--shutdown-grace-seconds SEC` | Agent 关闭等待时间 | `30` |
| `--wrapper-watchdog-seconds SEC` | 父进程失联检测阈值 | `45` |
| `--orphan-terminate-grace-seconds SEC` | 孤儿任务收到 `SIGTERM` 后到 `SIGKILL` 的等待时间 | `5` |
| `-k, --max-clock-skew-seconds SEC` | 启动前允许的最大估算时钟偏差 | `5` |
| `--log-level LEVEL` | `DEBUG`、`INFO` 或 `WARNING` | `INFO` |

`start --wait-seconds` 控制启动就绪的等待时限，默认 `30` 秒。`stop` 默认持续等待本机
Agent 确认退出；需要限制调用方阻塞时间时可显式传入 `stop --wait-seconds SEC`。超时只
表示调用方停止等待，已经写入共享目录的 `STOP` 仍然有效，Agent 会继续按关停策略清理。
Agent 固定日志为 `$DW_ROOT/workers/<worker-id>/logs/agent.log`。

## `dw run`

```bash
dw run [OPTIONS] -- COMMAND [ARGUMENTS...]
```

`dw-run` 是面向日常实验的首选独立启动器，`dw run` 行为相同。`--` 是强制边界；
其后的参数以 argv 数组保存并直接启动，不经过 shell 插值。空字符串和普通花括号
参数会原样保留；仅已声明的 `{output_dir}` 等运行时占位符会由 Agent 替换。

### 标识与执行

| 参数 | 含义 | 默认值 |
| --- | --- | --- |
| `-r, --root PATH` | 共享队列根目录 | 根目录解析规则 |
| `-n, --name NAME` | 任务名称 | 从可执行文件推导 |
| `-p, --project ID` | 项目标识 | `default` |
| `-q, --queue ID` | 目标队列 | `default` |
| `-C, --cwd PATH` | 所有 Worker 可见的执行目录 | 提交端当前目录 |
| `-e, --env KEY=VALUE` | 任务环境变量，可重复 | 无 |
| `-l, --label KEY=VALUE` | 任务标签，可重复 | 无 |
| `--require-worker-label KEY=VALUE` | 要求 Worker 标签匹配，可重复 | 无 |
| `--forbid-worker WORKER_ID` | 禁止指定 Worker 认领，可重复 | 无 |
| `-P, --priority N` | 调度优先级 | `0` |

### 资源

| 参数 | 含义 | 默认值 |
| --- | --- | --- |
| `-g, --gpu` | 请求一张 GPU | 不请求 GPU |
| `-m, --gpu-memory SIZE` | 最小空闲显存 | `0MiB` |
| `--gpu-model MODEL` | 允许的 GPU 型号，可重复 | 任意型号 |
| `--gpu-shared` | 允许使用已有计算进程的 GPU | 独占 |
| `--gpu-max-utilization N` | 启动前允许的最高利用率百分比 | `20` |
| `-c, --cpu N` | CPU 核数 | `1` |
| `-M, --ram SIZE` | 内存容量 | `1GiB` |

容量接受 `MiB`、`GiB` 等二进制单位。当前公开接口面向单卡任务；多卡或 DDP 不属于本版本的稳定工作流。

### 生命周期与结果

| 参数 | 含义 | 默认值 |
| --- | --- | --- |
| `-t, --timeout DURATION` | 超时，`0s` 表示不限制 | `0s` |
| `--terminate-grace DURATION` | `SIGTERM` 后等待时间 | `30s` |
| `-a, --max-attempts N` | 最大执行次数 | `2` |
| `--retry-delay DURATION` | 首次重试延迟 | `30s` |
| `--retry-backoff FACTOR` | 重试退避倍数 | `2` |
| `--retry-max-delay DURATION` | 最大重试延迟 | `15m` |
| `--retry-on REASON` | 覆盖自动重试原因，可重复；`none` 表示禁用 | TaskSpec 默认值 |
| `--prefer-different-worker-on REASON` | 覆盖切换 Worker 的失败原因，可重复；`none` 表示禁用 | TaskSpec 默认值 |
| `--result-path PATH` | 结果契约路径，支持占位符 | 无 |
| `--result-format FORMAT` | `json`、`file` 或 `none` | 自动推导/`none` |
| `--result-optional` | 结果不存在时不判失败 | 关闭 |
| `--result-equals PATH=JSON` | 要求 JSON 字段等于指定值，可重复 | 无 |
| `--result-nonempty PATH` | 要求 JSON 字段存在且非空，可重复 | 无 |
| `-d, --detach` | 仅提交，不跟随日志 | 关闭 |
| `-j, --json` | 输出提交结果 JSON | 关闭 |
| `--cancel-on-interrupt` | 提交终端中断时同时取消任务 | 关闭 |

时间接受 `s`、`m`、`h` 等单位。

失败原因使用协议枚举值，例如 `NONZERO_EXIT`、`OOM`、`WORKER_LOST`、`TIMEOUT`
和 `AGENT_SHUTDOWN`。同一组选项中的 `none` 不能与具体原因混用。
`--result-equals` 的等号右侧必须是 JSON 值，因此字符串需要 JSON 引号，例如
`--result-equals 'metrics.phase="validation"'`；数字、布尔值、数组和对象可直接使用
对应 JSON 表示。字段检查要求 `--result-format json`，未显式指定路径时默认检查
`{output_dir}/result.json`。仅接受标准 JSON；`NaN`、`Infinity` 等 Python 扩展常量
会被拒绝。

`--json` 仅与 `--detach` 一起使用，标准输出只产生一个 JSON 文档。等待模式实时
转发 stdout/stderr 并按最终任务结果返回退出码。普通正退出码原样返回；信号退出按
shell 约定映射为 `128 + signal`，例如 `SIGTERM` 返回 `143`。取消返回 `130`，无法
取得子进程退出码的任务失败返回 `1`，launcher 参数或协议错误返回 `2`。任务 stdin 固定连接 `/dev/null`，
不支持交互输入。命令查找使用执行任务的 Agent 环境与 `PATH`；需要固定运行环境时，
应提交所有 Worker 均可访问的绝对解释器路径。

CPU、RAM 与 GPU 显存参数用于 Agent 的调度准入和本地预留，不创建 cgroup，也不是
操作系统级硬上限。当前每个任务最多请求一张 GPU。

## 任务管理

```bash
dw task list [-p ID] [--state STATE] [-l N] [-j]
dw task show <task-id> [-j]
dw task logs <task-id> [-f] [--stream stdout|stderr|agent] [--attempt-id ID]
dw task cancel <task-id> [--reason TEXT]
dw task retry <task-id>
dw task submit <spec.json> [-d]
```

`task submit` 面向需要完整 TaskSpec 的自动化系统。日常使用应优先选择 `dw run`。

## Worker 与队列

```bash
dw worker list [-j]
dw worker show <worker-id>
dw worker control <worker-id> run|drain|stop [--reason TEXT]
dw queue doctor [-k SECONDS]
dw events [--limit N]
dw summary [-j]
```

`dw summary` 汇总任务状态、Worker 在线状态、可用 CPU/RAM/GPU 以及各 Worker 的
当前任务。它直接读取共享目录，适合登录服务器后的快速检查；`-j` 输出机器可读快照。

`worker list` 的表格输出包含每台 Worker 的在线状态和当前任务名称；`-j` 与
`worker show` 还返回 `active_tasks`，其中包含任务 ID、Attempt ID、项目、状态和已分配
资源。该映射来自 Worker 心跳和当前 claim，不通过 SSH 或 HTTP 查询 Worker。

`worker control` 原子更新 Worker 在共享目录中的期望状态：`run` 正常认领；
`drain` 不再认领新任务但保留当前任务；`stop` 由 Agent 自行退出，活动 Attempt 按
Agent 关停与重试策略处理。控制状态会保留到再次修改，维护结束后需要显式恢复
`run`。

`queue doctor` 返回原子存储检查和 `storage_clock` 结果。顶层 `clock` 包含共享存储 mtime、本机时间、估算偏差、不确定度、阈值和通过状态。`estimated_skew_seconds` 为正表示本机时钟快于共享存储。全部检查为 `true` 且 `clock.ok` 为 `true` 时命令成功，否则退出码为 `2`。生产环境仍应通过 NTP、chrony 或统一监控系统持续监视时钟。

命令退出码 `0` 表示控制命令成功；参数、配置或协议错误返回 `2`。`dw run` 在等待模式下根据最终任务状态返回退出码。
