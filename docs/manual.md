# 使用说明书：从提交到调度完成

这份说明书面向第一次使用 DistributedWorker 的同学。目标不是罗列所有参数，而是让你看清三件事：

1. 命令怎么敲，任务从哪里提交；
2. 每一步由谁执行，**调度发生在共享目录的什么位置**；
3. 卡住、失败、重试、取消时，去哪里找证据。

!!! info "适用范围"
    当前版本面向 **CPU 任务**和**单进程单 GPU 任务**。多节点训练、DDP、gang scheduling、跨 Worker 资源协同不在 `0.1.0` 的公开接口内。

## 0. 先看一张图

<figure>
  <img src="assets/manual/01-quickstart.svg" alt="五分钟上手路线图：安装、初始化、自检、启动 Agent、提交观察" width="100%">
  <figcaption>图 1：五步上手。标签说明这一步要在哪台机器执行。</figcaption>
</figure>

最短路径就是五条命令：

```bash
./install-distributedworker                 # 每台机器
dw init -r /shared/dw                       # 只做一次
dw queue doctor                             # 每台机器
dw agent start                              # 每台 Worker
dw-run -c 4 -M 8GiB -- python train.py      # 提交端
```

!!! warning "两个硬性前提"
    1. 所有服务器必须把共享目录挂载到**相同的绝对路径**，项目代码目录也必须一致。
    2. 所有服务器必须通过 NTP 或 chrony 保持时间同步；默认允许的时钟偏差是 5 秒。

---

## 1. 四个词，先把角色分清

| 词 | 是什么 | 不是什么 |
| --- | --- | --- |
| `DW_ROOT` | 共享队列根目录，唯一事实源 | 不是数据库，也不是 Web 服务 |
| Worker | 一台能执行任务的服务器 | 不是必须常驻的调度节点 |
| Agent | 跑在 Worker 上的常驻进程，负责注册、认领、监督 | 不调用 HTTP API，不连 Web 后端 |
| Task | 用户提交的一次逻辑工作 | 不等于某一次进程执行 |
| Attempt | Task 的一次具体执行，拥有独立目录、日志、输出和 token | 不会覆盖之前的 Attempt |
| claim | 一次认领的独占锁，`claims/<task-id>.claim/` | 不是全局排他；只约束同一个任务 |
| wrapper | Agent 拉起的监督进程，先等待授权，再启动用户命令 | 不是用户命令本身 |

一句话：**Task 决定“还要不要再跑”，Attempt 记录“这一跑发生了什么”，`DW_ROOT` 记录全部事实。**

---

## 2. 部署：安装、初始化、自检

### 2.1 安装（每台机器）

要求 Python 3.12 或更高版本。在源码目录执行：

```bash
./install-distributedworker
```

默认安装终端核心、TUI 和 Web/API，并在用户数据目录创建隔离环境。它**不安装** PyTorch、CUDA Toolkit 或你的训练依赖。

只装核心：

```bash
./install-distributedworker --extras core
```

安装完成后确认：

```bash
dw --help
dw-run --help
```

### 2.2 初始化共享队列（只做一次）

在任意一台能访问共享挂载的服务器执行：

```bash
dw init -r /shared/dw
```

这一步会：

- 创建 `DW_ROOT` 协议目录和 `VERSION`；
- 检查共享存储是否支持原子 rename、排他 `mkdir`、文件锁；
- 检查本机与共享存储的时钟偏差；
- 把根目录写入当前用户配置。

!!! danger "只有 `dw init` 会创建队列"
    其他 CLI 命令、TUI、Web/API 和 Agent 都会拒绝缺失、不完整或 schema 不兼容的根目录，不会自动创建或修复。路径写错时不要靠 `mkdir` 手补，回到 `dw init`。

如果配置已存在、确认要替换：

```bash
dw init -r /shared/dw --force
```

其他机器不需要再次 init，只需让 `DW_ROOT` 指向同一个目录：

```bash
export DW_ROOT=/shared/dw
```

也可以在每个命令前显式传 `-r /shared/dw`。解析优先级是：**显式参数 → `DW_ROOT` → 用户配置**。

### 2.3 自检（每台机器）

```bash
dw queue doctor
```

它会检查：

- 原子 JSON 写入；
- 同一挂载内的目录 rename；
- 排他目录创建；
- 内核文件锁；
- 以共享文件 mtime 估算的时钟偏差。

任一检查失败都返回 `2`。**不要跳过失败的 doctor 去启动 Agent。**

### 2.4 权限与目录准备

生产部署建议使用专用 Unix 组，并在所有服务器保持一致的 UID/GID 映射：

```bash
sudo groupadd --force distributedworker
sudo install -d -m 2770 -g distributedworker /shared/dw
umask 0007
```

应在 `dw init` 前完成目录准备，并把提交用户和 Agent 服务账户加入该组。DistributedWorker 对新目录和新文件分别强制 `2770` 和 `0660`，不依赖调用进程的 umask；任务 wrapper 以 `0007` 启动用户进程。

!!! note "NFS 额外检查"
    还需确认服务端导出权限、身份映射和 root-squash 策略与运行账户一致。`dw queue doctor` 通过只能证明被测挂载和当时的配置。

---

## 3. 启动与管理 Agent

### 3.1 启动

每台 Worker 执行：

```bash
dw agent start
```

它会后台注册 Worker，并输出 PID 与固定日志路径。确认上线：

```bash
dw agent status
dw summary
```

限制本机可用设备和并发：

```bash
dw agent start -g 0,1 -x 2 -G 1
```

- 两者都不指定：每张 GPU 一个任务，总并发 = 可见 GPU 数（无 GPU 时为 1）；
- 只指定 `-x`：总并发 = `-x`，不额外限制每张卡；
- 只指定 `-G`：总并发 = `-G` × 可见 GPU 数（`-G 0` 时总并发回落为 GPU 数）；
- 同时指定：总并发 = `-x`，且每卡不超过 `-G`，取交集。
- `-G 1` 表示每卡最多一个任务，即使任务带 `--gpu-shared` 也不能共卡。
- 该上限是单 Agent 的本地策略；同一台 GPU 机器应只启动一个 Agent，否则多个 Agent 会各自计数。
- 计数对象是本 Agent 分配到该卡的 Attempt 数，不是操作系统进程数；外部进程仍由 `compute_processes` 和利用率门槛判断。

前台诊断时可运行 `dw agent`（不加 `start`），日志直接输出到终端。

### 3.2 Agent 在共享目录里写了什么

启动后可以观察：

```text
$DW_ROOT/workers/<worker-id>/
├── registration.json   主机名、版本、静态资源、标签
├── session.json        PID、启动时间、随机 session token
├── heartbeat.json      动态资源、状态、心跳时间
├── active.json         当前活跃 Attempt
├── control.json        期望状态 RUN / DRAIN / STOP
└── logs/agent.log      Agent 总日志
```

Agent 不调用 API，也不接受远程 shell。控制端只更新 `control.json`，由 Agent 自己轮询并执行。

### 3.3 排空、停止与日志

```bash
dw worker control <worker-id> drain   # 不再认领新任务，现有任务继续
dw worker control <worker-id> run     # 恢复正常认领
dw agent stop                         # 请求本机 Agent 退出
dw agent status
dw agent logs -f
```

`dw agent stop` 默认会等待确认退出；超时只停止等待，不撤销 `STOP`。

Agent 收到 `SIGTERM` / `SIGINT` 时：

1. 停止认领新任务；
2. 等待活跃任务，直到 `--shutdown-grace-seconds`；
3. 请求仍在运行的 Attempt 停止；
4. 以 `AGENT_SHUTDOWN` 报告可重试失败；
5. 写 `OFFLINE` 心跳后退出。

升级或维护时优先用 `dw agent stop`，不要直接 `kill -9`。

---

## 4. 提交任务：`dw-run` 怎么用

### 4.1 提交 CPU 任务

```bash
cd /shared/projects/example
dw-run -c 4 -M 8GiB -- python train.py --epochs 20
```

- `--` 之后的 argv 原样保存，不经过 shell；
- 未指定 `--cwd` 时，使用提交端当前目录的绝对路径；
- 默认跟随 stdout/stderr，任务结束后返回任务退出码。

也可以使用 `dw run`（子命令形式），参数一致：

```bash
dw run -c 4 -M 8GiB -- python train.py
```

### 4.2 提交单 GPU 任务

```bash
dw-run \
  -n baseline \
  -g \
  -m 12GiB \
  -c 8 \
  -M 32GiB \
  -t 12h \
  -- python train.py --config configs/baseline.yaml
```

- `-g`：申请一张 GPU；
- `-m`：最低空闲显存；
- `--gpu-model`：限定型号，可重复；
- `--gpu-shared`：允许非独占；
- `--gpu-max-utilization`：允许认领的最大利用率，默认 20；
- 分到的设备通过 `CUDA_VISIBLE_DEVICES` 注入，CPU 任务为 `void`。

GPU 专属参数（`-m`、`--gpu-model`、`--gpu-shared`、`--gpu-max-utilization`）必须和 `-g` 一起使用。

### 4.3 后台提交与常用管理

```bash
dw-run -d -- python evaluate.py     # 只提交，立即返回
dw-run -j -d -- python evaluate.py  # 机器可读的提交结果
dw task list
dw task show <task-id>
dw task logs <task-id> -f
dw task logs <task-id> --stream stderr -f
dw task cancel <task-id> --reason "superseded"
dw task retry <task-id>
```

前台 `dw-run` 按 `Ctrl-C` **不会**取消任务，只会停止跟随；任务继续在后台运行。需要随中断取消时加 `--cancel-on-interrupt`。

### 4.4 结果校验（可选）

默认命令退出码为 0 就算成功。需要校验业务结果时：

```bash
dw-run \
  --result-path '{output_dir}/result.json' \
  --result-format json \
  --result-equals 'status="ok"' \
  --result-nonempty metrics.values \
  -- python evaluate.py
```

- 结果路径必须位于当前 Attempt 的 `output/` 内；
- 绝对路径、`..` 和 `{attempt_dir}` 结果路径在提交时会被拒绝；
- 必需结果缺失、JSON 无效或检查不满足时，记录 `RESULT_INVALID`；
- `--result-optional` 允许结果缺失，但不会忽略已存在文件的格式错误。

### 4.5 任务应该把结果写到哪里

用 Agent 注入的 `DW_OUTPUT_DIR`：

```python
import os
from pathlib import Path

output_dir = Path(os.environ["DW_OUTPUT_DIR"])
output_dir.mkdir(parents=True, exist_ok=True)
(output_dir / "metrics.json").write_text('{"accuracy": 0.91}\n', encoding="utf-8")
```

常用注入变量：

| 变量 | 含义 |
| --- | --- |
| `DW_ROOT` | 共享队列根目录 |
| `DW_TASK_ID` | 逻辑任务 ID |
| `DW_ATTEMPT_ID` | 当前 Attempt ID |
| `DW_ATTEMPT_NO` | 当前执行序号 |
| `DW_ATTEMPT_DIR` | 当前 Attempt 目录 |
| `DW_OUTPUT_DIR` | 当前 Attempt 输出目录 |
| `DW_WORKER_ID` | 执行任务的 Worker ID |
| `DW_GPU_UUIDS` | 分配的 GPU 标识；CPU 任务为空 |
| `CUDA_VISIBLE_DEVICES` | GPU 任务可见的单张设备 |

占位符可用于 argv 和环境变量：

```text
{task_id} {attempt_id} {attempt_no} {attempt_dir} {output_dir} {gpu_ids}
```

!!! warning "不要在 `--env` 里放密钥"
    任务的环境变量会写入 `spec.json`，共享目录同组用户可读；`dw task show --json` 也能看到。密钥应由 Worker 侧环境或专用凭据系统提供。

!!! note "解释器不在提交端解析"
    可执行文件使用 **Agent 启动时继承的环境和 `PATH`**，不是提交终端的虚拟环境。跨服务器部署应使用一致的共享绝对解释器路径，或保证各 Agent 环境一致。

---

## 5. 调度全景：每一步发生在哪里

<figure>
  <a href="assets/manual/02-scheduling-swimlane.svg" target="_blank" rel="noopener">
    <img src="assets/manual/02-scheduling-swimlane.svg" alt="调度泳道图：提交端、DW_ROOT、Agent、wrapper、任务进程的九个步骤" width="100%">
  </a>
  <figcaption>图 2：九步调度全景。点击图片可打开原图放大查看。</figcaption>
</figure>

下面按图 2 的顺序，把每一步的“执行者 / 发生位置 / 失败会怎样”讲清楚。

### 第 1 步：提交 —— 只写文件，不联系 Agent

- **执行者**：提交端 `dw-run` / `dw run` / `dw task submit`
- **发生位置**：`$DW_ROOT/tmp/<随机>/` → `tasks/<task-id>/`
- **做了什么**：
  1. 校验 TaskSpec、绝对 `cwd`、资源参数；
  2. 在 `tmp/` 写 `spec.json` 和初始 `state.json`；
  3. 创建 `control/`、`attempts/`；
  4. 同一挂载内 `rename` 到最终任务目录；
  5. 写 `TASK_SUBMITTED` 事件。
- **提交后状态**：`QUEUED`
- **失败会怎样**：校验失败直接返回 `2`，共享目录里不会留下半个任务；`spec.json` 发布后不可修改。

!!! note "为什么先写 tmp 再 rename"
    避免 Agent 扫到一个只写了一半的任务目录。原子 rename 是“任务出现”的唯一时刻。

### 第 2 步：扫描 —— Agent 找候选

- **执行者**：每个 Agent
- **读哪里**：`tasks/*/state.json`、`workers/<id>/control.json`
- **做了什么**：每 `--poll-seconds` 扫描一次；按逻辑队列、优先级、提交时间排序；受 `-x` 总并发槽位和 `-G/--gpu-max-tasks` 每卡上限限制。
- **失败/跳过**：`control.json` 是 `DRAIN` 或 `STOP` 时不认领；任务不在接受的 queue 中不认领。

### 第 3 步：资源准入 —— 在认领之前判断

- **执行者**：Agent 本机
- **读哪里**：本机 GPU/CPU 库存 + `workers/<id>/heartbeat.json`
- **判断内容**：CPU、RAM 是否满足；GPU 型号、空闲显存、利用率、是否独占；`cwd` 是否存在。
- **发生位置**：这一步**还没有写 claim**，只是本机内存里的预留（reservation）。
- **失败会怎样**：不满足就跳过这个任务，不占用 claim；不会出现“抢到再发现资源不够”的常见浪费。

### 第 4 步：竞争认领 —— 唯一赢家

- **执行者**：某个 Agent
- **发生位置**：`$DW_ROOT/claims/<task-id>.claim/`
- **做了什么**：
  1. 对候选任务 `mkdir claims/<task-id>.claim`；
  2. `mkdir` 成功者才算赢家，失败者直接跳过；
  3. 生成随机 claim token；
  4. 创建 `attempts/0001-att_.../{attempt.json, logs/, output/}`；
  5. 写 `owner.json`，记录 Worker session 与 token；
  6. 任务状态切到 `RUNNING`。
- **失败会怎样**：并发提交时也只有一个 Agent 成功；其他 Agent 不会重复执行。

!!! tip "为什么用 `mkdir` 当锁"
    目录创建在本地和主流共享文件系统上是原子的；不需要数据库自增 ID 或消息队列。

### 第 5 步：启动准备 —— 先持久化，再授权

- **执行者**：Agent + wrapper
- **发生位置**：`attempts/<编号>-<attempt-id>/start.json`
- **做了什么**：
  1. Agent 启动 wrapper（独立进程组），但 wrapper **先不执行**用户命令；
  2. 持久化 `start.json`：PID、进程创建时间、执行计数；
  3. 再校验 Worker session、claim、取消标记；
  4. 通过后才发授权。
- **失败会怎样**：Agent 在提交窗口崩溃时，用户命令不会提前产生副作用；执行计数不会被后续恢复绕过。

### 第 6 步：授权执行 —— 1 个字节的分界线

- **执行者**：Agent → wrapper
- **发生位置**：本机匿名管道（不落共享目录）
- **做了什么**：Agent 向 launch 管道写 1 字节；wrapper 读到后才 `exec` 用户命令，并把 stdout/stderr 写入 `logs/`。
- **同时注入**：`DW_*` 环境变量、`CUDA_VISIBLE_DEVICES`、占位符替换结果。
- **失败会怎样**：wrapper 启动失败会写 `process-status.json` 的 `launch_error`，任务记录 `LAUNCH_ERROR`（默认不自动重试）。

### 第 7 步：运行监督 —— Agent 和 wrapper 各盯一半

- **执行者**：Agent + wrapper
- **发生位置**：`logs/stdout.log`、`stderr.log`、`agent.jsonl`；`workers/<id>/heartbeat.json`
- **Agent 做什么**：每 `--heartbeat-seconds` 更新心跳；检查 `cancel.json`；累计 `--timeout`。
- **wrapper 做什么**：接收 Agent 的 watchdog 脉冲；发现管道 EOF 或脉冲超时，向整个任务进程组发 `SIGTERM`，等待 `--terminate-grace`，必要时 `SIGKILL`。
- **任务进程**：标准输入固定为 `/dev/null`，不能等待交互输入。

### 第 8 步：写回 —— 校验身份后才算数

- **执行者**：wrapper + Agent
- **发生位置**：
  - wrapper 写 `attempts/.../process-status.json`（绑定 task / attempt / token hash）；
  - Agent 校验 token 与 Worker session；
  - 结果契约检查；
  - 写 `completion.json`，更新 `state.json`、`final.json`。
- **失败会怎样**：`exit_code != 0` → `NONZERO_EXIT` / `OOM`；结果不满足 → `RESULT_INVALID`；token/session 不匹配 → 拒绝写回。

### 第 9 步：重试与恢复 —— 旧证据永不覆盖

- **执行者**：Agent 或 claim 回收器
- **发生位置**：新的 `attempts/<编号+1>-att_.../`；过期的 claim 被 rename 到 `archive/`
- **做了什么**：按 `retry_on` 判断是否自动重试；需要重试时进入 `RETRY_WAIT`，退避后创建新 Attempt；`OOM` / `WORKER_LOST` 默认优先换 Worker。
- **失败会怎样**：不可重试或次数耗尽 → `FAILED`，等待人工 `dw task retry`；旧 Attempt 永久保留。

### 5.1 调度位置速查表

| 你看到的现象 | 调度发生在 | 主要落盘位置 | 先查什么 |
| --- | --- | --- | --- |
| 任务一直 `QUEUED` | 扫描 + 资源准入 | `state.json`、`heartbeat.json` | `dw worker list`、`dw summary` |
| Agent 在线但不认领 | `control.json` 或资源不足 | `workers/<id>/control.json` | `dw worker show <id>` |
| `RUNNING` 但无输出 | 授权 / exec / 日志 | `attempts/.../logs/` | `dw task logs <id> --stream agent` |
| `LAUNCH_ERROR` | wrapper 启动命令失败 | `process-status.json` | 在 Worker 上验证解释器与 PATH |
| `CWD_UNAVAILABLE` | 执行器准入检查 cwd | `attempt.json` | 检查所有机器同路径挂载 |
| `WORKER_LOST` | watchdog / claim 回收 | `archive/`、`heartbeat.json` | 检查主机、Agent、存储连接 |
| `RESULT_INVALID` | 结果契约检查 | `completion.json`、`output/` | 检查结果路径、JSON、字段 |
| 任务被重复执行 | claim / session fencing | `claims/`、`owner.json` | 不要手工删除 claim |

### 5.2 为什么没有调度服务器

- 提交端只写共享目录，不需要知道哪台 Worker 空闲；
- Agent 直接扫描共享目录并竞争 claim；
- TUI 和 Web 只是同一目录协议的客户端；
- 停掉 Web/API 不影响 Agent、任务或日志；
- 唯一需要保证的是共享文件系统的原子性、可见性和时钟。

---

## 6. `DW_ROOT` 里到底写了什么

<figure>
  <img src="assets/manual/03-directory-growth.svg" alt="目录生长图：提交、认领、启动、完成、重试五个阶段新增的文件" width="100%">
  <figcaption>图 3：目录随任务生命周期生长。青色是本阶段新增或更新。</figcaption>
</figure>

完整目录结构：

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
│       │       │   ├── stdout.log
│       │       │   ├── stderr.log
│       │       │   └── agent.jsonl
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
│       └── logs/agent.log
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

关键文件谁写、什么时候写：

| 文件 | 写入者 | 时机 | 作用 |
| --- | --- | --- | --- |
| `spec.json` | 提交端 | 提交时 | 不可变的 TaskSpec |
| `state.json` | 提交端 / Agent / 回收器 | 每次状态变化 | 唯一权威任务状态 |
| `attempt.json` | Agent | 认领时 | 固化 Worker、资源、cwd、argv |
| `start.json` | Agent | 启动授权前 | 执行计数与启动身份 |
| `process-status.json` | wrapper | 子进程结束时 | 绑定 attempt/token 的退出状态 |
| `completion.json` | Agent / 恢复器 | 终态写回 | 本次 Attempt 的最终结果 |
| `final.json` | Agent / 恢复器 | 任务成功 | 只引用获胜 Attempt |
| `owner.json` | Agent | 认领时 | claim token 与 Worker session |
| `heartbeat.json` | Agent | 周期性 | 资源、状态、活跃 Attempt |
| `control.json` | 控制端 | 运维操作 | RUN / DRAIN / STOP |
| `events/` | 各写入者 | 状态变化 | 不可变审计事件 |

!!! danger "不要手工修改权威 JSON"
    `state.json`、`session.json`、`owner.json` 不是普通配置文件。手工改会破坏 fencing 与恢复逻辑；需要操作时使用 `dw` 命令。

!!! question "能直接删 `tasks/` 吗？"
    不建议。任务、Attempt、日志是审计证据；需要清理时先归档并停止相关 Agent。当前版本没有内置的保留期清理命令。

---

## 7. 状态与失败语义

<figure>
  <img src="assets/manual/04-state-machine.svg" alt="任务与 Attempt 状态机：QUEUED、RUNNING、RETRY_WAIT、SUCCEEDED、FAILED、CANCELLING、CANCELLED" width="100%">
  <figcaption>图 4：Task 决定是否再跑；Attempt 记录一次执行。</figcaption>
</figure>

### 7.1 Task 状态

| 状态 | 含义 | 还会自动跑吗 |
| --- | --- | --- |
| `QUEUED` | 已发布，等待认领 | 会 |
| `RUNNING` | 有活跃 Attempt | 不会重复认领 |
| `RETRY_WAIT` | 失败后等待退避 | 到点会 |
| `CANCELLING` | 正在终止进程组 | 不会 |
| `SUCCEEDED` | 成功 | 不会 |
| `FAILED` | 不可重试或次数耗尽 | 不会，需人工 retry |
| `CANCELLED` | 用户取消 | 不会 |

### 7.2 Attempt 状态

`CLAIMED`、`RUNNING`、`SUCCEEDED`、`FAILED`、`LOST`、`CANCELLED`、`REJECTED`。

- `LOST`：claim 过期回收，执行者已不可信；
- `REJECTED`：认领后的本地准入失败（如 cwd 不可用、资源条件变化）；
- 失败 Attempt 永久保留；成功时最多只有一个获胜 Attempt。

### 7.3 默认自动重试哪些失败

| 失败原因 | 默认自动重试 | 说明 |
| --- | --- | --- |
| `NONZERO_EXIT` | 是 | 命令非零退出 |
| `OOM` | 是 | stderr 命中受支持的显存不足特征 |
| `WORKER_LOST` | 是 | claim 心跳过期或监督丢失 |
| `TIMEOUT` | 是 | 超过 `--timeout` |
| `AGENT_SHUTDOWN` | 是 | Agent 正常关闭时中止 |
| `RESULT_INVALID` | 否 | 结果缺失或格式错误 |
| `LAUNCH_ERROR` | 否 | 可执行文件、权限或环境错误 |
| `CWD_UNAVAILABLE` | 否 | 共享路径缺失或挂载不一致 |
| `LOCAL_ADMISSION_FAILED` | 否 | 认领后资源条件变化 |

默认在 `OOM`、`WORKER_LOST` 后优先更换 Worker。可用 `--retry-on` 和 `--prefer-different-worker-on` 覆盖；用 `none` 清空。

### 7.4 `dw-run` 的退出码

`dw-run` 返回**任务**的退出状态，不是 `dw` 自己的状态：

| 情况 | 返回码 |
| --- | --- |
| 任务成功 | `0` |
| 任务非零退出 | 子进程退出码（1–255） |
| 任务被信号终止 | `128 + 信号值`，例如 `SIGTERM` → `143` |
| 任务被取消 | `130` |
| 参数/配置错误 | `2` |

`dw agent status`：运行中 `0`，未运行 `1`，错误 `2`。

---

## 8. 故障与恢复

<figure>
  <img src="assets/manual/05-failure-recovery.svg" alt="故障恢复三条路径：Agent 失联、任务失败或超时、取消或正常关停" width="100%">
  <figcaption>图 5：三条恢复路径。重点是清理旧进程、验证旧执行、创建新 Attempt。</figcaption>
</figure>

### 8.1 Agent 崩溃或失联

1. Agent 进程消失，心跳停止；
2. wrapper 发现 watchdog 管道 EOF 或脉冲超时；
3. wrapper 终止整个任务进程组；
4. wrapper 写 `process-status.json`（绑定 attempt/token）；
5. claim 心跳超过 `--claim-stale-seconds` 后，回收器把 claim rename 到 `archive/`；
6. Attempt 记为 `LOST`，任务按 `retry_on` 重试，`WORKER_LOST` 默认优先换 Worker。

恢复不是瞬时的。最坏延迟大致为：

```text
wrapper watchdog + claim stale + Agent 扫描周期 + 文件系统可见性
```

所以 `--claim-stale-seconds` 必须覆盖 `--wrapper-watchdog-seconds` 和清理宽限。启动时可以先用默认值，不要为了“快点恢复”把 claim stale 设得比存储故障时间还短。

### 8.2 任务失败或超时

- `NONZERO_EXIT`：检查 stderr 和退出码；
- `OOM`：提高 `-m`、降低 batch 或更换设备；
- `TIMEOUT`：检查是否挂起，调整 `-t`；
- `RESULT_INVALID`：修正结果路径、格式或字段；
- 重试进入 `RETRY_WAIT`，指数退避后创建新 Attempt；旧日志保留。

### 8.3 取消和正常关停

```bash
dw task cancel <task-id> --reason "superseded"
dw agent stop
```

取消的顺序是故障安全的：

1. 先把任务提交为终止状态（运行中为 `CANCELLING`，未运行为终态）；
2. 再原子发布 `control/cancel.json`；
3. 执行端向任务进程组发 `SIGTERM`，等待 `--terminate-grace`，必要时 `SIGKILL`。

人工重试的顺序相反：先删除取消标记，再把状态改为 `QUEUED`。因此不会出现“已取消但还能被认领”或“已重新排队但旧取消标记杀掉新 Attempt”的组合。

### 8.4 恢复边界

当前**不保证**：

- 网络分区或共享存储分区期间的 exactly-once 执行；
- 自动修复损坏的 `state.json` / `session.json`；
- 事件日志发布失败后的自动恢复；
- 清理主动脱离进程组、交给外部调度器的子进程。

fencing 能防止过期 session 和 claim 写回权威状态，但不能把不可靠的共享存储变成分布式事务系统。

---

## 9. 观察与排障

### 9.1 看任务

```bash
dw task list
dw task show <task-id>
dw task show <task-id> --json
dw task logs <task-id> --stream stdout -f
dw task logs <task-id> --stream stderr -f
dw task logs <task-id> --stream agent -f
dw task logs <task-id> --stream agent --attempt-id <attempt-id>
```

重试历史要显式指定 Attempt ID，否则默认读当前或最近一次。

### 9.2 看 Worker 和队列

```bash
dw worker list
dw worker show <worker-id>
dw summary
dw events --limit 200
dw queue doctor
```

### 9.3 TUI 与 Web（可选）

```bash
dw console          # 直接读共享目录，不依赖 API
dw web              # 默认 127.0.0.1:8765
```

TUI 提供 Tasks、Workers、Attempts、Logs 视图，可提交、取消和重试任务；退出 TUI 不会停止 Agent 或任务。

Web/API 绑定非 loopback 地址时必须配置 Bearer token：

```bash
dw web -H 0.0.0.0 --token "$DW_API_TOKEN"
```

### 9.4 五步诊断

```text
1. dw task show <task-id>                  # 状态、failure_reason、Attempt
2. dw task logs <task-id> --stream agent   # 启动、授权、信号、超时事件
3. dw worker list                          # Agent 是否在线、是否 DRAIN
4. dw events --limit 200                   # 状态变化时间线
5. dw queue doctor                         # 存储语义与时钟
```

### 9.5 常见问题

| 现象 | 最可能原因 | 处理 |
| --- | --- | --- |
| 一直 `QUEUED` | 没有在线 Agent、queue/label 不匹配、资源不足 | `dw worker list`、`dw summary`；检查 `--queue`、`--require-worker-label`、`--forbid-worker` |
| Agent 在线但不认领 | `control.json` 是 DRAIN/STOP | `dw worker control <id> run` |
| `LAUNCH_ERROR` | 解释器不存在、权限、PATH 不一致 | 在目标 Worker 上用相同绝对路径验证 |
| `CWD_UNAVAILABLE` | 项目路径未在所有 Worker 同路径挂载 | 修复挂载，不要改 `--cwd` 到私有目录 |
| `OOM` | 显存不足 | 提高 `-m`、降 batch、换设备 |
| `RESULT_INVALID` | 结果没写到 `DW_OUTPUT_DIR` 或字段不匹配 | 检查结果契约与 `output/` |
| 日志为空 | 命令还没启动或写到了别处 | 看 `agent.jsonl` 的 `process_started`；确认 stdout 未被程序重定向 |
| 任务被“误杀” | watchdog 认为 Agent 失联 | 检查 Agent 是否卡死、心跳是否正常；不要把 watchdog 设得过短 |
| 权限拒绝 | 组/umask/NFS 映射不一致 | 按“权限与目录准备”检查 |
| 时钟偏差超限 | 未运行 NTP/chrony | 修复时间同步后重新 `dw queue doctor` |

---

## 10. 运维要点

### 10.1 日常

```bash
dw summary
dw worker list
dw agent status
dw agent logs -f
```

### 10.2 维护窗口

1. `dw worker control <id> drain`，让现有任务跑完；
2. `dw agent stop`，等待退出；
3. 升级代码并重新安装；
4. `dw agent start`；
5. 检查 `dw summary` 与 `dw queue doctor`。

不要删除 `DW_ROOT` 来“重置”。需要清理旧数据时先归档；`archive/` 保存被回收的 claim 和 session 证据。

### 10.3 安全

- Web/API 默认只监听 loopback；对外开放必须配 Bearer token；
- 共享目录使用专用组，权限 `2770/0660`；
- 任务环境变量会写入 `spec.json`，不要放密钥；
- Agent 只信任共享目录中的 session 与 token，不信任旧进程；
- 所有主机保持时间同步。

---

## 11. 速查

### 11.1 常用命令

| 目的 | 命令 |
| --- | --- |
| 安装 | `./install-distributedworker` |
| 初始化 | `dw init -r /shared/dw` |
| 存储自检 | `dw queue doctor` |
| 启动 Agent | `dw agent start` |
| 查看 Agent | `dw agent status` / `dw agent logs -f` |
| 停止 Agent | `dw agent stop` |
| 提交 CPU | `dw-run -c 4 -M 8GiB -- python train.py` |
| 提交 GPU | `dw-run -g -m 12GiB -t 12h -- python train.py` |
| 后台提交 | `dw-run -d -- python evaluate.py` |
| 查看任务 | `dw task list` / `dw task show <id>` |
| 跟日志 | `dw task logs <id> -f` |
| 取消 | `dw task cancel <id> --reason "..."` |
| 人工重试 | `dw task retry <id>` |
| TUI | `dw console` |
| Web | `dw web` |
| 汇总 | `dw summary` |
| 事件 | `dw events --limit 200` |

### 11.2 文件位置

| 内容 | 位置 |
| --- | --- |
| 任务规范 | `tasks/<task-id>/spec.json` |
| 任务状态 | `tasks/<task-id>/state.json` |
| 某次执行 | `tasks/<task-id>/attempts/<n>-<attempt-id>/` |
| 任务日志 | `attempts/.../logs/{stdout,stderr,agent}` |
| 任务输出 | `attempts/.../output/`（程序应写 `DW_OUTPUT_DIR`） |
| 认领证据 | `claims/<task-id>.claim/owner.json` |
| Worker 心跳 | `workers/<worker-id>/heartbeat.json` |
| Agent 日志 | `workers/<worker-id>/logs/agent.log` |
| 历史事件 | `events/` |

### 11.3 相关文档

- [命令总表](user-guide/commands.md)
- [命令行参考](user-guide/cli.md)
- [工作目录、日志与输出](user-guide/paths-and-output.md)
- [共享文件系统架构](architecture/shared-filesystem.md)
- [故障与恢复](architecture/failure-recovery.md)
- [运行与维护](operations/operations.md)
- [安全](operations/security.md)

---

## 12. 当前边界（避免误用）

- 每个任务最多一张 GPU；多卡训练不在当前调度模型内；
- 不提供 DDP、gang scheduling、跨 Worker 资源预留；
- `--cpu` / `--ram` / `--gpu-memory` 是**准入声明**，不是 cgroup 硬限制；
- 任务标准输入固定 `/dev/null`，不能交互；
- 不保证网络分区或共享存储分区期间的 exactly-once；
- 不要手工编辑权威 JSON，也不要把 `DW_ROOT` 放到不支持原子 rename / 排他 mkdir 的文件系统上；
- Web/API 是可选的观察与控制适配器，不是调度器。
