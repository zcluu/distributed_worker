# 运行与维护

## 部署检查清单

每台 Worker 上线前确认：

- 安装相同 DistributedWorker 版本；
- `DW_ROOT` 解析到同一共享目录；
- 项目代码在相同绝对路径可读；
- Worker 账户对队列目录具有读写和目录创建权限；
- GPU 主机上的 NVML、驱动和任务 Python 环境可用；
- 主机时钟已同步；
- `dw queue doctor` 在目标共享挂载通过。

`queue doctor` 返回的检查应全部为 `true`：

```text
atomic_json
directory_rename
exclusive_mkdir
kernel_file_lock
storage_clock
```

顶层 `clock` 记录 `source=shared_filesystem_mtime`、存储与本机 epoch、估算偏差、不确定度、允许阈值和通过状态。`estimated_skew_seconds` 为正表示本机时钟快于共享存储。默认阈值为 5 秒，可通过 `-k/--max-clock-skew-seconds` 收紧。Agent 启动时使用相同阈值执行门禁；不通过时不会注册或认领任务。每台服务器还应通过 `timedatectl`、`chronyc tracking` 或站点统一的监控系统持续确认时钟同步和偏移量。

## 运行 Agent

生产日常使用以后台命令启动并等待 Worker 心跳就绪：

```bash
dw agent start -g all -x 1
dw agent status
dw agent logs -f
```

前台诊断可运行 `dw agent -g all -x 1`。大规模或严格 SLA 部署也可由操作系统服务
管理器监督前台入口；服务必须设置固定账户、`DW_ROOT`、一致的 `umask` 和明确的停止
超时。不要同时使用内置后台模式和服务管理器启动同一 Worker ID。

共享队列建议归属于专用 Unix 组，并设置 setgid 目录位：

```bash
sudo groupadd --force distributedworker
sudo install -d -m 2770 -g distributedworker /shared/distributedworker
umask 0007
```

应在初始化前准备空的共享根。所有提交用户和 Agent 服务账户必须属于该组。DistributedWorker 对新共享目录和文件分别强制 `2770` 与 `0660`，任务 wrapper 以 `0007` 启动用户进程；服务管理器仍应显式设置 `UMask=0007`。所有服务器应使用一致的 UID/GID；NFS 环境还应核对导出权限、身份映射和 root-squash 策略。

升级不会递归修改已有对象。迁移旧队列前应在停止 Agent 和提交后审计目录 owner、group、setgid 位与文件模式，并按站点变更流程修复；不要对运行中的共享树执行递归 `chmod` 或 `chown`。

升级流程为：

1. 停止 Agent 并等待活跃任务完成或安全中断；
2. 更新软件包；
3. 运行 `dw queue doctor`；
4. 启动 Agent；
5. 通过 `dw worker list` 验证新 session 和版本。

不要在同一主机以相同 Worker ID 同时运行两个 Agent。注册协议会拒绝有效的重复 session，但这不应替代服务管理器的单实例约束。

## 容量与并发

`--max-tasks` 限制单个 Agent 同时监督的任务数。合理值取决于：

- Agent 可用 GPU 数量；
- CPU 和内存容量；
- 单个任务的资源声明是否准确；
- 同主机上不受 DistributedWorker 管理的工作负载。

单卡 Worker 的常见起点是并发数等于允许使用的 GPU 数；CPU-only Worker 可根据内存与 I/O 压力逐步提高。上线前使用代表性任务进行压力测试。

## Worker 维护

维护前先排空 Worker，等待 `active_tasks` 为空后再请求 Agent 自行退出：

```bash
dw worker control <worker-id> drain --reason "maintenance"
dw worker show <worker-id>
dw worker control <worker-id> stop --reason "maintenance"
```

维护完成后先恢复期望状态，再启动 Agent：

```bash
dw worker control <worker-id> run
dw agent start
```

这些命令不连接 Worker 主机，也不要求 Web/API 在线。

## 队列与标签

逻辑队列用于静态隔离工作类型：

```bash
dw agent -q training,evaluation
dw run -q evaluation -- python evaluate.py
```

Worker 标签用于表示稳定属性，例如站点或硬件角色。不要把瞬时资源状态编码为标签，实时 GPU 显存和利用率由 Agent inventory 负责。

## 日常检查

```bash
dw worker list
dw summary
dw task list --state RUNNING
dw task list --state RETRY_WAIT
dw events --limit 100
```

关注以下情况：

- Worker 长时间 `OFFLINE`；
- 任务持续停留在 `QUEUED`；
- 大量 `LOCAL_ADMISSION_FAILED`；
- 同一任务反复 `OOM` 或 `WORKER_LOST`；
- 队列根目录容量或 inode 接近上限；
- 共享文件系统延迟显著上升。

## 备份与保留

任务状态、日志和输出全部位于 `DW_ROOT`。备份必须保持任务目录内部一致性。推荐在暂停提交和 Agent 后生成存储快照，或使用共享存储自身的一致性快照能力。

当前目录协议保留所有 Attempt 和事件。清理策略应由管理员根据审计、复现和容量要求制定。在没有受支持的归档命令前，不要直接删除活跃任务、claim、lock 或 Worker session 文件。

## 共享存储故障

共享挂载不可用或变为只读时，应视为控制面故障：

1. 停止继续提交；
2. 避免同时在多个客户端手工修改队列；
3. 恢复存储并验证所有主机看到相同挂载；
4. 运行 `dw queue doctor`；
5. 检查 Worker 心跳、claims 和近期事件；
6. 再恢复正常调度。

不得通过建立本地同名目录来绕过共享挂载故障，否则各主机会形成互不一致的队列。
