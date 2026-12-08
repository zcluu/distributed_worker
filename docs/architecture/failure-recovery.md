# 故障与恢复

DistributedWorker 使用租约、不可变 Attempt 历史和进程组监督处理常见故障。恢复目标是避免重复提交脚本、避免遗留训练进程，并保证过期执行不能写回权威状态。

## 状态模型

任务状态：

```text
QUEUED -> RUNNING -> SUCCEEDED
   ^         |
   |         +-> RETRY_WAIT -> RUNNING
   |         +-> CANCELLING -> CANCELLED
   +---------------- FAILED (manual retry)
```

Attempt 状态包括 `CLAIMED`、`RUNNING`、`SUCCEEDED`、`FAILED`、`LOST`、`CANCELLED` 和 `REJECTED`。逻辑任务可以有多个 Attempt，但最多只有一个获胜 Attempt。

## 自动重试

默认可重试失败类型包括：

- `NONZERO_EXIT`：命令非零退出；
- `OOM`：stderr 命中受支持的显存不足特征；
- `WORKER_LOST`：claim 心跳过期；
- `TIMEOUT`：超过任务超时；
- `AGENT_SHUTDOWN`：Agent 正常关闭时中止执行。

重试使用指数退避，并受最大次数和最大延迟限制。`RESULT_INVALID`、`LAUNCH_ERROR`、`CWD_UNAVAILABLE` 等失败默认需要修正任务或环境后人工处理。

## Agent 正常停止

收到 `SIGTERM` 或 `SIGINT` 后，Agent：

1. 停止认领新任务；
2. 等待活跃任务直到 `--shutdown-grace-seconds`；
3. 请求仍在运行的 Attempt 停止；
4. 以 `AGENT_SHUTDOWN` 报告可重试失败；
5. 写入 `OFFLINE` Worker 心跳。

升级或维护时应优先发送 `SIGTERM`，并为正在保存 checkpoint 的任务配置足够宽裕的关闭等待时间。

## Agent 异常终止

任务进程由独立 wrapper 监督。Agent 为启动授权和监督心跳分别创建本机匿名管道。
wrapper 进程创建后先等待，不启动用户命令；Agent 只有在 `start.json`、Attempt、任务
状态和 claim owner 全部持久提交，并再次通过 session 与取消检查后，才发送启动授权。
因此 Agent 在启动提交窗口中断时，用户命令不会提前产生副作用，已提交的执行计数也
不会被后续恢复绕过。

用户命令启动后，Agent 持续向 watchdog 管道发送脉冲。wrapper 发现管道 EOF 或脉冲
超过时限后，会终止整个任务进程组。父 PID 与进程创建时间仍作为额外的父进程身份
检查，但不是唯一的失联信号。wrapper 退出时原子写入绑定 Task ID、Attempt ID、
attempt number 和 claim token hash 的 `process-status.json`。claim 回收器先验证这些
身份字段以及 owner 的当前 Worker session；被新 session 取代的旧 wrapper 结果不能
写回权威状态。仍属于当前 session 的结果若命令已经完成，则按正常结果契约提交成功
或失败，不把已完成任务误判为 `WORKER_LOST` 后重新执行。若 wrapper 因监督丢失清理了命令，则记录 `WORKER_LOST`
并按任务重试策略处理。

恢复并非即时发生。最坏延迟受 wrapper watchdog、claim stale 阈值、Agent 扫描周期和文件系统可见性共同影响。

## 取消与超时

取消操作先提交终止状态，再发布 `control/cancel.json`；取消正在运行的任务时，该状态
为 `CANCELLING`。执行端检测控制文件后向任务进程组发送 `SIGTERM`，等待
`--terminate-grace`，必要时再发送 `SIGKILL`。人工重试采用相反的安全依赖顺序：先
删除取消标记，再把状态改为 `QUEUED`。超时采用相同的进程组清理机制，但失败原因
记录为 `TIMEOUT`。

若任务主动脱离进程组、在其他服务中启动工作或把任务交给外部调度器，DistributedWorker 无法保证清理这些外部进程。

## 锁和 session 恢复

任务和 Worker 临界区由共享文件系统上的内核文件锁保护；锁文件本身不保存 owner
元数据。进程身份由 Worker registration/session 记录的主机、PID、进程创建时间和
session token 表示，Attempt 租约则由 claim owner 中的 Worker session、claim token
及心跳文件 mtime 表示：

- 同主机 Worker 注册可结合 PID 与进程创建时间识别仍存活的旧 Agent；
- claim 仅在其 recovery timeout 过期后保守回收，不依赖跨主机进程探测；
- claim 回收以 rename 归档，保留故障证据；
- session token 不匹配的旧 Agent 无权认领任务或写回 Attempt 状态。

所有主机必须运行时间同步服务。显著时钟漂移会延迟或提前 stale 判定。

## 故障分类与处理

| 原因 | 常见原因 | 建议处理 |
| --- | --- | --- |
| `NONZERO_EXIT` | 程序错误或输入无效 | 检查 stderr 和退出码 |
| `OOM` | 所需显存不足 | 增加 `--gpu-memory`、降低批量或更换设备 |
| `TIMEOUT` | `--timeout` 过短或任务挂起 | 检查 agent 日志并调整超时 |
| `RESULT_INVALID` | 结果缺失或格式错误 | 修正结果路径/格式和业务输出 |
| `WORKER_LOST` | 主机、Agent 或共享存储中断 | 检查 Worker 心跳和存储连接 |
| `LAUNCH_ERROR` | 可执行文件或权限错误 | 在目标 Worker 验证命令和环境 |
| `CWD_UNAVAILABLE` | 共享路径缺失或挂载不一致 | 修复所有 Worker 的同路径挂载 |
| `LOCAL_ADMISSION_FAILED` | 认领后资源条件变化 | 检查并发任务和外部 GPU 使用 |

诊断顺序：

```bash
dw task show <task-id>
dw task logs <task-id> --stream agent
dw task logs <task-id> --stream stderr
dw worker list
dw events --limit 200
dw queue doctor
```

## 当前边界与未来增强

以下能力不属于当前保证，应视为未来增强：

- 网络分区或共享存储分区期间的 exactly-once 执行；当前 fencing 防止过期 session 和
  claim 写回权威状态，但不能把不可靠的共享存储提升为分布式事务系统；
- 自动恢复已损坏的 `state.json`、`session.json` 等权威 JSON；当前行为是拒绝或报告
  无效数据，旧版 `QUEUED` 取消标记的定向协调不代表通用修复能力；
- 事件日志发布失败后的自动恢复；状态快照是权威数据，事件文件不应被视为状态提交的
  事务性副本；
- 次要 CLI 行为和易用性改进。这些改进不改变上述队列、fencing 与 watchdog 保证。
