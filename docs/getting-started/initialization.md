# 初始化与配置

## 队列初始化

共享队列根目录由 `DW_ROOT` 表示。该目录必须位于所有提交端、Worker，以及可选 Web/API 后端均能访问的共享挂载中。

```bash
dw init --root /shared/distributedworker
```

`dw init` 是唯一会建立版本文件和协议目录的入口。CLI 的其他命令、TUI、Web/API 和
Agent 都只接受已经完整初始化且 schema 兼容的 `DW_ROOT`，不会创建或修复队列。
校验失败时分别报告 `QUEUE_NOT_INITIALIZED`（根目录或 `VERSION` 不存在）、
`QUEUE_INCOMPLETE`（必需协议目录缺失）或 `QUEUE_SCHEMA_MISMATCH`（schema 不兼容）。

初始化还会运行存储与时钟门禁，并写入用户配置。默认最大估算时钟偏差为 5 秒，可
通过 `-k/--max-clock-skew-seconds` 设置更严格的站点阈值。Agent 启动时执行同一时钟
门禁，超限时拒绝注册和认领。若配置文件已存在，命令会拒绝覆盖；确认要替换当前
根目录配置后使用 `--force`。对不兼容 schema 的队列必须停止操作并先完成迁移。

```bash
dw init --root /shared/distributedworker --force
```

!!! warning "不要混用不同挂载"
    `DW_ROOT` 的临时目录、任务目录、claim 和锁必须位于同一个共享文件系统中。不要通过符号链接把其中一部分指向另一挂载。

## 根目录解析优先级

根目录使用统一名称 `-r/--root`。它可以放在 `dw` 全局参数位置，也可以放在对应子命令或叶子命令之后：

```bash
dw -r /shared/distributedworker task list
dw task list -r /shared/distributedworker
dw queue doctor -r /shared/distributedworker
```

解析顺序为：

1. 当前命令的 `--root`；
2. 环境变量 `DW_ROOT`；
3. 用户配置文件中的 `root`。

推荐在首次初始化时写入用户配置，使后续命令无需重复输入长路径。自动化环境可显式设置 `DW_ROOT`。

```toml
root = "/shared/distributedworker"

[agent]
gpu_selectors = ["all"]
max_concurrent_tasks = 1
accepted_queues = ["default"]

[agent.labels]
site = "primary"
```

默认配置位置遵循 XDG 规范：

```text
$XDG_CONFIG_HOME/distributedworker/config.toml
```

未设置 `XDG_CONFIG_HOME` 时使用：

```text
~/.config/distributedworker/config.toml
```

Agent 可通过 `--config` 选择其他 TOML 文件。

## 权限模型

建议为所有操作者和 Worker 建立专用 Unix 组：

- 队列根目录仅允许可信组读写；
- 共享项目目录对 Worker 至少可读、可进入；
- 需要生成结果时，任务应写入系统提供的 `DW_OUTPUT_DIR`；
- 启动 Agent 前设置合适的 `umask`，并保持所有主机一致；
- 不要通过全局可写目录部署生产队列。

通用部署示例：

```bash
sudo groupadd --force distributedworker
sudo install -d -m 2770 -g distributedworker /shared/distributedworker
umask 0007
```

应在 `dw init` 前准备空的共享根。将提交用户和 Agent 服务账户加入该组，并在重新登录后确认生效。DistributedWorker 对新共享目录和文件分别强制 `2770` 与 `0660`，不依赖调用进程的 `umask`；任务 wrapper 以 `0007` 启动用户进程，使任务在 setgid 输出目录中通常生成组可读写对象。服务管理器仍应将 `UMask=0007` 作为防御性默认值。已有对象不会被递归修改，升级前必须单独审计旧权限。所有服务器必须使用一致的 UID/GID 映射。NFS 部署还应验证导出权限、身份映射和 root-squash 策略。

## Agent 配置

| 配置键 | 命令行参数 | 含义 |
| --- | --- | --- |
| `agent.gpu_selectors` | `--gpus` | Agent 可以使用的 GPU 索引或设备标识 |
| `agent.max_concurrent_tasks` | `-x, --max-tasks` | 同一 Agent 的最大并发任务数 |
| `agent.accepted_queues` | `--queues` | Agent 接受的逻辑队列 |
| `agent.labels` | `--label KEY=VALUE` | Worker 调度标签 |

只有稳定部署项应写入配置。轮询、心跳和 stale 判定参数属于高级运维参数，调整时必须满足[故障与恢复](../architecture/failure-recovery.md)中的时间关系。
