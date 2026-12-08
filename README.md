# DistributedWorker

DistributedWorker 是一个以终端为核心、由共享文件系统协调的多服务器实验执行器。多台服务器通过同一个 `DW_ROOT` 注册 Worker、发布任务、竞争认领、保存日志并恢复故障，不依赖常驻数据库、消息队列或 HTTP 调度服务。

当前稳定执行模型面向 CPU 任务和单进程单 GPU 任务。多节点训练、DDP、gang scheduling 和跨 Worker 资源协同不属于本版本的公开接口。

## 工作原理

```text
dw run ----------------+
Worker Agent A --------+--> shared DW_ROOT <--+-- dw console
Worker Agent B --------+                      +-- optional Web/API
Worker Agent C --------+
```

- CLI 直接向共享目录原子发布任务；
- Agent 通过共享目录注册、写入心跳并认领任务，不调用 API；
- `mkdir`、原子 rename、文件锁、Worker session 和 claim token 共同约束认领与状态写回；
- Agent 监督 wrapper 的本机匿名管道失联时，wrapper 会终止任务进程组；PID 与进程创建时间作为额外检查；
- 每次执行使用独立 Attempt 目录，重试不会覆盖旧日志或结果；
- TUI 与 Web/API 读取同一事实源，可以按需启动和停止。

所有服务器必须以相同绝对路径访问共享队列和项目目录。

## 安装

需要 Python 3.12 或更高版本。在源码目录执行：

```bash
./install-distributedworker
```

安装器默认安装终端核心、TUI 和 Web/API，在用户数据目录创建隔离环境，并运行文件系统自检。它不安装 PyTorch、CUDA Toolkit 或任务项目依赖。

默认位置：

```text
environment: ${XDG_DATA_HOME:-$HOME/.local/share}/distributedworker/venv
commands:    ${XDG_BIN_HOME:-$HOME/.local/bin}
```

仅安装核心功能：

```bash
./install-distributedworker --extras core
```

查看全部安装选项：

```bash
./install-distributedworker --help
```

## 初始化

首次使用时，在任意一台能够访问共享挂载的服务器初始化队列：

```bash
dw init -r /shared/distributedworker
```

该命令建立目录协议、验证共享存储与时钟门禁，并将根目录写入用户配置。只有
`dw init` 会创建队列；其他 CLI 命令、TUI、Web/API 和 Agent 都会拒绝缺失、不完整或
schema 不兼容的根目录，不会隐式创建或修复。配置文件已存在时，确认需要替换后使用
`--force`。

在每台服务器上验证同一个挂载：

```bash
dw -r /shared/distributedworker queue doctor
```

`queue doctor` 检查原子 JSON、同挂载目录 rename、排他目录创建、内核文件锁和本机相对共享存储的时钟偏差。默认允许的最大估算偏差为 5 秒；Agent 启动时执行同一时钟门禁，超限时拒绝注册和认领。生产环境还必须通过 NTP 或 chrony 保持所有服务器时间同步。

## 启动 Agent

初始化后，每台 Worker 服务器只需运行：

```bash
dw agent start
```

限制本机可供调度的设备和并发数：

```bash
dw agent start -g 0,1 -x 2
```

Agent 直接在共享目录注册。Web/API 是否运行不会影响 Worker 上线、任务认领或执行。
前台诊断时可运行 `dw agent`；日常状态、日志与停止分别使用
`dw agent status`、`dw agent logs -f` 和 `dw agent stop`。

## 提交任务

在所有 Worker 都能以相同路径访问的项目目录中提交 CPU 任务：

```bash
cd /shared/projects/example
dw-run -c 4 -M 8GiB -- python train.py --epochs 20
```

提交单 GPU 任务：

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

`--` 后的内容作为 argv 数组执行，不经过 shell。未指定 `-C/--cwd` 时使用提交端当前目录的绝对路径。任务应将 checkpoint 和结果写入 Agent 注入的 `DW_OUTPUT_DIR`。

需要业务结果校验时，可直接使用完整 launcher 契约：

```bash
dw-run \
  --retry-on NONZERO_EXIT \
  --retry-on WORKER_LOST \
  --result-path '{output_dir}/result.json' \
  --result-format json \
  --result-equals 'status="ok"' \
  --result-nonempty metrics \
  -- python evaluate.py
```

结果路径只能位于当前 Attempt 的 `output/` 内。等待模式返回任务退出状态；信号退出
使用 shell 约定，例如 `SIGTERM` 返回 `143`。

后台提交与管理：

```bash
dw-run -d -- python evaluate.py
dw summary
dw task list
dw task show <task-id>
dw task logs <task-id> -f
dw task cancel <task-id> --reason "superseded"
```

## TUI

```bash
dw console
```

TUI 直接读取共享目录，不依赖 API。它提供 Tasks、Workers、Attempts 和 Logs
视图，可提交 CPU/单 GPU 任务，并可取消或重试任务。Workers 视图显示在线状态、
资源和当前任务，也可通过共享控制文件恢复、排空或停止 Worker。退出 TUI 不会停止
Agent 或任务。

## Web 与 API

```bash
dw web
```

默认地址：

- Web 控制台：`http://127.0.0.1:8765/`
- OpenAPI：`http://127.0.0.1:8765/api/v1/docs`

绑定非 loopback 地址时必须配置 Bearer token：

```bash
dw web -H 0.0.0.0 --token "$DW_API_TOKEN"
```

Web/API 可以在任何能够访问 `DW_ROOT` 的服务器启动。停止或迁移该服务不影响 Agent 和任务。

## 共享目录权限

生产部署应使用专用 Unix 组，并在所有服务器保持一致的 UID/GID 映射：

```bash
sudo groupadd --force distributedworker
sudo install -d -m 2770 -g distributedworker /shared/distributedworker
umask 0007
```

应在 `dw init` 前完成目录准备，并将提交用户和 Agent 服务账户加入该组。DistributedWorker 对新共享目录和文件分别强制 `2770` 与 `0660`，不依赖调用进程的 `umask`；任务 wrapper 以 `0007` 启动用户进程。服务管理器仍应将 `UMask=0007` 作为防御性默认值。已有对象不会被递归修改，升级前应单独审计旧权限。NFS 环境还需确认服务端导出权限、身份映射和 root-squash 策略与运行账户一致。

## 文档

完整文档从 [docs/index.md](docs/index.md) 开始，包含：

- [安装](docs/getting-started/installation.md)、[初始化](docs/getting-started/initialization.md)与[快速开始](docs/getting-started/quickstart.md)；
- [命令行参考](docs/user-guide/cli.md)与[工作目录、日志和输出](docs/user-guide/paths-and-output.md)；
- [共享文件系统架构](docs/architecture/shared-filesystem.md)与[故障恢复](docs/architecture/failure-recovery.md)；
- [TUI](docs/user-guide/tui.md)、[Web/API](docs/user-guide/web-api.md)、[运维](docs/operations/operations.md)和[安全](docs/operations/security.md)。

本地构建文档站：

```bash
python -m pip install --requirement requirements-docs.txt
mkdocs build --strict
```

默认分支的文档工作流会将同一站点发布到 GitHub Pages。

## 开发验证

```bash
ruff check src tests scripts
mypy src/distributed_worker
python -m pytest -q
bash scripts/test_installer.sh
python scripts/check_public_tree.py
python scripts/verify_release.py
mkdocs build --strict
```

真实共享存储和 GPU 验收需要显式测试环境，详见[测试文档](docs/development/testing.md)。
