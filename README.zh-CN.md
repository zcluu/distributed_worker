# DistributedWorker

[English](README.md)

以终端为核心、由共享文件系统协调的多服务器实验执行器。多台服务器通过同一个 `DW_ROOT` 注册 Worker、发布任务、竞争认领、保存日志并恢复故障，不依赖数据库、消息队列或 HTTP 调度服务。

当前执行模型面向 CPU 任务和单进程单 GPU 任务。多节点训练、DDP、gang scheduling 和跨 Worker 资源协同不属于本版本的公开接口。

## 工作原理

```text
dw run ----------------+
Worker Agent A --------+--> shared DW_ROOT <--+-- dw console
Worker Agent B --------+                      +-- optional Web/API
Worker Agent C --------+
```

- CLI 直接向共享目录原子发布任务；
- Agent 通过同一目录注册、心跳并认领任务，不调用 API；
- `mkdir`、原子 rename、文件锁、Worker session 和 claim token 共同约束认领；
- Agent 的监督管道失联时，wrapper 终止任务进程组；
- 每次执行使用独立 Attempt 目录，重试不覆盖旧日志或结果；
- TUI 与 Web/API 读取同一事实源，可独立启停。

所有服务器必须以相同绝对路径访问队列和项目目录。

## 安装

需要 Python 3.12 或更高版本。在源码目录执行：

```bash
./install-distributedworker
```

安装器创建隔离环境，安装 CLI、TUI 和 Web/API，并运行文件系统自检。不安装 PyTorch、CUDA Toolkit 或任务项目依赖。

```text
environment: ${XDG_DATA_HOME:-$HOME/.local/share}/distributedworker/venv
commands:    ${XDG_BIN_HOME:-$HOME/.local/bin}
```

仅安装终端核心：

```bash
./install-distributedworker --extras core
```

查看全部选项：

```bash
./install-distributedworker --help
```

## 初始化

在任意一台能访问共享挂载的服务器初始化一次队列：

```bash
dw init -r /shared/distributedworker
```

只有 `dw init` 会创建队列。其他命令、TUI、Web/API 和 Agent 都会拒绝缺失、不完整或 schema 不兼容的根目录。配置已存在时使用 `--force` 替换。

在每台服务器上验证同一个挂载：

```bash
dw -r /shared/distributedworker queue doctor
```

`queue doctor` 检查原子 JSON、同挂载 rename、排他目录创建、内核文件锁和相对共享存储的时钟偏差。默认上限 5 秒，Agent 启动时执行同一检查。请用 NTP 或 chrony 保持服务器时间同步。

## 启动 Agent

每台 Worker 服务器运行：

```bash
dw agent start
```

限制设备与并发：

```bash
dw agent start -g 0,1 -x 2      # 两张卡，两个任务
dw agent start -G 2             # 每卡两个任务，不设总量上限
```

默认每张可见 GPU 运行一个任务。Web/API 是否运行不影响 Worker 注册、认领或执行。前台诊断使用 `dw agent`；日常使用 `dw agent status`、`dw agent logs -f` 和 `dw agent stop`。

## 提交任务

在所有 Worker 都能以相同路径访问的项目目录中提交：

```bash
cd /shared/projects/example
dw-run -c 4 -M 8GiB -- python train.py --epochs 20
```

单 GPU 任务：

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

结果校验：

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

结果路径只能位于当前 Attempt 的 `output/` 内。等待模式返回任务退出状态；信号退出遵循 shell 约定，例如 `SIGTERM` 返回 `143`。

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

TUI 直接读取共享目录，不依赖 API。提供 Tasks、Workers、Attempts 和 Logs 视图，可提交 CPU/单 GPU 任务，可取消或重试任务。Workers 视图显示状态、资源和当前任务，并可通过共享控制文件恢复、排空或停止 Worker。退出 TUI 不会停止 Agent 或任务。

## Web 与 API

```bash
dw web
```

- 控制台：`http://127.0.0.1:8765/`
- OpenAPI：`http://127.0.0.1:8765/api/v1/docs`

绑定非 loopback 地址时必须配置 Bearer token：

```bash
dw web -H 0.0.0.0 --token "$DW_API_TOKEN"
```

Web/API 可在任何能访问 `DW_ROOT` 的服务器启动，停止或迁移不影响 Agent 和任务。

## 共享目录权限

使用专用 Unix 组，并在所有服务器保持一致 UID/GID 映射：

```bash
sudo groupadd --force distributedworker
sudo install -d -m 2770 -g distributedworker /shared/distributedworker
umask 0007
```

在 `dw init` 前完成目录准备，并将提交用户和 Agent 服务账户加入该组。DistributedWorker 对新目录和新文件强制 `2770` 与 `0660`，不依赖调用进程的 `umask`；任务 wrapper 以 `0007` 启动。已有对象不会被递归修改，升级前应审计旧权限。NFS 环境还需确认导出权限、身份映射和 root-squash 策略。

## 文档

完整文档从 [docs/index.md](docs/index.md) 开始。本地构建：

```bash
python -m pip install --requirement requirements-docs.txt
mkdocs build --strict
```

默认分支的文档工作流会将站点发布到 GitHub Pages。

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
