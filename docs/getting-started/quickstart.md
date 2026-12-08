# 快速开始

本流程验证从共享目录初始化、Worker 注册、任务认领到日志读取的完整终端链路。Web/API 不参与该流程。

## 1. 初始化共享目录

在任意一台能够访问共享挂载的服务器执行：

```bash
dw init --root /shared/distributedworker
```

初始化操作应仅执行一次。随后将根目录写入当前用户配置，或在所有相关终端设置：

```bash
export DW_ROOT=/shared/distributedworker
```

确认共享文件系统语义：

```bash
dw queue doctor
```

## 2. 启动 Agent

在每台 Worker 服务器执行：

```bash
dw agent start
```

限制 Agent 只使用指定设备时：

```bash
dw agent start --gpus 0
```

另一个终端可以检查注册状态：

```bash
dw agent status
dw summary
```

## 3. 提交 CPU 任务

切换到所有 Worker 均可访问的项目目录，然后提交命令：

```bash
cd /shared/projects/example
dw-run -c 2 -M 2GiB -- python train.py --epochs 5
```

未指定 `--cwd` 时，提交端当前目录会被解析为绝对路径并写入任务。命令默认跟随 stdout 与 stderr，任务结束后返回对应状态。

## 4. 提交单 GPU 任务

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

Agent 仅在设备符合显存、利用率和独占要求时启动任务，并通过 `CUDA_VISIBLE_DEVICES` 将进程限制到分配的设备。

## 5. 后台提交与检查

```bash
dw-run -d -- python evaluate.py
dw task list
dw task show <task-id>
dw task logs <task-id> --follow
```

取消和显式重试：

```bash
dw task cancel <task-id> --reason "superseded"
dw task retry <task-id>
```

下一步应阅读[工作目录、日志与输出](../user-guide/paths-and-output.md)，确保实验产物写入 Attempt 专属目录。

结束本机后台 Agent：

```bash
dw agent stop
```

停止请求写入共享 Worker 控制文件，不通过 SSH 或 HTTP 下发命令。
