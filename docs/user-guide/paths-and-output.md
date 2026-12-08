# 工作目录、日志与输出

## 执行目录

每个任务必须保存一个规范化绝对 `cwd`：

1. 未传 `--cwd` 时，使用提交端当前目录的解析结果；
2. 传入 `--cwd` 时，提交端展开并解析该路径；
3. 提交前确认路径存在且为目录；
4. Worker 启动前再次验证同一绝对路径；
5. Worker 以该目录作为子进程工作目录，不推测项目根目录。

```bash
dw run -C /shared/projects/example -- python scripts/train.py
```

所有 Worker 必须以相同绝对路径看到项目。若路径在认领主机不可用，本次 Attempt 记录 `CWD_UNAVAILABLE`，不会在其他目录降级执行。

## Attempt 目录

每次认领都会创建独立 Attempt。重试不会覆盖先前日志或输出：

```text
$DW_ROOT/tasks/<task-id>/attempts/<number>-<attempt-id>/
├── attempt.json
├── start.json
├── process-status.json
├── completion.json
├── logs/
│   ├── stdout.log
│   ├── stderr.log
│   └── agent.jsonl
└── output/
```

| 路径 | 内容 |
| --- | --- |
| `attempt.json` | Worker、资源、cwd、时间、退出码和失败原因 |
| `start.json` | 用户命令启动前持久提交的 Attempt 身份与执行计数 |
| `process-status.json` | wrapper 写入并绑定 Attempt/claim 身份的子进程状态 |
| `completion.json` | Agent 或恢复器提交的终态快照 |
| `stdout.log` | 任务标准输出原始流 |
| `stderr.log` | 任务标准错误原始流 |
| `agent.jsonl` | 启动、心跳、信号、超时和报告事件 |
| `output/` | 本次 Attempt 专属结果目录 |

任务程序应把 checkpoint、指标和其他结果写入 `DW_OUTPUT_DIR`。固定写入项目内同一路径的程序仍可能在不同任务之间互相覆盖。

## 注入环境变量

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

示例：

```python
import os
from pathlib import Path

output_dir = Path(os.environ["DW_OUTPUT_DIR"])
output_dir.mkdir(parents=True, exist_ok=True)
(output_dir / "metrics.json").write_text('{"accuracy": 0.91}\n', encoding="utf-8")
```

## 占位符

命令参数和任务环境变量可以使用：

```text
{task_id} {attempt_id} {attempt_no} {attempt_dir} {output_dir} {gpu_ids}
```

占位符由 Agent 在启动前逐项替换，不经过 shell：

```bash
dw run --env RUN_DIR={output_dir} -- python train.py --output {output_dir}
```

结果路径必须解析到当前 Attempt 的 `output/` 内。可使用
`{output_dir}/result.json`，也可使用相对于 `DW_OUTPUT_DIR` 的
`results/metrics.json`。绝对路径、`..` 和 `{attempt_dir}` 结果路径会在提交时被
拒绝，避免重试覆盖 Attempt 元数据或其他任务文件。

## 结果契约

普通命令默认不要求结果文件，退出码为零即可成功。需要验证业务结果时显式声明契约：

```bash
dw run \
  --result-path '{output_dir}/result.json' \
  --result-format json \
  --result-equals 'status="ok"' \
  --result-nonempty metrics.values \
  -- python evaluate.py
```

`--result-equals PATH=JSON` 比较点分字段路径与 JSON 值；`--result-nonempty PATH`
要求字段存在且为真值。两者可重复，并且只能用于 JSON 结果。必需结果缺失、JSON
无效或检查不满足时，Attempt 记录 `RESULT_INVALID`。`--result-optional` 允许结果
缺失，但不会忽略已存在文件的格式错误。

## 查看日志

```bash
dw task show <task-id>
dw task logs <task-id> --stream stdout
dw task logs <task-id> --stream stderr --follow
dw task logs <task-id> --stream agent --attempt-id <attempt-id>
```

默认读取当前或最近 Attempt。审计重试历史时应显式指定 Attempt ID。

TUI 的 Tasks/Attempts/Logs 视图和 Web 任务详情展示相同三类日志及路径。日志位置由
Attempt 在认领时确定并写入 `attempt.json`，不由执行脚本自行选择，也不依赖任务在哪
台 Worker 上运行。

## Agent 日志

后台 Agent 的固定日志路径为：

```text
$DW_ROOT/workers/<worker-id>/logs/agent.log
```

使用 `dw agent logs` 读取，使用 `dw agent logs -f` 持续跟随。Agent 重新启动时继续
追加该文件。任务自身的 stdout、stderr 和监督事件始终保存在对应 Attempt 目录，
不会写入 Agent 总日志。

## 进程输入与资源边界

任务标准输入固定为 `/dev/null`，执行命令不能等待交互输入。可执行文件解析使用
Agent 启动时继承的环境和 `PATH`，不是提交终端的本地虚拟环境；跨服务器部署应使用
一致的共享绝对解释器路径，或确保各 Agent 的环境完全一致。

`--cpu`、`--ram` 和 `--gpu-memory` 是调度准入声明。Agent 用它们避免本地资源过量
认领，但不会创建 cgroup 或对任务进程施加硬资源上限。
