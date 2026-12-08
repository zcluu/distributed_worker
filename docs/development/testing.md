# 测试

终端闭环是发布门槛。TUI 和 Web/API 的通过不能替代 Agent、共享目录和真实子进程的验证。

## 测试分层

| 层级 | 目标 | 环境要求 |
| --- | --- | --- |
| 单元测试 | TaskSpec、原子写入、锁、队列状态与 CLI 参数 | 本地临时目录 |
| 集成测试 | API 与文件队列使用同一事实源 | 本地临时目录 |
| 终端 E2E | Agent 子进程、提交、日志、取消、超时和重试 | Linux 进程语义 |
| 故障注入 | Agent 崩溃、wrapper 清理、claim 回收与重启 | Linux 进程语义 |
| NFS 测试 | 目标挂载上的 rename、mkdir 和跨进程 claim | 显式共享路径 |
| GPU 测试 | NVML、单卡分配、CUDA 进程执行 | 空闲 NVIDIA GPU |
| UI 测试 | TUI 交互、Vue 组件、REST 和静态资源 | 对应可选依赖 |

## 默认测试

```bash
python -m pytest -q
```

默认排除需要特定硬件或共享挂载的 `gpu` 和 `nfs` 标记。还应执行静态质量检查：

```bash
ruff check src tests scripts
mypy src/distributed_worker
python -m compileall -q src
```

## 终端与故障测试

```bash
python -m pytest -q -m terminal
python -m pytest -q -m fault
```

关键断言包括：

- `cwd` 与环境变量在真实子进程中正确；
- `dw-run` 强制 `--` 边界并精确保留子进程 argv；
- `dw agent start|stop|status|logs` 后台生命周期、幂等启动和 STOP 后重启正确；
- `dw summary` 与共享 Worker/Task 状态一致；
- stdout、stderr 和 agent 日志分别落盘；
- CLI、TUI、Web 提交均在共享目录产生可读取的 `spec.json`；
- TUI 和 Web 的 Worker 视图显示当前任务名称与 ID；
- CLI、TUI、Web 的取消和重试均通过文件队列状态机生效；
- Worker 的 `RUN`、`DRAIN`、`STOP` 通过共享控制文件生效，且 DRAIN 不认领新任务；
- 每次重试使用不同 Attempt 目录；
- `dw run` 能跨重试跟随日志；
- 取消和超时清理整个进程组；
- OOM、无效结果和启动错误分类正确；
- Agent 强制退出后旧任务进程被 wrapper 终止；
- 用户命令在启动记录持久提交前不会执行；
- Agent 写回中断后，wrapper 的身份绑定结果可恢复且不会重复执行成功任务；
- claim 过期后其他 Worker 能够恢复任务；
- Agent 正常重启记录 `AGENT_SHUTDOWN`。

终端闭环不启动 Web/API，必须独立通过后，才能把 TUI 与 Web 结果计入发布验收。

## NFS 测试

必须指定一个仅供测试使用、允许测试删除其子目录的共享根：

```bash
export DW_NFS_TEST_ROOT=/shared/distributedworker-tests
python -m pytest -q -m nfs
```

测试在该根目录下创建随机隔离目录，并验证两个独立进程同时认领同一任务时只有一个成功。

!!! danger "目录范围"
    `DW_NFS_TEST_ROOT` 不得指向生产 `DW_ROOT`，也不得指向共享挂载根或其他包含业务数据的宽泛目录。

## GPU 测试

指定支持 CUDA 的任务解释器：

```bash
export DW_GPU_TEST_PYTHON=/shared/environments/cuda/bin/python
python -m pytest -q -m gpu
```

运行前确认测试主机存在可用 GPU，且不会干扰其他工作负载。稳定接口以单 GPU E2E 为必须项；任何实验性多卡测试不构成当前产品承诺。

## 文档构建

```bash
python -m pip install --requirement requirements-docs.txt
mkdocs build --strict
```

`--strict` 会把无效导航、断链和构建警告视为失败。Pull Request 必须通过 GitHub Actions 文档构建；默认分支构建成功后由同一工作流部署 GitHub Pages。

## 发布验收

发布前至少保存以下证据：

1. 代码静态检查结果；
2. 默认 pytest 结果；
3. terminal 与 fault 测试结果；
4. 目标生产挂载的 NFS 测试结果；
5. 支持 GPU 时的单卡 E2E 结果；
6. TUI 自动化交互，以及 Web/API 的组件、构建与 ASGI 集成检查；
7. `mkdocs build --strict` 结果；
8. 新环境执行一键安装和 quickstart 的结果。

公开发布还必须执行：

```bash
bash scripts/test_installer.sh
python scripts/check_public_tree.py
python scripts/verify_release.py
```

安装器契约测试验证功能组合、命令链接和 post-install doctor。公共树检查拒绝常见凭据、本机路径、私网地址和具体设备标识。发布验证器构建 Vue 前端、检查 wheel 内容，并在隔离环境安装完整 wheel 后验证全部命令、Web 静态资源和队列 doctor。

服务器发布验收不启动图形浏览器。Web 页面通过 Vue 组件测试、TypeScript/Vite 生产
构建以及 ASGI 层的 API、认证和静态资源测试验证。
