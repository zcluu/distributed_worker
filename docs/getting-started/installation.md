# 安装

DistributedWorker 要求 Python 3.12 或更高版本。所有参与执行任务的服务器应安装相同的软件版本，并以能够读写共享目录、访问项目目录和 GPU 设备的账户运行。

## 一键安装

在源码目录执行安装脚本：

```bash
./install-distributedworker
```

安装完成后，应能直接调用：

```bash
dw --help
dw-run --help
distributedworker-run --help
distributedworker-agent --help
```

安装脚本在用户数据目录创建隔离环境，并把命令链接到用户可执行目录。默认安装终端核心、TUI 和 Web/API；不会安装任务自身使用的 PyTorch 或 CUDA 运行时。

默认隔离环境目录为：

```text
${XDG_DATA_HOME:-$HOME/.local/share}/distributedworker/venv
```

可通过环境变量选择安装方式：

```bash
./install-distributedworker -e core              # 仅终端核心
./install-distributedworker -e tui               # 核心与 TUI
./install-distributedworker -e api,tui           # 完整安装
./install-distributedworker --editable           # 源码开发安装
```

| 变量 | 用途 |
| --- | --- |
| `DW_PYTHON` | 指定 Python 3.12 或更高版本解释器 |
| `DW_INSTALL_DIR` | 等价于 `--install-dir`，覆盖托管虚拟环境目录 |
| `DW_BIN_DIR` | 等价于 `--bin-dir`，覆盖命令链接目录 |
| `DW_EXTRAS` | 等价于 `--extras`，选择 `core`、`api`、`tui` 或 `api,tui` |
| `DW_EDITABLE=1` | 使用 editable 模式安装当前源码 |
| `DW_FORCE=1` | 等价于 `--force`，允许安装器替换不兼容目标 |

默认命令目录为 `${XDG_BIN_HOME:-$HOME/.local/bin}`。该目录必须位于 `PATH` 中。

安装结束前，安装器会运行 `dw queue doctor`。设置 `DW_ROOT` 或传入 `--root` 时检查指定共享队列；未指定时检查自动创建的隔离临时目录。临时目录自检不能替代目标共享挂载上的生产验收。

## 使用 pip 安装源码

开发环境也可以直接使用可编辑安装：

=== "终端核心"

    ```bash
    python3.12 -m venv .venv
    . .venv/bin/activate
    python -m pip install --upgrade pip
    python -m pip install --editable .
    ```

=== "包含 Web/API"

    ```bash
    python3.12 -m venv .venv
    . .venv/bin/activate
    python -m pip install --upgrade pip
    python -m pip install --editable '.[api]'
    ```

=== "开发与测试"

    ```bash
    python3.12 -m venv .venv
    . .venv/bin/activate
    python -m pip install --upgrade pip
    python -m pip install --editable '.[dev]'
    ```

## NVIDIA 运行时

GPU Worker 需要满足以下条件：

- 主机已安装可用的 NVIDIA 驱动；
- 运行 Agent 的账户能够访问 GPU 设备；
- 任务所使用的 Python 环境已安装与驱动兼容的 CUDA 框架；
- NVML 能够读取设备状态。

DistributedWorker 负责选择和隔离 GPU，但不替任务安装 PyTorch、CUDA Toolkit 或项目依赖。任务命令应显式使用共享项目中可用的解释器或可执行文件。

## 验证安装

```bash
dw --help
dw -r /shared/distributedworker queue doctor
dw agent start
dw agent status
```

`queue doctor` 会验证队列目录，并检查原子 JSON 替换、同挂载目录 rename、独占 `mkdir`、内核文件锁和本机相对共享存储的时钟偏差。首次使用共享挂载时必须执行该检查。生产环境仍应使用 NTP 或 chrony 保持所有服务器时间同步。
