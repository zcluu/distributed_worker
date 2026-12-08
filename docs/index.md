# DistributedWorker

DistributedWorker 是以终端为核心、由共享文件系统协调的多服务器实验执行器。它将任务提交、Worker 注册、资源认领、日志归档和故障恢复统一到一个共享目录中，不要求常驻数据库、消息队列或 HTTP 控制服务。

## 适用场景

- 多台 Linux 服务器挂载同一共享文件系统；
- 项目代码的绝对路径在各 Worker 上一致；
- 任务以独立进程执行，通常每个任务使用零张或一张 GPU；
- 操作者希望通过统一命令提交任务，而不是为每组实验维护分发脚本；
- Web 与 API 仅在需要观察或远程控制时按需启动。

## 核心模型

```text
Submit CLI -----------+
Agent on host A ------+--> shared DW_ROOT <--+-- TUI
Agent on host B ------+                      +-- optional Web/API
Agent on host C ------+
```

`DW_ROOT` 是唯一事实源。Agent 直接在该目录注册、写入心跳并竞争任务；CLI、
TUI 和 Web 的提交、取消、重试最终都写入同一文件队列。Web/API 只是按需启动的
HTTP 适配器，不向 Agent 下发指令。关闭 Web/API 不会影响任务执行。

## 主要入口

| 入口 | 用途 | 是否常驻 |
| --- | --- | --- |
| `dw agent start` | 后台注册 Worker、认领并监督任务 | 是 |
| `dw-run` / `dw run` | 参数化提交命令、跟随日志并返回任务退出状态 | 否 |
| `dw` | 查询、取消、重试和诊断 | 否 |
| `dw console` / `dw tui` | 终端交互式提交、观察与控制 | 按需 |
| `distributedworker-api` / `dw web` | 提供 Web 页面和 REST API | 按需 |

!!! note "单卡优先"
    当前用户工作流以每个任务最多一张 GPU 为主。任务间的并行由多台 Worker 和同一主机上的多个执行槽提供，不需要分布式训练控制面。

## 从这里开始

1. 阅读[安装](getting-started/installation.md)并在所有服务器安装相同版本。
2. 按[初始化与配置](getting-started/initialization.md)建立共享队列。
3. 完成[快速开始](getting-started/quickstart.md)中的终端闭环验证。
4. 生产使用前执行[测试](development/testing.md)中的共享文件系统检查。
