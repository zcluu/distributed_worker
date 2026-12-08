# 参与开发

## 开发环境

```bash
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install --editable '.[dev]'
```

提交改动前执行：

```bash
ruff check src tests scripts
mypy src/distributed_worker
python -m pytest -q
python -m compileall -q src
mkdocs build --strict
```

发布相关改动还必须执行：

```bash
bash scripts/test_installer.sh
python scripts/check_public_tree.py
python scripts/verify_release.py
```

## 工程边界

改动应保持以下不变量：

- 共享目录是唯一事实源；
- Agent 注册、心跳和 claim 不依赖 HTTP；
- Web/API 可以随时关闭或迁移；
- TaskSpec 的 argv 不经过 shell；
- 每个 Attempt 使用独立日志和输出目录；
- 状态写入使用原子替换；
- claim 和锁使用目录创建原子性；
- session token 与 claim token 提供 fencing；
- 终端闭环测试先于 UI 能力验收；
- 稳定公开接口以单卡任务为边界。

## 代码变更

- 复用现有 domain、filesystem、agent 和 presentation 分层；
- 不在 TUI、Web 或 API 中复制队列状态机；
- 新增结构化数据时使用 Pydantic 模型和版本化 schema；
- 不手工拼接 JSON，不对共享文件进行并发 append；
- 为用户可见命令保留清晰长参数，并只添加无歧义短参数；
- 同一概念在所有命令中使用同一长参数；
- 任何协议改动都要补充恢复测试和迁移说明。

## 测试要求

测试范围应与风险对应：

- 解析或验证变更：单元测试；
- 文件队列变更：并发、异常中断和恢复测试；
- Agent 变更：真实子进程终端 E2E；
- GPU 调度变更：真实单 GPU 测试；
- API 变更：ASGI 集成测试和认证测试；
- TUI 变更：无交互驱动测试和关键按键测试；
- Web 变更：Vue 组件测试、生产构建、ASGI/API 与静态资源集成测试；
- 文档或导航变更：严格 MkDocs 构建。

## 文档规范

- 示例必须使用通用占位路径和匿名标识；
- 不提交用户名、内网地址、真实共享路径、GPU 标识或访问令牌；
- 命令示例必须与当前 `--help` 一致；
- 不把规划能力描述为已实现能力；
- 重要限制应在对应操作页面说明，而不是只写在设计文档；
- 所有内部链接必须通过 `mkdocs build --strict` 验证。

## Pull Request

Pull Request 应说明行为变化、协议影响、恢复风险和验证证据。涉及共享目录格式的改动必须明确兼容性策略；没有迁移方案时不得静默复用既有 schema 版本。
