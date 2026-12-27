# codex-mcp

[English](./README.md)

零外部依赖的 Model Context Protocol（MCP）stdio 服务器与**共享本地守护进程**（`codex-mcpd`），底层直连常驻原生 OpenAI **`codex app-server`**（JSON-RPC 2.0 over `stdio://`）。

面向 **Claude Code**、**HappyClaw**、**Cursor**、**Zed** 等 MCP 宿主，提供零冷启动、零提示词注入的原生 Codex 编码、排障与独立代码审查能力，完整保留 Codex 原厂 harness、`AGENTS.md`、记忆、插件与 `remote_compaction`。

## 核心特性

- **共享本地守护进程（`codex-mcpd`）与自动拉起**：默认以透明 stdio 代理启动，通过 `0700` 私有目录中的 Unix 域套接字（`0600` 权限，按配置摘要 hash 隔离，路径超过 96 字节自动回退 `os.tmpdir()`）连接或原子拉起后台常驻 `codex-mcpd`。多个并发 MCP 客户端或子 Agent 共享**同一个**常驻 `codex app-server`，同时各自保持请求 ID、取消作用域与进度通知隔离；任一客户端意外断开时仅中止它自己的等待，正在执行的 Codex 回合不受影响，其他客户端可通过 `codex_status.active_turns` 接管、`steer` 并轮询至完成。无客户端且无活跃回合超过 `CODEX_MCP_DAEMON_IDLE_TTL_SEC`（默认 3600 秒）后自动退出，收到 `SIGTERM`/`SIGINT` 时同步落盘活跃回合。连接失败自动回退独立模式，也可通过 `CODEX_MCP_DAEMON=0`、`CODEX_MCP_STANDALONE=1` 或 `--standalone` 显式关闭守护进程模式。
- **常驻零冷启动 & 动态工作目录**：单个常驻 `codex app-server` 实例可跨任意项目仓库和 Git worktree（动态传入 `cwd`）并发服务多个线程，多轮续接无需重新启动进程。
- **双兼容 MCP Tasks**：同时支持标准 MCP Tasks（`capabilities.tasks`、`execution.taskSupport: "optional"`、`tools/call` 的 `params.task` 扩展、`tasks/result`、`tasks/list`、`tasks/get`、`tasks/cancel`）与 `io.modelcontextprotocol/tasks` 扩展（`resultType: "task"`）。支持的宿主在模型上下文外自动轮询（0 轮询 token）、经 `tasks/cancel` 映射 `turn/interrupt` 并自动唤醒主 Agent；老客户端无缝回退 `codex_control(action: "poll")`。
- **紧凑增量轮询 & 批量轮询**：
  - 运行中 `codex_control(action: "poll")` 默认省略完整 `commands`/`file_changes` 数组，仅返回计数摘要（`commands_count`、`commands_total`、`commands_failed`、`last_command`、`file_changes_count`、`events_cursor`）与近期事件；传入 `since_cursor` 仅返回增量事件（`seq > since_cursor`），需要完整历史时传入 `verbose: true`。
  - 回合结束返回 `commands_summary`（`total`、`failed`、`failed_commands`）、规范化去重后的 `file_changes`，非 review 的 Git 仓库回合自动附带限时采集的 `git_summary`（`changed_files`、`untracked_files`、`total_changed`、`diff_stat`）；完整命令历史照常落盘保存。
  - `codex_control(action: "poll", session_ids: [...], wait_mode: "any" | "all")` 支持单次批量轮询 1–16 个会话，返回 `completed_ids`、`failed_ids`、`in_progress_ids` 与各会话 `results`。
- **超时默认转后台（`on_timeout`）**：同步调用 `codex_exec`、`codex_resume`、`codex_review` 默认 `on_timeout: "detach"`——超出 `timeout_sec` 后不中断任务，返回 `ok: true`、`status: "inProgress"`、`detached_on_timeout: true`，后续用 `codex_control(action: "poll")` 续等；显式传入 `on_timeout: "interrupt"` 才会发送 `turn/interrupt`。
- **动态目录与配置热感知**：
  - 按 `mtime + size` 缓存并监听 `~/.codex/config.toml`，配置变更时向所有已连接客户端广播 `notifications/tools/list_changed`，并在空闲时无竞态重载 `app-server`。
  - `codex_status` 默认 `detail: "summary"`（不冷启动 `app-server`、内存缓存 `codex --version`、附带 `daemon` 状态），仅在传入 `detail: "models" | "full"` 或 `force_refresh: true` 时拉取原生 `model/list`、上游 `/models` 与 Magpie `/v1/codex/models`（默认 5 分钟 TTL 缓存）。
- **性能与可靠性机制**：
  - 内置 HTTP/HTTPS keep-alive 连接池 + **异步 `zlib.zstdCompress`** 透明中继，不阻塞主事件循环；
  - 空闲自动回收（`app-server` 默认 30 分钟 `CODEX_MCP_IDLE_TTL_SEC`，守护进程默认 60 分钟 `CODEX_MCP_DAEMON_IDLE_TTL_SEC`）；
  - 并发上限守护（默认 8，`CODEX_MCP_MAX_CONCURRENT_TURNS`）、网关前置快失败校验（缺失 `env_key` 密钥、未知 Magpie 模型）与错误去重；
  - 异步串行落盘事件（`~/.local/state/codex-mcp/runs/*.ndjson` 与 `*.latest.json`，权限 `0600`，自动清理 7 天前旧文件），记录 `owner_pid`/`app_server_pid`，进程退出同步落盘为 `interrupted`，磁盘轮询发现 `owner_pid` 已死亡时自动标记并返回 `status: "orphaned"` 与 `resumable: true`；
  - 可选 `webhook_url` 完成回调（默认仅放行 loopback + 显式白名单防 SSRF，支持 `X-Codex-Signature-256` HMAC-SHA256 签名，全链路密钥脱敏）。

## 暴露工具（5 个，对延迟加载友好）

- `codex_exec`：在任意 `cwd` 开启新线程执行编码/重构/排查任务（同步支持 `on_timeout: "detach" | "interrupt"`，或 `background: true` / MCP Tasks）
- `codex_resume`：按 `session_id` 续接已有 Codex 线程（完整保留上下文与远程压缩）
- `codex_review`：调用原生 `review/start` 执行只读评审（支持未提交改动、基准分支、commit SHA 或自定义清单；支持将 `prompt` 与 `base`、`commit` 或 `uncommitted: true` 组合，拒绝同时传 `base` + `commit`，默认 `disable_nested_mcp: true`）
- `codex_control`：回合与线程控制——`poll`（紧凑/增量/详细进展、1–16 路批量 `session_ids` + `wait_mode: "any" | "all"`、磁盘恢复与孤儿检测）、`steer`（运行中插话 `turn/steer`）、`interrupt`（优雅中断 `turn/interrupt`）、`compact`（主动远程压缩 `thread/compact/start`）
- `codex_status`：查看 CLI 版本、`daemon` 与常驻 `app-server` 状态、活跃回合与 `config.toml` 默认配置（默认轻量 `detail: "summary"`；传 `detail: "models" | "full"` 或 `force_refresh: true` 获取双网关动态模型目录）

**找回运行中的回合**。对等待中的 `codex_control(action="poll", wait_sec=180)` 发送 `notifications/cancelled`（或守护进程客户端断开连接）只会结束当前等待，回合仍在后台运行。会话中断、客户端重启或上下文压缩后，可在 `codex_status` 返回的 `active_turns` 中按工作目录、模型、开始时间、已用时间或最近 5 条脱敏事件找到目标线程，用其 `session_id` 继续 `steer` 或 `poll`。

## 快速验证

```bash
npm test            # 离线确定性全量测试（CI 友好）
npm run test:live   # 额外探活本机原生 codex app-server（独立模式 + 隔离守护进程）
```

详细环境变量与接入方式见 [README.md](./README.md)。
