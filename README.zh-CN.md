# codex-mcp

[English](./README.md)

零外部依赖的 Model Context Protocol（MCP）stdio 服务器，底层直连常驻原生 OpenAI **`codex app-server`**（JSON-RPC 2.0 over `stdio://`）。

面向 **Claude Code**、**HappyClaw**、**Cursor**、**Zed** 等 MCP 宿主，提供零冷启动、零提示词注入的原生 Codex 编码、排障与独立代码审查能力，完整保留 Codex 原厂 harness、`AGENTS.md`、记忆、插件与 `remote_compaction`。

## 核心特性

- **常驻零冷启动 & 动态工作目录**：单个常驻 `codex app-server` 实例可跨任意项目仓库和 Git worktree（动态传入 `cwd`）并发服务多个线程，多轮续接无需重新启动进程。
- **原生 MCP Tasks（`io.modelcontextprotocol/tasks`，`2026-07-28` / SEP-2663）**：当客户端支持 MCP Tasks（如 Claude Code `2.1.319+`）时，`background: true` 返回标准 `resultType: "task"` 句柄，由客户端在模型上下文外自动轮询 `tasks/get`（0 轮询 token）、通过 `tasks/cancel` 映射 `turn/interrupt`，任务完成后自动唤醒主 Agent；老客户端无缝回退 `codex_control(action: "poll")`。
- **动态目录与配置热感知**：
  - 按 `mtime + size` 缓存并监听 `~/.codex/config.toml`，配置变更时自动发出 `notifications/tools/list_changed` 并在空闲时重载 `app-server`。
  - 支持原生 `app-server` `model/list`、上游 `/models` 与本地 Magpie `/v1/codex/models` 动态模型发现（带 5 分钟 TTL 缓存与 `force_refresh: true`）。
- **性能与可靠性机制**：
  - 内置 HTTP/HTTPS keep-alive 连接池 + **异步 `zlib.zstdCompress`** 透明中继，不阻塞主事件循环；
  - 空闲自动回收（默认 30 分钟，`CODEX_MCP_IDLE_TTL_SEC` 可调）释放常驻内存；
  - 并发上限守护（默认 8，`CODEX_MCP_MAX_CONCURRENT_TURNS`）；
  - 异步串行落盘事件（`~/.local/state/codex-mcp/runs/*.ndjson` 与 `*.latest.json`，权限 `0600`，自动清理 7 天前旧文件），重启后可经 `codex_control(poll)` 恢复结果；
  - 可选 `webhook_url` 完成回调（默认仅放行 loopback + 显式白名单防 SSRF，支持 `X-Codex-Signature-256` HMAC-SHA256 签名，全链路密钥脱敏）。

## 暴露工具（5 个，对延迟加载友好）

- `codex_exec`：在任意 `cwd` 开启新线程执行编码/重构/排查任务（同步或 `background: true`）
- `codex_resume`：按 `session_id` 续接已有 Codex 线程（完整保留上下文与远程压缩）
- `codex_review`：调用原生 `review/start` 执行只读评审（未提交改动、基准分支、commit SHA 或自定义清单）
- `codex_control`：回合与线程控制——`poll`（查进展/磁盘恢复）、`steer`（运行中插话 `turn/steer`）、`interrupt`（优雅中断 `turn/interrupt`）、`compact`（主动远程压缩 `thread/compact/start`）
- `codex_status`：查看 CLI 版本、常驻 `app-server` 状态、活跃回合、`config.toml` 默认配置与双网关动态模型目录

**找回运行中的回合**。对等待中的 `codex_control(action="poll", wait_sec=30)` 发送 `notifications/cancelled` 只会结束等待并返回 `poll_cancelled: true`，回合仍在运行。会话中断或上下文压缩后，可在 `codex_status` 返回的 `active_turns` 中按工作目录、模型、开始时间、已用时间或最近 5 条脱敏事件找到目标线程，用其 `session_id` 继续 `steer` 或 `poll`。

## 快速验证

```bash
npm test            # 离线确定性全量测试（CI 友好）
npm run test:live   # 额外探活本机原生 codex app-server
```

详细环境变量与接入方式见 [README.md](./README.md)。
