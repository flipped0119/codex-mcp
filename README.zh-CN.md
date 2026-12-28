# codex-mcp

[English](./README.md)

基于 **纯 Go** 实现的 Model Context Protocol（MCP）服务器、**共享本地 Unix-socket 守护进程** 与 **Streamable HTTP MCP 守护进程**，底层直连常驻原生 OpenAI **`codex app-server`**（JSON-RPC 2.0 over `stdio://`）。

面向 **Claude Code**、**HappyClaw**、**Cursor**、**Zed** 等 MCP 宿主，彻底告别 Node.js 运行时，提供单二进制毫秒级启动、零冷启动、零提示词注入的原生 Codex 编码、排障与独立代码审查能力，完整保留 Codex 原厂 harness、`AGENTS.md`、记忆、插件与 `remote_compaction`。

## 核心特性（v3.0.0 纯 Go 重写）

- **纯 Go 单二进制，基于成熟开源生态（零 Node.js）**：单一可执行文件 `codex-mcp` 集成了 stdio 代理、Unix-socket 守护进程、Streamable HTTP MCP 服务端与独立模式；底层采用 `github.com/mark3labs/mcp-go`（MCP 协议、stdio、Streamable HTTP 与原生 MCP Tasks）、`github.com/BurntSushi/toml`（`config.toml` 解析）、`github.com/fsnotify/fsnotify`（事件驱动配置热重载）、`net/http/httputil.ReverseProxy` + `github.com/klauspost/compress/zstd`（池化 zstd 中继）、`golang.org/x/sync/semaphore`（FIFO 并发限流）与 `github.com/hashicorp/golang-lru/v2`（有界内存缓存），全量测试通过 `-race` 竞态检测。
- **共享本地 Unix-socket 守护进程与自动拉起**：默认启动为轻量 stdio NDJSON 代理，通过 `0700` 私有目录中的 Unix 域套接字（`0600` 权限，12 位十六进制配置摘要 hash 隔离，自动守护 `sun_path <= 96` 字节并回退 `os.TempDir()`，互斥锁文件原子拉起并自动回收死 PID 锁与残留套接字）复用后台常驻守护进程。多个并发 MCP 客户端或子 Agent 共享**同一个**常驻 `codex app-server`，同时各自保持会话、取消作用域与进度通知隔离；任一客户端意外断开仅中止它自己的等待，正在执行的 Codex 回合继续运行，其他客户端可通过 `codex_status` 接管、`steer` 并轮询至完成。连接失败自动回退独立模式，也可通过 `--standalone`、`standalone`、`CODEX_MCP_DAEMON=0` 或 `CODEX_MCP_STANDALONE=1` 显式关闭守护进程模式。
- **Streamable HTTP MCP 传输（`/mcp` + `/healthz`）**：由 `mark3labs/mcp-go` 的有状态 `StreamableHTTPServer` 驱动。运行 `codex-mcp daemon --http 127.0.0.1:8765 --token-file ~/.config/codex-mcp/token`（可搭配 `--socket auto` 同时提供 Unix 套接字），支持 `POST /mcp`（JSON 响应或带 `notifications/progress` 与 15s 心跳的 SSE 流）、`GET /mcp`（`notifications/tools/list_changed` SSE 推送流）、`DELETE /mcp`（会话释放）以及 `GET /healthz` 健康检查。默认强制 loopback 监听、常量时间 Bearer Token 鉴权、2 小时会话空闲 TTL、32 MiB 请求体上限、`WriteTimeout: 0` 长轮询不中断，且 HTTP 客户端断开只取消本次等待，绝不中断 Codex 回合。
- **信号量并发队列 + 代码审查预留快车道**：基于双 `golang.org/x/sync/semaphore` 信号量实现，默认支持 **16** 路并发回合（`CODEX_MCP_MAX_CONCURRENT_TURNS`），其中默认预留 **4** 个专属槽位给 `codex_review`（`CODEX_MCP_REVIEW_RESERVED_SLOTS`），确保代码审查不会被大量 `codex_exec` 任务饿死。槽位满时默认进入有界 FIFO 等待队列最多 **30 秒**（`CODEX_MCP_QUEUE_WAIT_SEC` 或单次调用传 `queue_wait_sec`，传 `0` 立即快失败），有槽位释放立刻唤醒，客户端取消时干净退出等待。
- **极简运行中轮询载荷 & 活跃阶段可观测性**：
  - 运行中 `codex_control(action: "poll")` 默认省略完整 `commands` / `file_changes` 数组，仅返回紧凑活跃状态（`phase`：`starting` / `thinking` / `running_cmd` / `streaming_answer`、`idle_sec`、`answer_chars`、`active_cmd`、`commands_total`、`commands_failed`、`last_command`、`file_changes_count`、`events_cursor` 及最多 5 条紧凑事件）；传入 `since_cursor`（或批量轮询的 `since_cursors`）仅拉取增量事件，需要完整历史时传 `verbose: true`。
  - 回合结束返回 `commands_summary`（`total`、`failed`、`failed_commands`）、规范化去重后的 `file_changes`，非 review 的 Git 仓库回合自动附带限时采集的 `git_summary`（`changed_files`、`untracked_files`、`total_changed`、`diff_stat`）；完整事件照常落盘保存。
  - `codex_control(action: "poll", session_ids: [...], wait_mode: "any" | "all", since_cursors: {...})` 单次批量轮询 1–16 个会话。
- **原生 MCP Tasks（`mark3labs/mcp-go`）**：完整支持标准 MCP Tasks 协议（`capabilities.tasks`，`codex_exec` / `codex_resume` / `codex_review` 声明 `execution.taskSupport: "optional"`、`tools/call` 支持 `params.task` 扩展，并提供 `tasks/get`、`tasks/list`、`tasks/result` 与自动中断底层回合的 `tasks/cancel`）。
- **`review/start` TurnID 漂移自愈 & `fsnotify` 配置热重载**：
  - 自动跟踪 `review/start` 内部 `ActiveTurnID` 漂移，遇到 `expected active turn id` 报错时对 `turn/steer` 与 `turn/interrupt` 透明自动重试一次。
  - 通过 `fsnotify` 监听 `~/.codex/config.toml` 所在目录（兼容编辑器原子保存重命名并结合 `mtime + size` 缓存），变更时向所有 Unix-socket 与 HTTP SSE 客户端广播 `notifications/tools/list_changed`，并在空闲时无竞态重启 `app-server`。
- **超时默认转后台（`on_timeout`）与可靠落盘**：
  - 同步调用默认 `on_timeout: "detach"`——超出 `timeout_sec` 后不中断任务，返回 `ok: true`、`status: "inProgress"`、`detached_on_timeout: true`，后续用 `codex_control(action: "poll")` 续等；传 `on_timeout: "interrupt"` 才会发送 `turn/interrupt`。
  - 按会话串行异步落盘 `.ndjson` 事件流与原子 `.latest.json` 快照（`~/.local/state/codex-mcp/runs/`，权限 `0600`，7 天自动清理），收到 `SIGTERM`/`SIGINT` 时同步刷盘为 `interrupted`，磁盘恢复遇到 `owner_pid` 已退出时自动标记 `status: "orphaned"`、`resumable: true`。
- **池化 `ReverseProxy` zstd 中继 & 默认安全**：
  - 基于 `httputil.ReverseProxy` 与常驻 keep-alive `http.Transport` 连接池，搭配 `sync.Pool` 复用的 `klauspost/compress/zstd` 编码器（POST/PUT `>= 4096` 字节自动压缩）与 `FlushInterval: -1` SSE 零缓冲即时刷新；
  - 响应、日志与回调全链路密钥自动脱敏；可选 `webhook_url` 防 SSRF（默认仅 loopback + 显式白名单）并支持 HMAC-SHA256（`X-Codex-Signature-256`）签名。

## 暴露工具（5 个，对延迟加载友好）

| 工具 | 用途 |
| --- | --- |
| `codex_exec` | 在任意 `cwd` 开启新线程执行编码/重构/排查任务（同步支持 `on_timeout: "detach" \| "interrupt"`，或 `background: true` / MCP Tasks，支持 `queue_wait_sec`、`images`、`webhook_url`、`verbose`） |
| `codex_resume` | 按 `session_id` 续接已有 Codex 线程（完整保留上下文与 `remote_compaction`） |
| `codex_review` | 调用原生 `review/start` 执行只读评审（支持未提交改动、基准分支、commit SHA 或自定义清单；支持将 `prompt` 与 `base`、`commit` 或 `uncommitted: true` 组合，拒绝同时传 `base` + `commit`，默认 `disable_nested_mcp: true`，使用预留审查快车道槽位） |
| `codex_control` | 回合与线程控制：`poll`（极简活跃态/增量/详细进展、1–16 路批量 `session_ids` + `wait_mode: "any" \| "all"` + `since_cursors`、磁盘恢复与孤儿检测）、`steer`（运行中插话 `turn/steer`）、`interrupt`（优雅中断 `turn/interrupt`）、`compact`（主动远程压缩 `thread/compact/start`） |
| `codex_status` | 查看 CLI 版本、`daemon` 状态（`mode`、`pid`、`socket`、`http_addr`、`connected_clients`）、`concurrency` 槽位分布、常驻 `app-server`、`active_turns`（支持 `cwd` 前缀过滤，单回合最多 2 条紧凑事件）与 `config.toml` 默认值（默认轻量 `detail: "summary"`；传 `detail: "models" \| "full"` 或 `force_refresh: true` 获取双网关动态模型目录） |

**找回运行中的回合**：对等待中的 `codex_control(action="poll", wait_sec=180)` 发送 `notifications/cancelled`（或断开 Unix-socket / HTTP 客户端）只会结束当前等待，回合仍在后台运行。会话中断、客户端重启或上下文压缩后，调用 `codex_status`（可带 `cwd` 过滤）即可在 `active_turns` 中看到每个运行中回合的 `phase`、`idle_sec`、`answer_chars`、`active_cmd` 及最近事件，随后复用 `session_id` 继续 `steer` 或 `poll`。

## 环境要求

- Go >= 1.26（仅从源码编译时需要）
- OpenAI Codex CLI（`npm install -g @openai/codex`），已通过 `codex login` 或 `~/.codex/config.toml` 完成配置

## 安装

### 通过 `go install`

```bash
go install github.com/flipped0119/codex-mcp/cmd/codex-mcp@latest
```

### 从源码编译安装

```bash
git clone https://github.com/flipped0119/codex-mcp.git
cd codex-mcp
make install          # 编译并安装到 ~/.local/bin/codex-mcp
codex-mcp --version   # codex-mcp 3.0.0
```

## 使用与接入

### 命令行模式

```bash
codex-mcp                                              # 默认 stdio MCP 代理（自动拉起共享 Unix-socket 守护进程）
codex-mcp --standalone | standalone                    # 独立进程内 stdio MCP 服务器
codex-mcp daemon [--socket <path|auto>]                # 共享 Unix-socket 守护进程
                 [--http 127.0.0.1:8765]               # 开启 Streamable HTTP MCP（/mcp、/healthz）
                 [--token-file ~/.config/codex-mcp/tok]# HTTP Bearer 鉴权令牌文件
codex-mcp --version | version                          # 输出版本号
```

### 接入 Claude Code

```bash
# 方式一：stdio 自动共享守护进程（推荐本地单机零配置）
claude mcp add --transport stdio codex -- ~/.local/bin/codex-mcp

# 方式二：连接常驻 Streamable HTTP 守护进程
claude mcp add --transport http codex http://127.0.0.1:8765/mcp \
  --header "Authorization: Bearer $(cat ~/.config/codex-mcp/token)"
```

### 接入 HappyClaw（Host 模式）

在 **能力 -> MCP 服务器** 中添加 stdio MCP：
- **名称**：`codex`
- **命令**：`/path/to/.local/bin/codex-mcp`（launchd/systemd 下建议使用绝对路径）
- **参数**：`[]`（如需禁用共享守护进程，传 `["--standalone"]`）

或直接配置 Streamable HTTP 端点 `http://127.0.0.1:8765/mcp` 及 `Authorization: Bearer <token>` 请求头。

### 常驻后台服务示例

#### macOS（`launchd` LaunchAgent）

保存为 `~/Library/LaunchAgents/io.codex-mcp.daemon.plist` 并执行 `launchctl load`：

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>io.codex-mcp.daemon</string>
  <key>ProgramArguments</key>
  <array>
    <string>/usr/local/bin/codex-mcp</string>
    <string>daemon</string>
    <string>--socket</string>
    <string>auto</string>
    <string>--http</string>
    <string>127.0.0.1:8765</string>
    <string>--token-file</string>
    <string>/path/to/codex-mcp-token</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>CODEX_MCP_DAEMON_IDLE_TTL_SEC</key>
    <string>0</string>
  </dict>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
</dict>
</plist>
```

#### Linux（`systemd` 用户服务）

保存为 `~/.config/systemd/user/codex-mcp.service` 并执行 `systemctl --user enable --now codex-mcp.service`：

```ini
[Unit]
Description=codex-mcp shared daemon (Unix socket + Streamable HTTP)
After=network-online.target

[Service]
Type=simple
ExecStart=%h/.local/bin/codex-mcp daemon --socket auto --http 127.0.0.1:8765 --token-file %h/.config/codex-mcp/token
Environment=CODEX_MCP_DAEMON_IDLE_TTL_SEC=0
Restart=on-failure
RestartSec=2

[Install]
WantedBy=default.target
```

## 环境变量（全部可选）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `CODEX_MCP_DAEMON` | `1`（POSIX 默认开启） | 设为 `0` 或 `false` 关闭共享守护进程，以独立模式运行 |
| `CODEX_MCP_STANDALONE` | `false` | 设为 `1` 或 `true`（或传 `--standalone`）强制独立模式 |
| `CODEX_MCP_DAEMON_DIR` | `CODEX_MCP_STATE_DIR` 的父目录 | `0700` 守护进程 Unix 套接字目录（路径超 96 字节自动回退 `os.TempDir()`） |
| `CODEX_MCP_DAEMON_IDLE_TTL_SEC` | `3600` | 无客户端、无活跃回合、无在途 HTTP 请求时守护进程自动退出秒数（`0` 禁用） |
| `CODEX_MCP_HTTP_ADDR` | 未设置 | `codex-mcp daemon` 默认 `--http` 监听地址（如 `127.0.0.1:8765`） |
| `CODEX_MCP_HTTP_TOKEN` | 未设置 | Streamable HTTP `/mcp` Bearer 鉴权令牌（推荐改用 `0600` 的 `--token-file`） |
| `CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK` | `false` | 设为 `1` / `true` 允许 `--http` 绑定非 loopback 地址 |
| `CODEX_MCP_MAX_CONCURRENT_TURNS` | `16` | 全局最大并发 Codex 回合数（`1`–`64`） |
| `CODEX_MCP_REVIEW_RESERVED_SLOTS` | `4` | 专供 `codex_review` 快车道预留的槽位数（`0` 到 `max-1`） |
| `CODEX_MCP_QUEUE_WAIT_SEC` | `30` | 槽位满时的默认排队等待秒数（`0`–`120`，`0` 立即快失败） |
| `CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD` | `4` | 滚动窗口内同一 `cwd` 允许的最大 `codex_review` 轮数（`0` 禁用；防审查-修复无限循环） |
| `CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD` | `8` | 滚动窗口内同一 `cwd` 允许的最大 `codex_exec` 发起次数（`0` 禁用） |
| `CODEX_MCP_MAX_TURNS_PER_THREAD` | `8` | 单个 Codex 线程（`session_id`）允许的最大总轮数（`exec` + `resume`，`0` 禁用，跨重启有效） |
| `CODEX_MCP_ROUND_WINDOW_SEC` | `3600` | 按 `cwd` 统计轮数上限的滚动时间窗口秒数（`60`–`86400`） |
| `CODEX_MCP_BIN` | 自动探测 `codex` | 显式指定 `codex` 可执行文件路径 |
| `CODEX_MCP_CONFIG_FILE` | `~/.codex/config.toml` | Codex 配置文件路径（监听热重载与 `tools/list_changed`） |
| `CODEX_MCP_API_KEY_FILE` | 未设置 | 存放当前 `config.toml` 提供商 `env_key` 密钥的 `0600` 文件路径 |
| `CODEX_MCP_UPSTREAM_URL` | 读自 `config.toml` | 可选上游地址覆盖，经池化 zstd 中继转发 |
| `CODEX_MCP_DISABLE_ZSTD_RELAY` | `false` | 设为 `1` / `true` 旁路本地 zstd 压缩中继 |
| `CODEX_MCP_MAGPIE_URL` | `http://127.0.0.1:3425/v1` | `gateway: "magpie"` 使用的本地 Magpie 网关地址 |
| `CODEX_MCP_MAGPIE_SETTINGS` | `~/.config/magpie/settings.json` | 读取 `lanKey` 的 Magpie 配置文件路径 |
| `CODEX_MCP_STATE_DIR` | `~/.local/state/codex-mcp/runs` | 脱敏 `.ndjson` 与 `.latest.json` 运行记录目录 |
| `CODEX_MCP_IDLE_TTL_SEC` | `1800` | 空闲常驻 `codex app-server` 自动回收秒数（`0` 禁用） |
| `CODEX_MCP_CATALOG_TTL_SEC` | `300` | 模型目录缓存 TTL 秒数（`10`–`86400`） |
| `CODEX_MCP_DEFAULT_WEBHOOK_URL` | 未设置 | 默认回合完成回调 HTTP(S) 地址 |
| `CODEX_MCP_WEBHOOK_ALLOW_HOSTS` | 仅 loopback | 允许用于 `webhook_url` 的逗号分隔主机名白名单 |
| `CODEX_MCP_WEBHOOK_SECRET` | 未设置 | 用于 `X-Codex-Signature-256` HMAC-SHA256 签名的内联密钥 |
| `CODEX_MCP_WEBHOOK_SECRET_FILE` | 未设置 | 存放 Webhook HMAC-SHA256 签名密钥的 `0600` 文件（优先于内联） |

## 测试验证

```bash
go vet ./...                                          # 静态检查
go test -race -v ./...                                # 离线确定性全量测试 + 竞态检测（CI 友好）
CODEX_MCP_LIVE_TEST=1 go test -v -run TestLive ./...  # 本机真实 codex app-server 探活（独立 + Unix 守护 + HTTP 守护）
```

或使用 Make：

```bash
make vet
make test-race
make test-live
```

## 开源许可

MIT
