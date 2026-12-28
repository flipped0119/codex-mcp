# codex-mcp

<p align="center">
  <a href="https://github.com/flipped0119/codex-mcp/actions/workflows/ci.yml"><img src="https://github.com/flipped0119/codex-mcp/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/flipped0119/codex-mcp/releases"><img src="https://img.shields.io/github/v/release/flipped0119/codex-mcp?display_name=tag" alt="Release"></a>
  <img src="https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white" alt="Go 1.26+">
  <a href="./LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/MCP-Compatible-6B4FBB" alt="MCP Compatible">
</p>

<p align="center">
  <a href="./README.md">English</a> | <strong>简体中文</strong>
</p>

基于 **纯 Go** 实现的 Model Context Protocol（MCP）服务器、**共享本地 Unix-socket 守护进程** 与 **Streamable HTTP MCP 守护进程**，底层直连常驻原生 OpenAI **`codex app-server`**（JSON-RPC 2.0 over `stdio://`）。

面向 **Claude Code**、**HappyClaw**、**Cursor**、**Zed** 等 MCP 宿主，彻底告别 Node.js 运行时，提供单二进制毫秒级启动、零冷启动、零提示词注入的原生 Codex 编码、结构化输出、双向交互审批与对抗式代码审查能力，完整保留 Codex 原厂 harness、`AGENTS.md`、记忆、插件与 `remote_compaction`。

---

## 整体架构

```mermaid
flowchart LR
    subgraph Hosts["MCP 客户端宿主"]
        CC["Claude Code"]
        HC["HappyClaw"]
        IDE["Cursor / Zed / 子 Agent"]
    end

    subgraph Transport["传输层"]
        HTTP["Streamable HTTP<br/>/mcp (JSON + SSE) & /healthz"]
        UDS["共享 Unix 域套接字<br/>(0700 目录 / 0600 套接字，自动拉起)"]
    end

    subgraph Daemon["codex-mcp Go 守护进程 (v3.2.0)"]
        SEM["信号量并发队列<br/>16 槽位 · 4 审查预留快车道"]
        RG["轮数护栏 Round Guard<br/>按目录与按线程预算硬停"]
        BRIDGE["双向交互桥接<br/>命令/改文件审批 & 用户问答"]
        ZSTD["池化 Zstd 中继<br/>ReverseProxy + SSE 即时刷新"]
        FS["fsnotify 配置监听<br/>config.toml 热重载"]
    end

    subgraph Native["常驻原生后端"]
        APP["Warm codex app-server<br/>JSON-RPC 2.0 · 动态 CWD<br/>thread/fork · thread/list · review/start"]
    end

    CC --> UDS
    HC --> HTTP
    IDE --> UDS
    IDE --> HTTP
    UDS --> Daemon
    HTTP --> Daemon
    SEM --> APP
    RG --> APP
    BRIDGE <--> APP
    ZSTD --> APP
    FS --> APP
```

---

## 为什么选择 `codex-mcp`（对比传统 `codex exec` 封装）？

OpenAI 已用 `codex app-server` 取代旧版 `codex mcp-server`，但多数社区封装仍停留在每轮冷启动一次 `codex exec` 的模式：

| 能力维度 | 传统 `codex exec` 封装 | `codex-mcp` v3.2.0（纯 Go 原生） |
| --- | --- | --- |
| 启动延迟 | 每轮冷启动新进程 | 共享常驻 `codex app-server`，零冷启动 |
| 运行时依赖 | 依赖 Node.js / Python | 单一静态 Go 二进制，零运行时依赖 |
| 多客户端共享 | 各自隔离，断连即中断任务 | Unix-socket 与 Streamable HTTP 共享守护进程，断连不丢回合 |
| 并发与代码审查 | 无界并发或全局串行 | 16 路 FIFO 信号量队列 + 4 路 `codex_review` 专属快车道 |
| 防死循环护栏 | 仅靠 Prompt（上下文压缩即失效） | 服务端 `RoundGuard` 按 `cwd` 与线程强制计数（`round_budget`） |
| 结构化输出 | 事后正则提取 | 原生 `output_schema` 透传至 `turn/start`（`outputSchema`） |
| 交互式审批与问答 | 盲目 `--full-auto` 或卡死 stdin | 双向 `approval_policy` + `waitingForInput` + `codex_control(action="respond")` |
| 线程分叉与发现 | 无 | 原生 `thread/fork`（`action="fork"`）与 `thread/list`（`detail="threads"`） |
| 代码审查模式 | 通用 Prompt 拼接 | 原生只读 `review/start` + `adversarial: true` 对抗式深审清单 |
| 可观测与恢复 | 原始日志倾倒 | 极简活跃阶段、增量游标、批量轮询、原子落盘与孤儿检测 |

---

## v3.2.0 核心特性

- **结构化输出（`output_schema`）与审批策略（`approval_policy`）**：在 `codex_exec`、`codex_resume` 及 `codex_control(action="fork")` 中传入 JSON Schema 对象，直接透传 `turn/start` 的 `outputSchema` 强制输出结构化 JSON；支持 `never`（无人值守默认）、`on-request`、`untrusted` 三档审批策略，并在续接与分叉线程间自动继承记忆。
- **双向交互审批与用户输入桥接**：原生承接 `item/commandExecution/requestApproval`、`item/fileChange/requestApproval`、`item/tool/requestUserInput` 及旧版别名 `execCommandApproval` / `applyPatchApproval`（其余不支持的服务端请求立即返回 `-32601` 防止挂死）。触发时回合进入 `status: "waitingForInput"`（`ok: true`），瞬间唤醒同步等待、单路与批量 `poll` 并返回脱敏后的 `pending_requests`，随后通过 `codex_control(action="respond", session_id, request_id?, decision/answers)` 应答并自动恢复执行。
- **线程分叉（`fork`）与原生线程发现（`detail="threads"`）**：通过 `codex_control(action="fork", session_id, prompt?, ...)` 调用 `thread/fork` 从任意历史节点分叉探索（不传 `prompt` 直接返回新 `session_id`，传 `prompt` 则无缝启动新回合且完整走 `RoundGuard` 与信号量槽位）；通过 `codex_status(detail="threads", limit?, search?, cwd?)` 调用原生 `thread/list` 检索近期线程，同时保持 `detail="summary"` 轻量零冷启动。
- **对抗式代码审查（`adversarial: true`）**：在 `codex_review` 中开启 `adversarial: true`（可与 `base`、`commit`、`uncommitted` 及自定义 `prompt` 组合），主动挑战架构前提、并发竞态与故障路径、安全边界和冗余复杂度，仅输出有代码实据的 P0/P1 阻断问题与精炼 P2 备注，拒绝风格吹毛求疵。
- **共享守护进程 + Streamable HTTP MCP**：自动拉起 `0700` 私有目录 Unix-socket 守护进程（`0600` 套接字与死 PID 锁回收），同时支持有状态 Streamable HTTP（`/mcp` + `/healthz`、常量时间 Bearer Token 鉴权、15s SSE 心跳）、原生 MCP Tasks、`fsnotify` 热重载、池化 zstd 中继、全链路密钥脱敏与 SSRF 防护 HMAC-SHA256 Webhook。

---

## 快速开始

### 1. 一键安装脚本（macOS / Linux，`arm64` / `amd64`）

```sh
curl -fsSL https://raw.githubusercontent.com/flipped0119/codex-mcp/main/scripts/install.sh | sh
```

指定版本或自定义安装目录：

```sh
VERSION=v3.2.0 INSTALL_DIR="$HOME/.local/bin" \
  sh -c "$(curl -fsSL https://raw.githubusercontent.com/flipped0119/codex-mcp/main/scripts/install.sh)"
```

### 2. 通过 `go install`

```bash
go install github.com/flipped0119/codex-mcp/cmd/codex-mcp@latest
```

### 3. 从源码编译安装

需要 Go >= 1.26（具体工具链版本见 `go.mod`）及已配置好的 OpenAI Codex CLI（`npm install -g @openai/codex`，通过 `codex login` 或 `~/.codex/config.toml` 鉴权）。

```bash
git clone https://github.com/flipped0119/codex-mcp.git
cd codex-mcp
make install          # 编译并安装到 ~/.local/bin/codex-mcp
codex-mcp --version   # codex-mcp 3.2.0
```

### 4. 接入 Claude Code

```bash
# 方式一：stdio 自动共享守护进程（推荐本地零配置）
claude mcp add --transport stdio codex -- ~/.local/bin/codex-mcp

# 方式二：连接常驻 Streamable HTTP 守护进程
claude mcp add --transport http codex http://127.0.0.1:8765/mcp \
  --header "Authorization: Bearer $(cat ~/.config/codex-mcp/token)"
```

### 5. 接入 HappyClaw（Host 模式）

在 **能力 -> MCP 服务器** 中添加：
- **Stdio**：名称 `codex`，命令 `/path/to/.local/bin/codex-mcp`（launchd/systemd 环境下建议使用绝对路径），参数 `[]`（如需禁用共享守护进程，传 `["--standalone"]`）。
- **Streamable HTTP**：端点 `http://127.0.0.1:8765/mcp`，请求头 `Authorization: Bearer <token>`。

### 6. 命令行与后台常驻服务

```bash
codex-mcp                                               # 默认 stdio MCP 代理（自动拉起共享 Unix-socket 守护进程）
codex-mcp --standalone | standalone                     # 独立进程内 stdio MCP 服务器
codex-mcp daemon [--socket <path|auto>]                 # 共享 Unix-socket 守护进程
                 [--http 127.0.0.1:8765]                # 开启 Streamable HTTP MCP（/mcp、/healthz）
                 [--token-file ~/.config/codex-mcp/tok] # 可选 HTTP Bearer 鉴权令牌文件（0600）
codex-mcp --version | version                           # 输出版本号
```

<details>
<summary>macOS launchd 与 Linux systemd 常驻服务配置</summary>

#### macOS（`~/Library/LaunchAgents/io.codex-mcp.daemon.plist`）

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

加载服务：`launchctl load ~/Library/LaunchAgents/io.codex-mcp.daemon.plist`。

#### Linux（`~/.config/systemd/user/codex-mcp.service`）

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

启用服务：`systemctl --user enable --now codex-mcp.service`。

</details>

---

## 5 工具完整参考（对延迟加载宿主友好）

`codex-mcp` 严格维持 **5 个工具** 的极简接口面，最大程度减少延迟加载 MCP 宿主的上下文开销。

| 工具 | 用途与核心参数 |
| --- | --- |
| **`codex_exec`** | 在任意 `cwd` 开启新线程执行任务。支持 `prompt`、`cwd`、`model`、`reasoning_effort`（`low\|medium\|high\|xhigh`）、`sandbox`（`read-only\|workspace-write\|danger-full-access`）、`approval_policy`（`never\|on-request\|untrusted`）、`output_schema`（JSON Schema 对象）、`gateway`（`default\|magpie`）、`images`、`background`、`timeout_sec`、`on_timeout`（`detach\|interrupt`）、`queue_wait_sec`、`webhook_url`、`disable_nested_mcp`、`force`、`verbose` 与 MCP Tasks。返回 `session_id` 及 `round_budget`。 |
| **`codex_resume`** | 按 `session_id` 续接已有线程，自动继承 `approval_policy`、`gateway` 与上下文压缩能力。同样支持 `output_schema`、`approval_policy`、`model`、`reasoning_effort`、`cwd`、`images`、`background`、`timeout_sec`、`on_timeout`、`queue_wait_sec`、`webhook_url`、`force`、`verbose` 与 MCP Tasks，返回 `round_budget`（`scope: "thread_turns"`）。 |
| **`codex_review`** | 调用原生只读 `review/start`，独享预留审查快车道槽位。支持 `uncommitted`、`base`、`commit`、`title`、`prompt`（可与 `base`/`commit`/`uncommitted: true` 组合）、**`adversarial: true`**（挑战架构假设、并发竞态与故障路径、安全边界和冗余复杂度，只报告实据 P0/P1 与精炼 P2）、`disable_nested_mcp`（默认 `true`）、`background`、`timeout_sec`、`on_timeout`、`queue_wait_sec`、`force`、`verbose` 与 MCP Tasks，返回 `round_budget`（`scope: "review_cwd"`）。 |
| **`codex_control`** | 线程生命周期与双向交互桥接，按 `action` 分发：<br>• **`poll`**：极简活跃态（`phase`、`idle_sec`、`answer_chars`、`active_cmd`、`events_cursor`）、单路 `session_id` 或 1–16 路批量 `session_ids`（`wait_mode: "any"\|"all"` 与 `since_cursor`/`since_cursors`）、磁盘恢复与孤儿检测，进入 `waitingForInput` 立即唤醒。<br>• **`respond`**：回复待审批请求（`decision`: `accept\|acceptForSession\|decline\|cancel`）或用户输入问答（`answers`: `{qid: "str"}` \| `{qid: ["a","b"]}` \| `{qid: {answers: ["a"]}}`）；当会话仅挂起 1 个请求时 `request_id` 可省略。<br>• **`fork`**：调用原生 `thread/fork` 分叉 `session_id`（可覆写 `cwd`、`model`、`reasoning_effort`、`sandbox`、`approval_policy`、`gateway`）；若同时传入 `prompt`，则直接在新分支启动回合（附带 `output_schema`、`round_budget` 与 `parent_session_id`）。<br>• **`steer`**：运行中插话 `turn/steer`（内置 inner TurnID 漂移自动重试）。<br>• **`interrupt`**：优雅中断 `turn/interrupt`（内置漂移重试）。<br>• **`compact`**：主动触发远程上下文压缩 `thread/compact/start`。 |
| **`codex_status`** | 查询 CLI 版本、守护进程状态、`concurrency` 槽位分布、`round_limits`、实时 `config.toml` 默认值与 `active_turns`（含 `waitingForInput` 状态，可按 `cwd` 前缀过滤）。`detail` 档位：<br>• **`summary`**（默认）：极速返回，不冷启动 `app-server`。<br>• **`models`**：获取双网关与 `app-server` 动态模型目录（`force_refresh: true` 跳过缓存）。<br>• **`threads`**：调用原生 `thread/list` 检索近期线程（`limit` 1–50 默认 15、`search`、`cwd`，返回紧凑脱敏 `threads` 与 `next_cursor`）。<br>• **`full`**：同时返回模型目录与线程列表。 |

### 交互式审批与问答流程示例

```jsonc
// 1. 开启按需审批策略执行任务
codex_exec({ "prompt": "执行数据库迁移脚本", "approval_policy": "on-request" })
// -> { "ok": true, "status": "waitingForInput", "session_id": "thr-...", "pending_requests": [{ "request_id": "req-1", "kind": "approve_command", "command": "..." }], "hint": "..." }

// 2. 批准或回答提问
codex_control({ "action": "respond", "session_id": "thr-...", "request_id": "req-1", "decision": "accept" })
// -> { "ok": true, "action": "respond", "session_id": "thr-...", "request_id": "req-1", "remaining_pending_requests": 0 }

// 3. 继续轮询直至回合完成
codex_control({ "action": "poll", "session_id": "thr-...", "wait_sec": 180 })
```

---

## 环境变量（全部可选）

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `CODEX_MCP_DAEMON` | `1`（POSIX 默认开启） | 设为 `0` 或 `false` 关闭共享守护进程，以独立模式运行 |
| `CODEX_MCP_STANDALONE` | `false` | 设为 `1` 或 `true`（或传 `--standalone`）强制独立模式 |
| `CODEX_MCP_DAEMON_DIR` | `CODEX_MCP_STATE_DIR` 的父目录 | `0700` 守护进程 Unix 套接字目录（路径超 96 字节自动回退 `os.TempDir()`） |
| `CODEX_MCP_DAEMON_IDLE_TTL_SEC` | `3600` | 空闲守护进程自动退出秒数（`0` 禁用） |
| `CODEX_MCP_HTTP_ADDR` | 未设置 | `codex-mcp daemon` 默认 `--http` 监听地址（如 `127.0.0.1:8765`） |
| `CODEX_MCP_HTTP_TOKEN` | 未设置 | Streamable HTTP `/mcp` Bearer 鉴权令牌（推荐改用 `0600` 的 `--token-file`） |
| `CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK` | `false` | 设为 `1` / `true` 允许 `--http` 绑定非 loopback 地址 |
| `CODEX_MCP_MAX_CONCURRENT_TURNS` | `16` | 全局最大并发 Codex 回合数（`1`–`64`） |
| `CODEX_MCP_REVIEW_RESERVED_SLOTS` | `4` | 专供 `codex_review` 快车道预留的槽位数（`0` 到 `max-1`） |
| `CODEX_MCP_QUEUE_WAIT_SEC` | `30` | 槽位满时的默认 FIFO 排队等待秒数（`0`–`120`，`0` 立即快失败） |
| `CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD` | `4` | 滚动窗口内同一 `cwd` 允许的最大 `codex_review` 轮数（`0` 禁用） |
| `CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD` | `8` | 滚动窗口内同一 `cwd` 允许的最大 `codex_exec` / `fork` 发起次数（`0` 禁用） |
| `CODEX_MCP_MAX_TURNS_PER_THREAD` | `8` | 单个 Codex 线程允许的最大总轮数（`exec` + `resume`，`0` 禁用，跨重启有效） |
| `CODEX_MCP_ROUND_WINDOW_SEC` | `3600` | 按 `cwd` 统计轮数上限的滚动时间窗口秒数（`60`–`86400`） |
| `CODEX_MCP_BIN` | 自动探测 `codex` | 显式指定 `codex` 可执行文件路径 |
| `CODEX_MCP_CONFIG_FILE` | `~/.codex/config.toml` | Codex 配置文件路径（`fsnotify` 监听热重载与 `tools/list_changed`） |
| `CODEX_MCP_API_KEY_FILE` | 未设置 | 存放当前 `config.toml` 提供商 `env_key` 密钥的 `0600` 文件路径 |
| `CODEX_MCP_UPSTREAM_URL` | 读自 `config.toml` | 可选上游地址覆盖，经池化 zstd 中继转发 |
| `CODEX_MCP_DISABLE_ZSTD_RELAY` | `false` | 设为 `1` / `true` 旁路本地 zstd 压缩中继 |
| `CODEX_MCP_MAGPIE_URL` | `http://127.0.0.1:3425/v1` | `gateway: "magpie"` 使用的本地 Magpie 网关地址 |
| `CODEX_MCP_MAGPIE_SETTINGS` | `~/.config/magpie/settings.json` | 读取 `lanKey` 的 Magpie 配置文件路径 |
| `CODEX_MCP_STATE_DIR` | `~/.local/state/codex-mcp/runs` | 脱敏 `.ndjson` 与 `.latest.json` 运行记录目录（`0600`，7 天清理） |
| `CODEX_MCP_IDLE_TTL_SEC` | `1800` | 空闲常驻 `codex app-server` 自动回收秒数（`0` 禁用） |
| `CODEX_MCP_CATALOG_TTL_SEC` | `300` | 模型目录缓存 TTL 秒数（`10`–`86400`） |
| `CODEX_MCP_DEFAULT_WEBHOOK_URL` | 未设置 | 默认回合完成回调 HTTP(S) 地址 |
| `CODEX_MCP_WEBHOOK_ALLOW_HOSTS` | 仅 loopback | 允许用于 `webhook_url` 的逗号分隔主机名白名单 |
| `CODEX_MCP_WEBHOOK_SECRET` | 未设置 | 用于 `X-Codex-Signature-256` HMAC-SHA256 签名的内联密钥 |
| `CODEX_MCP_WEBHOOK_SECRET_FILE` | 未设置 | 存放 Webhook HMAC-SHA256 签名密钥的 `0600` 文件（优先于内联） |

---

## 测试验证

```bash
go vet ./...                                          # 静态检查
go test -count=1 -race -v ./...                       # 离线确定性全量测试 + 竞态检测（CI 友好）
CODEX_MCP_LIVE_TEST=1 go test -v -run TestLive ./...  # 本机真实 codex app-server 探活
```

或使用 Make：

```bash
make vet
make test-race
make test-live
```

## 开源许可

[MIT](./LICENSE)
