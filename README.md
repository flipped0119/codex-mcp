# codex-mcp

<p align="center">
  <a href="https://github.com/flipped0119/codex-mcp/actions/workflows/ci.yml"><img src="https://github.com/flipped0119/codex-mcp/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/flipped0119/codex-mcp/releases"><img src="https://img.shields.io/github/v/release/flipped0119/codex-mcp?display_name=tag" alt="Release"></a>
  <img src="https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white" alt="Go 1.26+">
  <a href="./LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/MCP-Compatible-6B4FBB" alt="MCP Compatible">
</p>

<p align="center">
  <strong>English</strong> | <a href="./README.zh-CN.md">简体中文</a>
</p>

A **pure-Go** Model Context Protocol (MCP) server, **shared local Unix-socket daemon**, and **Streamable HTTP MCP daemon** backed by a persistent native OpenAI **`codex app-server`** (JSON-RPC 2.0 over `stdio://`).

Built for **Claude Code**, **HappyClaw**, **Cursor**, **Zed**, and any MCP host that delegates coding, debugging, structured extraction, or independent adversarial code reviews to native OpenAI Codex—with zero Node.js runtime, millisecond startup, and 100% preservation of Codex's native harness, `AGENTS.md`, memories, plugins, and `remote_compaction`.

---

## Architecture

```mermaid
flowchart LR
    subgraph Hosts["MCP Hosts"]
        CC["Claude Code"]
        HC["HappyClaw"]
        IDE["Cursor / Zed / Subagents"]
    end

    subgraph Transport["Transports"]
        HTTP["Streamable HTTP<br/>/mcp (JSON + SSE) & /healthz"]
        UDS["Shared Unix Socket<br/>(0700 dir / 0600 sock, auto-spawn)"]
    end

    subgraph Daemon["codex-mcp Go Daemon (v3.2.0)"]
        SEM["Semaphore Queue<br/>16 slots · 4 Review Fast-Lane"]
        RG["Round Guard<br/>Per-CWD & Per-Thread Budgets"]
        BRIDGE["Interactive Bridge<br/>Approvals & User Input"]
        ZSTD["Pooled Zstd Relay<br/>ReverseProxy + SSE Flush"]
        FS["fsnotify Watcher<br/>Live config.toml Hot-Reload"]
    end

    subgraph Native["Persistent Native Backend"]
        APP["Warm codex app-server<br/>JSON-RPC 2.0 · Dynamic CWD<br/>thread/fork · thread/list · review/start"]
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

## Why `codex-mcp` vs Legacy `codex exec` Wrappers?

OpenAI replaced `codex mcp-server` with `codex app-server`. Most wrappers still fork a cold one-shot `codex exec` process on every prompt.

| Capability | Legacy `codex exec` Wrappers | `codex-mcp` v3.2.0 (Native Go) |
| --- | --- | --- |
| Startup latency | Cold process spawn per turn | Zero cold-start via shared warm `codex app-server` |
| Runtime dependency | Node.js / Python | Single static Go binary (zero external runtime) |
| Multi-client sharing | Isolated per client; turns die on disconnect | Shared Unix-socket & Streamable HTTP daemon; turns survive disconnects |
| Concurrency & reviews | Unbounded or serialized | 16-slot FIFO semaphore queue + 4 reserved `codex_review` fast-lane slots |
| Runaway loop protection | Prompt-only (forgotten after compaction) | Server-side `RoundGuard` per-`cwd` & per-thread budgets (`round_budget`) |
| Structured output | Post-hoc regex parsing | Native `output_schema` forwarded directly to `turn/start` (`outputSchema`) |
| Interactive approvals | Blind `--full-auto` or hanging stdin | Bidirectional `approval_policy` + `waitingForInput` + `codex_control(action="respond")` |
| Branching & discovery | None | Native `thread/fork` (`action="fork"`) & `thread/list` (`detail="threads"`) |
| Code review modes | Generic prompt wrapper | Native read-only `review/start` + `adversarial: true` rubric |
| Observability & recovery | Raw stdout dumps | Compact liveness phases, incremental cursors, batch poll, atomic disk state & orphan detection |

---

## Highlights (v3.2.0)

- **Structured Output (`output_schema`) & Approval Policy (`approval_policy`)**: Pass any JSON Schema object to `codex_exec`, `codex_resume`, or `codex_control(action="fork")` to enforce native structured JSON responses via `turn/start` (`outputSchema`). Choose `"never"` (default for unattended runs), `"on-request"`, or `"untrusted"`, automatically remembered across resumed and forked threads.
- **Interactive Bidirectional Approval & User-Input Bridge**: Handles native `item/commandExecution/requestApproval`, `item/fileChange/requestApproval`, `item/tool/requestUserInput`, and legacy `execCommandApproval` / `applyPatchApproval` server requests cleanly without hanging (unsupported server requests receive immediate `-32601`). Turns pause in `status: "waitingForInput"` (`ok: true`), immediately wake sync waiters and single/batch polls with redacted `pending_requests`, and resume seamlessly via `codex_control(action="respond", session_id, request_id?, decision/answers)`.
- **Thread Forking & Thread Discovery**: Branch any thread via `codex_control(action="fork", session_id, prompt?, ...)` (preserving `cwd`, `gateway`, and `approval_policy`, or immediately starting a forked turn with full round-guard & slot enforcement). Discover recent native Codex threads with `codex_status(detail="threads", limit?, search?, cwd?)` while keeping `detail="summary"` fast with zero cold-spawn.
- **Adversarial Review Mode**: Pass `adversarial: true` to `codex_review` (combinable with `base`, `commit`, `uncommitted`, and custom `prompt`) to challenge core architectural assumptions, concurrency/failure modes, security boundaries, and unnecessary complexity—surfacing concrete evidence-backed P0/P1 findings and concise P2 notes without style nits.
- **Shared Local Daemon + Streamable HTTP MCP**: Auto-spawns a private `0700`-directory Unix-socket daemon (`0600` socket, stale-PID lock recovery) or serves stateful Streamable HTTP MCP (`/mcp` + `/healthz`) with constant-time Bearer token auth, 15s SSE heartbeats, native MCP Tasks (`tasks/get`, `tasks/list`, `tasks/result`, `tasks/cancel`), `fsnotify` live `config.toml` hot-reload, pooled `ReverseProxy` zstd relay, automatic secret redaction, and SSRF-guarded HMAC-SHA256 webhooks.

---

## Quick Start

### 1. One-Line Install (macOS & Linux, `arm64` / `amd64`)

```sh
curl -fsSL https://raw.githubusercontent.com/flipped0119/codex-mcp/main/scripts/install.sh | sh
```

Pin a specific release or install directory:

```sh
VERSION=v3.2.0 INSTALL_DIR="$HOME/.local/bin" \
  sh -c "$(curl -fsSL https://raw.githubusercontent.com/flipped0119/codex-mcp/main/scripts/install.sh)"
```

### 2. Via `go install`

```bash
go install github.com/flipped0119/codex-mcp/cmd/codex-mcp@latest
```

### 3. Build from Source

Requires Go >= 1.26 (see `go.mod` for the toolchain version) and OpenAI Codex CLI (`npm install -g @openai/codex`, configured via `codex login` or `~/.codex/config.toml`).

```bash
git clone https://github.com/flipped0119/codex-mcp.git
cd codex-mcp
make install          # Builds ./codex-mcp and installs to ~/.local/bin/codex-mcp
codex-mcp --version   # codex-mcp 3.2.0
```

### 4. Register in Claude Code

```bash
# Stdio proxy with zero-config shared Unix-socket daemon (recommended locally)
claude mcp add --transport stdio codex -- ~/.local/bin/codex-mcp

# Or connect to a persistent Streamable HTTP daemon
claude mcp add --transport http codex http://127.0.0.1:8765/mcp \
  --header "Authorization: Bearer $(cat ~/.config/codex-mcp/token)"
```

### 5. Register in HappyClaw (Host Mode)

Add an MCP server in **Capabilities -> MCP Servers**:
- **Stdio**: Name `codex`, Command `/path/to/.local/bin/codex-mcp` (absolute path recommended under launchd/systemd), Args `[]` (or `["--standalone"]` to opt out of the shared daemon).
- **Streamable HTTP**: URL `http://127.0.0.1:8765/mcp` with header `Authorization: Bearer <token>`.

### 6. CLI Subcommands & Background Services

```bash
codex-mcp                                               # Stdio MCP proxy (auto-spawns shared Unix-socket daemon)
codex-mcp --standalone | standalone                     # Standalone in-process stdio MCP server
codex-mcp daemon [--socket <path|auto>]                 # Shared Unix-socket daemon
                 [--http 127.0.0.1:8765]                # Enable Streamable HTTP MCP (/mcp, /healthz)
                 [--token-file ~/.config/codex-mcp/tok] # Optional Bearer token file (0600)
codex-mcp --version | version                           # Print version
```

<details>
<summary>macOS launchd LaunchAgent & Linux systemd User Service</summary>

#### macOS (`~/Library/LaunchAgents/io.codex-mcp.daemon.plist`)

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

Load with `launchctl load ~/Library/LaunchAgents/io.codex-mcp.daemon.plist`.

#### Linux (`~/.config/systemd/user/codex-mcp.service`)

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

Enable with `systemctl --user enable --now codex-mcp.service`.

</details>

---

## 5-Tool Reference (Deferred-Loading Friendly)

`codex-mcp` intentionally preserves a minimal **5-tool** footprint so deferred-loading MCP hosts pay near-zero schema overhead.

| Tool | Purpose & Key Parameters |
| --- | --- |
| **`codex_exec`** | Start a new persistent Codex thread in any `cwd`. Supports `prompt`, `cwd`, `model`, `reasoning_effort` (`low\|medium\|high\|xhigh`), `sandbox` (`read-only\|workspace-write\|danger-full-access`), `approval_policy` (`never\|on-request\|untrusted`), `output_schema` (JSON Schema object), `gateway` (`default\|magpie`), `images`, `background`, `timeout_sec`, `on_timeout` (`detach\|interrupt`), `queue_wait_sec`, `webhook_url`, `disable_nested_mcp`, `force`, `verbose`, and MCP Tasks (`params.task`). Returns `session_id` and `round_budget`. |
| **`codex_resume`** | Continue an existing thread by `session_id` with full context, remembered `approval_policy`, and `remote_compaction`. Supports `output_schema`, `approval_policy`, `model`, `reasoning_effort`, `cwd`, `images`, `background`, `timeout_sec`, `on_timeout`, `queue_wait_sec`, `webhook_url`, `force`, `verbose`, and MCP Tasks. Returns `round_budget` (`scope: "thread_turns"`). |
| **`codex_review`** | Read-only native `review/start` using reserved review fast-lane slots. Supports `uncommitted`, `base`, `commit`, `title`, `prompt` (combinable with `base`/`commit`/`uncommitted: true`), **`adversarial: true`** (challenges architectural assumptions, concurrency/failure modes, security boundaries, and complexity; reports concrete P0/P1 findings + concise P2 notes), `disable_nested_mcp` (default `true`), `background`, `timeout_sec`, `on_timeout`, `queue_wait_sec`, `force`, `verbose`, and MCP Tasks. Returns `round_budget` (`scope: "review_cwd"`). |
| **`codex_control`** | Full lifecycle & interactive bridge via `action`:<br>• **`poll`**: Ultra-compact liveness (`phase`, `idle_sec`, `answer_chars`, `active_cmd`, `events_cursor`), single `session_id` or batch `session_ids` (1–16) with `wait_mode` (`any\|all`) & `since_cursor`/`since_cursors`, disk recovery with orphan detection, and instant wakeup on `waitingForInput`.<br>• **`respond`**: Answer pending approval (`decision`: `accept\|acceptForSession\|decline\|cancel`) or user-input (`answers`: `{qid: "str"}` \| `{qid: ["a","b"]}` \| `{qid: {answers: ["a"]}}`) requests; `request_id` is optional when exactly 1 request is pending.<br>• **`fork`**: Branch `session_id` via native `thread/fork` (`cwd`, `model`, `reasoning_effort`, `sandbox`, `approval_policy`, `gateway`); if `prompt` is also provided, immediately starts a turn on the forked thread (with `output_schema`, `round_budget`, and `parent_session_id`).<br>• **`steer`**: Inject mid-turn guidance via `turn/steer` with automatic inner-turn-ID drift retry.<br>• **`interrupt`**: Stop an active turn cleanly via `turn/interrupt` with drift retry.<br>• **`compact`**: Trigger native remote context compaction (`thread/compact/start`). |
| **`codex_status`** | Inspect CLI version, daemon state, `concurrency` slots, `round_limits`, live `config.toml` defaults, and `active_turns` (including `waitingForInput` turns, filterable by `cwd`). `detail` modes:<br>• **`summary`** (default): Fast, never cold-spawns `app-server`.<br>• **`models`**: Gateway & `app-server` model catalogs (`force_refresh: true` bypasses TTL).<br>• **`threads`**: Recent native Codex threads via `thread/list` (`limit` 1–50 default 15, `search`, `cwd`, returns compact redacted `threads` + `next_cursor`).<br>• **`full`**: Models + threads combined. |

### Interactive Approval & Input Flow

```jsonc
// 1. Start a turn with approval_policy="on-request"
codex_exec({ "prompt": "Run migration script", "approval_policy": "on-request" })
// -> { "ok": true, "status": "waitingForInput", "session_id": "thr-...", "pending_requests": [{ "request_id": "req-1", "kind": "approve_command", "command": "..." }], "hint": "..." }

// 2. Approve or answer questions
codex_control({ "action": "respond", "session_id": "thr-...", "request_id": "req-1", "decision": "accept" })
// -> { "ok": true, "action": "respond", "session_id": "thr-...", "request_id": "req-1", "remaining_pending_requests": 0 }

// 3. Continue polling until completion
codex_control({ "action": "poll", "session_id": "thr-...", "wait_sec": 180 })
```

---

## Environment Variables (All Optional)

| Variable | Default | Description |
| --- | --- | --- |
| `CODEX_MCP_DAEMON` | `1` (POSIX) | Set `0` or `false` to disable the shared local daemon and run standalone |
| `CODEX_MCP_STANDALONE` | `false` | Set `1` or `true` (or pass `--standalone`) to force standalone mode |
| `CODEX_MCP_DAEMON_DIR` | parent of `CODEX_MCP_STATE_DIR` | Directory for the `0700` daemon Unix socket (falls back to `os.TempDir()` if path > 96 bytes) |
| `CODEX_MCP_DAEMON_IDLE_TTL_SEC` | `3600` | Seconds before an idle daemon exits automatically (`0` disables) |
| `CODEX_MCP_HTTP_ADDR` | unset | Default `--http` listen address for `codex-mcp daemon` (e.g. `127.0.0.1:8765`) |
| `CODEX_MCP_HTTP_TOKEN` | unset | Bearer token for Streamable HTTP `/mcp` auth (prefer `--token-file` with `0600`) |
| `CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK` | `false` | Set `1` / `true` to permit binding `--http` to a non-loopback address |
| `CODEX_MCP_MAX_CONCURRENT_TURNS` | `16` | Global concurrent turn limit (`1`–`64`) |
| `CODEX_MCP_REVIEW_RESERVED_SLOTS` | `4` | Slots reserved exclusively for `codex_review` fast-lane (`0` to `max-1`) |
| `CODEX_MCP_QUEUE_WAIT_SEC` | `30` | Default FIFO queue wait seconds when slots are full (`0`–`120`; `0` fails fast) |
| `CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD` | `4` | Max `codex_review` rounds per `cwd` per rolling window (`0` disables) |
| `CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD` | `8` | Max `codex_exec` / `fork` starts per `cwd` per rolling window (`0` disables) |
| `CODEX_MCP_MAX_TURNS_PER_THREAD` | `8` | Max total turns (`exec` + `resume`) per thread (`0` disables; survives restarts) |
| `CODEX_MCP_ROUND_WINDOW_SEC` | `3600` | Rolling window in seconds for per-`cwd` round budgets (`60`–`86400`) |
| `CODEX_MCP_BIN` | auto-detected `codex` | Explicit path to the `codex` binary |
| `CODEX_MCP_CONFIG_FILE` | `~/.codex/config.toml` | Codex config path (watched via `fsnotify` for hot-reload and `tools/list_changed`) |
| `CODEX_MCP_API_KEY_FILE` | unset | `0600` file containing the API key for the active `config.toml` provider's `env_key` |
| `CODEX_MCP_UPSTREAM_URL` | from `config.toml` | Optional upstream base URL override routed through the pooled zstd relay |
| `CODEX_MCP_DISABLE_ZSTD_RELAY` | `false` | Set `1` / `true` to bypass the loopback zstd relay |
| `CODEX_MCP_MAGPIE_URL` | `http://127.0.0.1:3425/v1` | Local Magpie gateway URL for `gateway: "magpie"` |
| `CODEX_MCP_MAGPIE_SETTINGS` | `~/.config/magpie/settings.json` | Magpie settings file for reading `lanKey` |
| `CODEX_MCP_STATE_DIR` | `~/.local/state/codex-mcp/runs` | Directory for redacted `.ndjson` & `.latest.json` run files (`0600`, 7-day retention) |
| `CODEX_MCP_IDLE_TTL_SEC` | `1800` | Seconds of inactivity before reclaiming an idle `codex app-server` (`0` disables) |
| `CODEX_MCP_CATALOG_TTL_SEC` | `300` | Model catalog cache TTL in seconds (`10`–`86400`) |
| `CODEX_MCP_DEFAULT_WEBHOOK_URL` | unset | Default HTTP(S) webhook notified on turn completion |
| `CODEX_MCP_WEBHOOK_ALLOW_HOSTS` | loopback only | Comma-separated hostnames permitted for `webhook_url` |
| `CODEX_MCP_WEBHOOK_SECRET` | unset | Inline HMAC-SHA256 secret for `X-Codex-Signature-256` webhook signatures |
| `CODEX_MCP_WEBHOOK_SECRET_FILE` | unset | `0600` file for `X-Codex-Signature-256` HMAC-SHA256 signatures (overrides inline) |

---

## Testing

```bash
go vet ./...                                          # Static analysis
go test -count=1 -race -v ./...                       # Deterministic offline unit & integration suite (CI-safe)
CODEX_MCP_LIVE_TEST=1 go test -v -run TestLive ./...  # Live probe against local `codex app-server`
```

Or via Make:

```bash
make vet
make test-race
make test-live
```

## License

[MIT](./LICENSE)
