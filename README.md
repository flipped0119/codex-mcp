# codex-mcp

[简体中文](./README.zh-CN.md)

A **pure-Go** Model Context Protocol (MCP) server, **shared local Unix-socket daemon**, and **Streamable HTTP MCP daemon** backed by a persistent native OpenAI **`codex app-server`** (JSON-RPC 2.0 over `stdio://`).

Built for **Claude Code**, **HappyClaw**, **Cursor**, **Zed**, and any MCP host that delegates coding, debugging, or independent code reviews to native OpenAI Codex—with zero Node.js runtime, millisecond startup, and 100% preservation of Codex's native harness, `AGENTS.md`, memories, plugins, and `remote_compaction`.

## Why `codex-mcp` v3.0.0?

OpenAI removed the legacy `codex mcp-server` subcommand in September 2026 in favor of `codex app-server`. Most community wrappers still spawn cold one-shot `codex exec` processes per turn. `codex-mcp` v3.0.0 is a single native Go binary speaking `codex app-server` natively:

- **Single native Go binary built on proven OSS libraries (zero Node.js)**: Fast startup, low memory footprint, race-detector-verified concurrency, powered by `github.com/mark3labs/mcp-go` (MCP protocol, stdio, Streamable HTTP, native MCP Tasks), `github.com/BurntSushi/toml` (`config.toml` parsing), `github.com/fsnotify/fsnotify` (event-driven hot-reload), `net/http/httputil.ReverseProxy` + `github.com/klauspost/compress/zstd` (pooled zstd relay), `golang.org/x/sync/semaphore` (FIFO concurrency limiter), and `github.com/hashicorp/golang-lru/v2` (bounded in-memory caches).
- **Shared local Unix-socket daemon with zero-config auto-spawn**: By default, `codex-mcp` connects to (or atomically spawns) a detached `codex-mcp daemon` over a private `0700`-directory Unix domain socket (`0600` socket permissions, keyed by 12-hex profile hash, `<=96`-byte `sun_path` guard with `os.TempDir()` fallback, and atomic exclusive lockfile with stale-PID recovery). Multiple concurrent MCP clients and subagents share **one** warm `codex app-server` per gateway while isolating per-client sessions, cancellation scopes, and progress notifications. If a client disconnects abruptly, running turns stay alive and can be observed, steered, and polled to completion by any other connected client. Falls back seamlessly to standalone mode if socket setup fails, or opt out explicitly via `--standalone`, `standalone`, `CODEX_MCP_DAEMON=0`, or `CODEX_MCP_STANDALONE=1`.
- **Streamable HTTP MCP transport (`/mcp` + `/healthz`)**: Powered by `mark3labs/mcp-go`'s stateful `StreamableHTTPServer`. Run `codex-mcp daemon --http 127.0.0.1:8765 --token-file ~/.config/codex-mcp/token` (optionally combined with `--socket auto`) to serve remote/local HTTP MCP clients over `POST /mcp` (JSON or SSE with `notifications/progress` and 15s heartbeats), `GET /mcp` (SSE `notifications/tools/list_changed` stream), `DELETE /mcp` (session teardown), and `GET /healthz`. Enforces loopback binding by default, constant-time Bearer token auth, 2h idle session TTL, 32 MiB request body cap, `WriteTimeout: 0` for long polls, and ensures HTTP client disconnects cancel only the wait—never the underlying Codex turn.
- **Semaphore concurrency queue + review fast-lane**: Backed by dual `golang.org/x/sync/semaphore` limiters supporting up to **16** concurrent turns by default (`CODEX_MCP_MAX_CONCURRENT_TURNS`) with **4** slots reserved exclusively for `codex_review` (`CODEX_MCP_REVIEW_RESERVED_SLOTS`) so code reviews never starve behind heavy `codex_exec` bursts. Overflow requests wait up to **30s** in a bounded FIFO queue (`CODEX_MCP_QUEUE_WAIT_SEC` or per-call `queue_wait_sec`, `0` to fail fast) and wake immediately when a slot frees up; client cancellation aborts queue waiting cleanly.
- **Ultra-compact in-progress payloads & liveness phases**:
  - In-progress polls omit full `commands` / `file_changes` arrays by default, returning compact liveness telemetry (`phase`: `starting` / `thinking` / `running_cmd` / `streaming_answer`, `idle_sec`, `answer_chars`, `active_cmd`, `commands_total`, `commands_failed`, `last_command`, `file_changes_count`, `events_cursor`, and up to 5 compact recent events). Pass `since_cursor` (or per-session `since_cursors` in batch poll) for incremental events, or `verbose: true` for full arrays.
  - Completed turns return `commands_summary` (`total`, `failed`, `failed_commands`), normalized deduplicated `file_changes`, and (for non-review turns in a Git repository) a bounded `git_summary` (`changed_files`, `untracked_files`, `total_changed`, `diff_stat`), while full logs remain persisted on disk.
  - `codex_control(action: "poll", session_ids: [...], wait_mode: "any" | "all", since_cursors: {...})` batch-polls 1–16 sessions in one call.
- **Native MCP Tasks (`mark3labs/mcp-go`)**: Advertises standard MCP Tasks (`capabilities.tasks`, `execution.taskSupport: "optional"` on `codex_exec`, `codex_resume`, and `codex_review`, `params.task` augmentation on `tools/call`, plus `tasks/get`, `tasks/list`, `tasks/result`, and `tasks/cancel` which interrupts the underlying Codex turn cleanly).
- **Resilient `review/start` & `fsnotify` config hot-reload**:
  - Tracks `review/start` inner `ActiveTurnID` drift automatically and transparently retries `turn/steer` / `turn/interrupt` on `expected active turn id` mismatches.
  - Watches `~/.codex/config.toml`'s parent directory via `fsnotify` (handling atomic editor save-via-rename with mtime+size caching), broadcasts `notifications/tools/list_changed` across Unix-socket and HTTP SSE clients, and restarts idle app-servers without exit races.
- **Detach-on-timeout safety & persistence**:
  - Synchronous `codex_exec`, `codex_resume`, and `codex_review` default to `on_timeout: "detach"` (returning `ok: true`, `status: "inProgress"`, `detached_on_timeout: true` while work continues in background). Pass `on_timeout: "interrupt"` to explicitly send `turn/interrupt`.
  - Per-session serialized async `.ndjson` event logs and atomic `.latest.json` snapshots (`~/.local/state/codex-mcp/runs/`, `0600`, 7-day retention) with synchronous `SIGTERM`/`SIGINT` flush and dead-`owner_pid` orphan detection (`status: "orphaned"`, `resumable: true`).
- **Pooled `ReverseProxy` zstd relay & security by default**:
  - `httputil.ReverseProxy` loopback relay with persistent keep-alive `http.Transport` pool, `sync.Pool`-pooled `klauspost/compress/zstd` request compression (`>= 4096` bytes on POST/PUT), and `FlushInterval: -1` zero-buffer SSE flushing.
  - Automatic secret redaction across responses, logs, and webhooks; SSRF-guarded `webhook_url` callbacks (loopback + explicit allowlist) with optional HMAC-SHA256 (`X-Codex-Signature-256`) signatures.

## Exposed Tools (5 Tools — Deferred-Loading Friendly)

| Tool | Purpose |
| --- | --- |
| `codex_exec` | Start a new persistent Codex thread in any `cwd` (sync wait with `on_timeout: "detach" \| "interrupt"`, `background: true`, or MCP Tasks; supports `model`, `reasoning_effort`, `sandbox`, `gateway`, `images`, `webhook_url`, `queue_wait_sec`, `verbose`) |
| `codex_resume` | Continue an existing thread by `session_id` with full Codex context & `remote_compaction` (same sync/detach/background/Tasks/queue options) |
| `codex_review` | Run read-only native `review/start` (`uncommitted`, `base` branch, `commit` SHA, or custom `prompt`; combinable `prompt` with `base`, `commit`, or `uncommitted: true`, rejects conflicting `base` + `commit`, defaults `disable_nested_mcp: true`, uses reserved review fast-lane slots) |
| `codex_control` | Lifecycle control on any thread: `poll` (ultra-compact liveness/incremental/verbose status, batch `session_ids` with `wait_mode: "any" \| "all"` and `since_cursors`, or disk recovery with orphan detection), `steer` (`turn/steer` mid-turn with drift retry), `interrupt` (`turn/interrupt` with drift retry), or `compact` (`thread/compact/start`) |
| `codex_status` | Inspect CLI version (cached), daemon metadata (`mode`, `pid`, `socket`, `http_addr`, `connected_clients`), `concurrency` slot breakdown, warm `app-server` status, `active_turns` (optional `cwd` prefix filter, max 2 compact events per turn), live `config.toml` defaults, and (with `detail: "models" \| "full"` or `force_refresh: true`) dynamic model catalogs |

**Recover a running turn.** Sending `notifications/cancelled` for a pending `codex_control(action="poll", wait_sec=180)` (or disconnecting a Unix-socket / HTTP client) ends only that client's wait and leaves the turn running. After an interruption, client restart, or context compaction, call `codex_status` (optionally with `cwd`) to inspect `active_turns` (`phase`, `idle_sec`, `answer_chars`, `active_cmd`, and recent events), then reuse `session_id` to `steer` or `poll` again.

## Requirements

- Go >= 1.26 (only required to build from source)
- OpenAI Codex CLI (`npm install -g @openai/codex`) configured via `codex login` or `~/.codex/config.toml`

## Installation

### Via `go install`

```bash
go install github.com/flipped0119/codex-mcp/cmd/codex-mcp@latest
```

### Build & Install from Source

```bash
git clone https://github.com/flipped0119/codex-mcp.git
cd codex-mcp
make install          # Builds ./codex-mcp and installs to ~/.local/bin/codex-mcp
codex-mcp --version   # codex-mcp 3.0.0
```

## Usage & Client Setup

### CLI Subcommands

```bash
codex-mcp                                              # Stdio MCP proxy (auto-spawns shared Unix-socket daemon)
codex-mcp --standalone | standalone                    # Standalone in-process stdio MCP server
codex-mcp daemon [--socket <path|auto>]                # Shared Unix-socket daemon
                 [--http 127.0.0.1:8765]               # Enable Streamable HTTP MCP (/mcp, /healthz)
                 [--token-file ~/.config/codex-mcp/tok]# Optional Bearer token file for HTTP auth
codex-mcp --version | version                          # Print version
```

### Register in Claude Code (Stdio Auto-Daemon)

```bash
claude mcp add --transport stdio codex -- ~/.local/bin/codex-mcp
```

### Register in Claude Code (Streamable HTTP Daemon)

```bash
claude mcp add --transport http codex http://127.0.0.1:8765/mcp \
  --header "Authorization: Bearer $(cat ~/.config/codex-mcp/token)"
```

### Register in HappyClaw (Host Mode)

Add a stdio MCP server in **Capabilities -> MCP Servers**:
- **Name**: `codex`
- **Command**: `/path/to/.local/bin/codex-mcp` (absolute path recommended under launchd/systemd)
- **Args**: `[]` (or `["--standalone"]` to disable the shared daemon)

Or connect to the persistent Streamable HTTP daemon at `http://127.0.0.1:8765/mcp` with a Bearer token header.

### Running as a Background Service

#### macOS (`launchd` LaunchAgent)

Create `~/Library/LaunchAgents/io.codex-mcp.daemon.plist`:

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

#### Linux (`systemd` User Service)

Create `~/.config/systemd/user/codex-mcp.service`:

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

## Environment Variables (All Optional)

| Variable | Default | Description |
| --- | --- | --- |
| `CODEX_MCP_DAEMON` | `1` (enabled on POSIX) | Set `0` or `false` to disable the shared local daemon and run standalone |
| `CODEX_MCP_STANDALONE` | `false` | Set `1` or `true` (or pass `--standalone`) to force standalone mode |
| `CODEX_MCP_DAEMON_DIR` | parent of `CODEX_MCP_STATE_DIR` | Directory for the `0700` daemon Unix socket (auto-falls back to `os.TempDir()` if path > 96 bytes) |
| `CODEX_MCP_DAEMON_IDLE_TTL_SEC` | `3600` | Seconds before an idle daemon (0 clients, 0 active turns, 0 HTTP inflight) exits automatically (`0` disables) |
| `CODEX_MCP_HTTP_ADDR` | unset | Default `--http` listen address for `codex-mcp daemon` (e.g. `127.0.0.1:8765`) |
| `CODEX_MCP_HTTP_TOKEN` | unset | Bearer token for Streamable HTTP `/mcp` authentication (prefer `--token-file` with `0600` permissions) |
| `CODEX_MCP_HTTP_ALLOW_NON_LOOPBACK` | `false` | Set `1` / `true` to allow binding `--http` to a non-loopback interface |
| `CODEX_MCP_MAX_CONCURRENT_TURNS` | `16` | Maximum simultaneous in-flight Codex turns (`1`–`64`) |
| `CODEX_MCP_REVIEW_RESERVED_SLOTS` | `4` | Slots reserved exclusively for `codex_review` fast-lane (`0` to `max-1`) |
| `CODEX_MCP_QUEUE_WAIT_SEC` | `30` | Default seconds to wait in queue when concurrency slots are full (`0`–`120`; `0` fails fast) |
| `CODEX_MCP_MAX_REVIEW_ROUNDS_PER_CWD` | `4` | Max `codex_review` rounds per `cwd` within the rolling window (`0` disables; stops runaway review-fix loops) |
| `CODEX_MCP_MAX_EXEC_ROUNDS_PER_CWD` | `8` | Max `codex_exec` starts per `cwd` within the rolling window (`0` disables) |
| `CODEX_MCP_MAX_TURNS_PER_THREAD` | `8` | Max total turns (`codex_exec` + `codex_resume`) per Codex thread/session ID (`0` disables; survives daemon restart) |
| `CODEX_MCP_ROUND_WINDOW_SEC` | `3600` | Rolling window in seconds for per-`cwd` review/exec round limits (`60`–`86400`) |
| `CODEX_MCP_BIN` | auto-detected `codex` | Explicit path to the `codex` binary |
| `CODEX_MCP_CONFIG_FILE` | `~/.codex/config.toml` | Codex config path (watched for hot-reload and `tools/list_changed`) |
| `CODEX_MCP_API_KEY_FILE` | unset | Path to a `0600` file containing the API key for the active `config.toml` provider's `env_key` |
| `CODEX_MCP_UPSTREAM_URL` | from `config.toml` | Optional upstream base URL override routed through the pooled zstd relay |
| `CODEX_MCP_DISABLE_ZSTD_RELAY` | `false` | Set `1` / `true` to bypass the loopback zstd relay |
| `CODEX_MCP_MAGPIE_URL` | `http://127.0.0.1:3425/v1` | Local Magpie gateway URL for `gateway: "magpie"` |
| `CODEX_MCP_MAGPIE_SETTINGS` | `~/.config/magpie/settings.json` | Magpie settings file for reading `lanKey` |
| `CODEX_MCP_STATE_DIR` | `~/.local/state/codex-mcp/runs` | Directory for redacted `.ndjson` & `.latest.json` run files |
| `CODEX_MCP_IDLE_TTL_SEC` | `1800` | Seconds of inactivity before reclaiming idle `codex app-server` (`0` disables) |
| `CODEX_MCP_CATALOG_TTL_SEC` | `300` | Model catalog cache TTL in seconds (`10`–`86400`) |
| `CODEX_MCP_DEFAULT_WEBHOOK_URL` | unset | Default HTTP(S) webhook notified on turn completion |
| `CODEX_MCP_WEBHOOK_ALLOW_HOSTS` | loopback only | Comma-separated hostnames permitted for `webhook_url` |
| `CODEX_MCP_WEBHOOK_SECRET` | unset | Inline HMAC-SHA256 secret for `X-Codex-Signature-256` webhook signatures |
| `CODEX_MCP_WEBHOOK_SECRET_FILE` | unset | `0600` file for `X-Codex-Signature-256` HMAC-SHA256 webhook signatures (takes precedence over inline) |

## Testing

```bash
go vet ./...                                          # Static analysis
go test -race -v ./...                                # Deterministic offline unit & integration suite (CI-safe)
CODEX_MCP_LIVE_TEST=1 go test -v -run TestLive ./...  # Live probe against local `codex app-server` (standalone + Unix daemon + HTTP daemon)
```

Or via Make:

```bash
make vet
make test-race
make test-live
```

## License

MIT
