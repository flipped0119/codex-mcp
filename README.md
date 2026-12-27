# codex-mcp

[简体中文](./README.zh-CN.md)

A **zero-dependency** Model Context Protocol (MCP) stdio server & **shared local daemon** (`codex-mcpd`) backed by a persistent native OpenAI **`codex app-server`** (JSON-RPC 2.0 over `stdio://`).

Built for **Claude Code**, **HappyClaw**, **Cursor**, **Zed**, and any MCP host that wants to delegate coding, debugging, or independent code reviews to native OpenAI Codex—while preserving 100% of Codex's native harness, `AGENTS.md`, memories, plugins, and `remote_compaction`.

## Why `codex-mcp`?

OpenAI removed the legacy `codex mcp-server` subcommand in September 2026 in favor of `codex app-server`. Most community wrappers still spawn cold one-shot `codex exec` processes per turn. `codex-mcp` speaks `codex app-server` natively:

- **Shared local daemon (`codex-mcpd`) with zero-config auto-spawn**: By default, `codex-mcp` connects to (or atomically spawns) a detached `codex-mcpd` daemon over a private `0700`-directory Unix domain socket (`0600` socket permissions, keyed by profile hash, `<=96`-byte `sun_path` with `os.tmpdir()` fallback). Multiple concurrent MCP clients and subagents share **one** warm `codex app-server` per gateway while keeping per-client request IDs, cancellation scopes, and progress notifications isolated. If a client disconnects abruptly, in-flight turns keep running and can be observed, steered, and polled to completion by any other connected client. Automatically falls back to standalone mode if socket setup fails, or opt out explicitly via `CODEX_MCP_DAEMON=0`, `CODEX_MCP_STANDALONE=1`, or `--standalone`.
- **Zero cold-start overhead**: One persistent warm `codex app-server` per gateway serves threads across arbitrary project directories and git worktrees (`cwd`) dynamically, cutting multi-turn latency dramatically.
- **Dual-compatible MCP Tasks**: Advertises both standard MCP Tasks (`capabilities.tasks`, `execution.taskSupport: "optional"`, `params.task` augmentation on `tools/call`, `tasks/result`, `tasks/list`, `tasks/get`, `tasks/cancel`) and the `io.modelcontextprotocol/tasks` extension (`resultType: "task"`). Hosts poll out-of-band (zero model tokens spent polling), cancel cooperatively via `tasks/cancel` → `turn/interrupt`, and wake automatically on completion; older MCP hosts seamlessly fall back to `codex_control(action: "poll")`.
- **Compact incremental polling & batch poll**:
  - In-progress polls omit full `commands` / `file_changes` arrays by default, returning compact counters (`commands_count`, `commands_total`, `commands_failed`, `last_command`, `file_changes_count`, `events_cursor`) and recent events; pass `since_cursor` to receive only newer events (`seq > since_cursor`) or `verbose: true` for full arrays.
  - Completed turns return `commands_summary` (`total`, `failed`, `failed_commands`), normalized deduplicated `file_changes`, and (for non-review turns in a Git repository) a bounded `git_summary` (`changed_files`, `untracked_files`, `total_changed`, `diff_stat`), while full command logs remain persisted on disk.
  - `codex_control(action: "poll", session_ids: [...], wait_mode: "any" | "all")` batch-polls 1–16 sessions in one call.
- **Detach-on-timeout safety**: Synchronous `codex_exec`, `codex_resume`, and `codex_review` default to `on_timeout: "detach"`—if `timeout_sec` elapses while a turn is still running, they return `ok: true`, `status: "inProgress"`, `detached_on_timeout: true` without killing the work. Pass `on_timeout: "interrupt"` to explicitly send `turn/interrupt`.
- **Zero prompt & config injection**: Never emits `initialize.instructions`, never mutates `~/.codex/config.toml`, and keeps your native Codex harness, `AGENTS.md`, memories, and `remote_compaction = "v2"` untouched.
- **Dynamic catalog & config hot-reload**:
  - Watches `~/.codex/config.toml` (mtime+size cached), emits `notifications/tools/list_changed` across all connected clients when defaults change, and restarts idle app-servers cleanly without exit races.
  - Lightweight `codex_status` defaults to `detail: "summary"` without cold-spawning `app-server` or hitting network endpoints; pass `detail: "models"` / `"full"` or `force_refresh: true` to query native `model/list`, OpenAI-compatible `/models`, and Magpie `/v1/codex/models` (TTL cached via `CODEX_MCP_CATALOG_TTL_SEC`, default 5m).
- **Reliability & performance engineering**:
  - Keep-alive pooled HTTP/HTTPS + **non-blocking async `zlib.zstdCompress`** loopback relay (compatible with gateways requiring `Content-Encoding: zstd`).
  - **Idle TTL auto-reclaim** (`CODEX_MCP_IDLE_TTL_SEC`, default 30m for app-servers; `CODEX_MCP_DAEMON_IDLE_TTL_SEC`, default 60m for idle daemon exit).
  - **Concurrency guard** (`CODEX_MCP_MAX_CONCURRENT_TURNS`, default 8) and fail-fast gateway pre-checks (missing `env_key` provider key, unknown Magpie model slugs) + error deduplication.
  - **Non-blocking disk event persistence & orphan detection** (`~/.local/state/codex-mcp/runs/*.ndjson` + `*.latest.json`, `0600`, 7-day retention): records `owner_pid` and `app_server_pid`, flushes active turns synchronously on `SIGTERM`/`SIGINT` as `interrupted`, and reports dead-owner `inProgress` snapshots as `status: "orphaned"` with `resumable: true`.
- **Security by default**: Zero npm dependencies, automatic secret redaction across responses/logs/webhooks, SSRF-guarded optional `webhook_url` callbacks (loopback + explicit allowlist) with optional HMAC-SHA256 signatures.

## Exposed Tools (5 Tools — Deferred-Loading Friendly)

| Tool | Purpose |
| --- | --- |
| `codex_exec` | Start a new persistent Codex thread in any `cwd` (sync wait with `on_timeout: "detach" \| "interrupt"`, `background: true`, or MCP Tasks; supports `model`, `reasoning_effort`, `sandbox`, `gateway`, `images`, `webhook_url`, `verbose`) |
| `codex_resume` | Continue an existing thread by `session_id` with full Codex context & `remote_compaction` (same sync/detach/background/Tasks options) |
| `codex_review` | Run read-only native `review/start` (`uncommitted`, `base` branch, `commit` SHA, or custom `prompt`; supports combining `prompt` with `base`, `commit`, or `uncommitted: true`, rejects conflicting `base` + `commit`, and defaults `disable_nested_mcp: true`) |
| `codex_control` | Lifecycle control on any thread: `poll` (compact/incremental/verbose live status, batch `session_ids` with `wait_mode: "any" \| "all"`, or disk recovery with orphan detection), `steer` (`turn/steer` mid-turn), `interrupt` (`turn/interrupt`), or `compact` (`thread/compact/start`) |
| `codex_status` | Inspect CLI version (cached), daemon metadata (`mode`, `pid`, `socket`, `connected_clients`), warm `app-server` status, `active_turns`, live `config.toml` defaults, and (with `detail: "models" \| "full"` or `force_refresh: true`) dynamic model catalogs |

**Recover a running turn.** Sending `notifications/cancelled` for a pending `codex_control(action="poll", wait_sec=180)` (or disconnecting a daemon client) ends only that client's wait and leaves the turn running. After an interruption, client restart, or context compaction, inspect `codex_status.active_turns` to locate the thread by working directory, model, start time, elapsed time, or its last five redacted events, then reuse its `session_id` to `steer` or `poll` again.

## Requirements

- Node.js >= 20 (Node 22.15+ / 24+ recommended for built-in `zlib.zstdCompress`)
- OpenAI Codex CLI (`npm install -g @openai/codex`) configured via `codex login` or `~/.codex/config.toml`

## Quick Start

```bash
git clone https://github.com/flipped0119/codex-mcp.git
cd codex-mcp
npm test
```

### Register in Claude Code

```bash
claude mcp add --transport stdio codex -- node /path/to/codex-mcp/bin/codex-mcp.mjs
```

### Register in HappyClaw (Host Mode)

Add a stdio MCP server in **Capabilities → MCP Servers**:
- **Name**: `codex`
- **Command**: `node` (absolute path recommended under launchd/systemd)
- **Args**: `["/path/to/codex-mcp/bin/codex-mcp.mjs"]`

To force per-process standalone mode instead of the shared local daemon, pass `--standalone` in `Args` or set `CODEX_MCP_DAEMON=0`.

## Environment Variables (All Optional)

| Variable | Default | Description |
| --- | --- | --- |
| `CODEX_MCP_DAEMON` | `1` (enabled on POSIX) | Set `0` or `false` to disable the shared local `codex-mcpd` daemon and run standalone |
| `CODEX_MCP_STANDALONE` | `false` | Set `1` or `true` (or pass `--standalone`) to force standalone mode |
| `CODEX_MCP_DAEMON_DIR` | parent of `CODEX_MCP_STATE_DIR` | Directory for the `0700` daemon Unix socket (auto-falls back to `os.tmpdir()` if path > 96 bytes) |
| `CODEX_MCP_DAEMON_IDLE_TTL_SEC` | `3600` | Seconds before an idle `codex-mcpd` daemon (0 clients, 0 active turns) exits automatically (`0` disables) |
| `CODEX_MCP_BIN` | auto-detected `codex` | Explicit path to the `codex` binary |
| `CODEX_MCP_CONFIG_FILE` | `~/.codex/config.toml` | Codex config path (watched for hot-reload) |
| `CODEX_MCP_API_KEY_FILE` | unset | Path to a `0600` file containing the API key for the active `config.toml` provider's `env_key` (never stored in MCP config) |
| `CODEX_MCP_UPSTREAM_URL` | from `config.toml` | Optional upstream base URL override routed through the pooled async zstd relay |
| `CODEX_MCP_DISABLE_ZSTD_RELAY` | `false` | Set `1` / `true` to bypass the loopback zstd relay |
| `CODEX_MCP_MAGPIE_URL` | `http://127.0.0.1:3425/v1` | Local Magpie gateway URL for `gateway: "magpie"` |
| `CODEX_MCP_MAGPIE_SETTINGS` | `~/.config/magpie/settings.json` | Magpie settings file for reading `lanKey` |
| `CODEX_MCP_STATE_DIR` | `~/.local/state/codex-mcp/runs` | Directory for redacted `.ndjson` & `.latest.json` run files |
| `CODEX_MCP_IDLE_TTL_SEC` | `1800` | Seconds of inactivity before reclaiming idle `codex app-server` (`0` disables) |
| `CODEX_MCP_MAX_CONCURRENT_TURNS` | `8` | Maximum simultaneous in-flight Codex turns |
| `CODEX_MCP_CATALOG_TTL_SEC` | `300` | Model catalog cache TTL in seconds |
| `CODEX_MCP_DEFAULT_WEBHOOK_URL` | unset | Default HTTP(S) webhook notified on turn completion |
| `CODEX_MCP_WEBHOOK_ALLOW_HOSTS` | loopback only | Comma-separated hostnames permitted for `webhook_url` |
| `CODEX_MCP_WEBHOOK_SECRET_FILE` | unset | `0600` file for `X-Codex-Signature-256` HMAC-SHA256 webhook signatures |

## Testing

```bash
npm test            # Deterministic offline suite (CI-safe)
npm run test:live   # Also probes your local `codex app-server` (standalone + isolated daemon)
```

## License

MIT
