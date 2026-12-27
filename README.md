# codex-mcp

[简体中文](./README.zh-CN.md)

A **zero-dependency** Model Context Protocol (MCP) stdio server backed by a persistent native OpenAI **`codex app-server`** (JSON-RPC 2.0 over `stdio://`).

Built for **Claude Code**, **HappyClaw**, **Cursor**, **Zed**, and any MCP host that wants to delegate coding, debugging, or independent code reviews to native OpenAI Codex—while preserving 100% of Codex's native harness, `AGENTS.md`, memories, plugins, and `remote_compaction`.

## Why `codex-mcp`?

OpenAI removed the legacy `codex mcp-server` subcommand in September 2026 in favor of `codex app-server`. Most community wrappers still spawn cold one-shot `codex exec` processes per turn. `codex-mcp` speaks `codex app-server` natively:

- **Zero cold-start overhead**: One persistent warm `codex app-server` per gateway serves threads across arbitrary project directories and git worktrees (`cwd`) dynamically, cutting multi-turn latency dramatically.
- **Native MCP Tasks (`io.modelcontextprotocol/tasks`, `2026-07-28` / SEP-2663)**: When a host supports MCP Tasks (e.g. Claude Code `2.1.319+`), `background: true` returns a flat `resultType: "task"` handle. The host polls `tasks/get` out-of-band (zero model tokens spent polling), cancels cooperatively via `tasks/cancel` → `turn/interrupt`, and wakes the agent automatically upon completion. Older MCP hosts seamlessly fall back to `codex_control(action: "poll")`.
- **Zero prompt & config injection**: Never emits `initialize.instructions`, never mutates `~/.codex/config.toml`, and keeps your native Codex harness, `AGENTS.md`, memories, and `remote_compaction = "v2"` untouched.
- **Dynamic catalog & config loading**:
  - Watches `~/.codex/config.toml` (mtime+size cached) and emits `notifications/tools/list_changed` when defaults change, reloading idle app-server processes automatically.
  - Dynamically discovers models via native `app-server` `model/list`, OpenAI-compatible `/models`, and local Magpie `/v1/codex/models` with TTL caching (`CODEX_MCP_CATALOG_TTL_SEC`, default 5m) and `force_refresh: true`.
- **Performance engineering**:
  - Keep-alive pooled HTTP/HTTPS + **non-blocking async `zlib.zstdCompress`** loopback relay (compatible with gateways requiring `Content-Encoding: zstd`).
  - **Idle TTL auto-reclaim** (`CODEX_MCP_IDLE_TTL_SEC`, default 30m) frees memory when no turns are active.
  - **Concurrency guard** (`CODEX_MCP_MAX_CONCURRENT_TURNS`, default 8) protects host resources.
  - **Non-blocking disk event persistence** (`~/.local/state/codex-mcp/runs/*.ndjson` + `*.latest.json`, 0600, 7-day retention) allows post-restart recovery via `codex_control(action: "poll")`.
- **Security by default**: Zero npm dependencies, automatic secret redaction across responses/logs/webhooks, SSRF-guarded optional `webhook_url` callbacks (loopback + explicit allowlist) with optional HMAC-SHA256 signatures.

## Exposed Tools (5 Tools — Deferred-Loading Friendly)

| Tool | Purpose |
| --- | --- |
| `codex_exec` | Start a new persistent Codex thread in any `cwd` (sync wait or `background: true` MCP Task; supports `model`, `reasoning_effort`, `sandbox`, `gateway`, `images`, `webhook_url`) |
| `codex_resume` | Continue an existing thread by `session_id` with full Codex context & `remote_compaction` |
| `codex_review` | Run read-only native `review/start` (`uncommitted`, `base` branch, `commit` SHA, or custom `prompt`) |
| `codex_control` | Lifecycle control on any thread: `poll` (live status / disk recovery), `steer` (`turn/steer` mid-turn), `interrupt` (`turn/interrupt`), or `compact` (`thread/compact/start`) |
| `codex_status` | Inspect CLI version, warm `app-server` status, active turns, live `config.toml` defaults, and dynamic model catalogs |

**Recover a running turn.** Sending `notifications/cancelled` for a pending `codex_control(action="poll", wait_sec=30)` ends only the wait and returns `poll_cancelled: true`. The turn keeps running. After an interruption or context compaction, use `codex_status.active_turns` to find the thread by working directory, model, start time, elapsed time, or its last five redacted events. Reuse its `session_id` to `steer` or `poll` again.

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

## Environment Variables (All Optional)

| Variable | Default | Description |
| --- | --- | --- |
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
npm run test:live   # Also probes your local `codex app-server`
```

## License

MIT
