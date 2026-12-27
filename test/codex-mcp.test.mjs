#!/usr/bin/env node
/**
 * Comprehensive automated test suite for @flipped0119/codex-mcp v2.3.0.
 *
 * Default (`npm test`): deterministic, self-contained, zero external network
 * calls (CI-safe on macOS/Linux/Node 20+).
 * Optional (`npm run test:live`): additionally probes the local native
 * `codex app-server` binary (both standalone and isolated shared daemon).
 */
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';
import zlib from 'node:zlib';

import {
  CodexAppServerClient,
  collectGitSummary,
  createTurnRecord,
  gatewayByThread,
  latestTurnByThread,
  loadedThreadsByGateway,
  markThreadLoaded,
} from '../src/app-server.mjs';
import { buildChildEnv, MAX_TRACKED_TURNS } from '../src/config.mjs';
import {
  ensurePrivateDir,
  releaseLock,
  tryAcquireLock,
} from '../src/daemon.mjs';
import { isProcessAlive } from '../src/persistence.mjs';
import {
  closeAllZstdRelays,
  ensureZstdRelayForBaseUrl,
} from '../src/zstd-relay.mjs';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const BIN = path.join(ROOT, 'bin', 'codex-mcp.mjs');
const DAEMON_BIN = path.join(ROOT, 'bin', 'codex-mcpd.mjs');
const RUN_LIVE = process.argv.includes('--live');

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitUntil(fn, timeoutMs = 4000, intervalMs = 25) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = null;
  while (Date.now() < deadline) {
    try {
      const val = await fn();
      if (val) return val;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  if (lastErr) throw lastErr;
  throw new Error(`waitUntil timed out after ${timeoutMs}ms`);
}

async function waitForChildExit(child, timeoutMs = 5000) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  await Promise.race([
    new Promise((resolve) => child.once('exit', resolve)),
    sleep(timeoutMs),
  ]);
}

async function killPidAndWait(pid, timeoutMs = 5000) {
  if (!Number.isInteger(pid) || pid <= 0) return;
  if (!isProcessAlive(pid)) return;
  try {
    process.kill(pid, 'SIGTERM');
  } catch {
    return;
  }
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (!isProcessAlive(pid)) return;
    await sleep(30);
  }
  try {
    process.kill(pid, 'SIGKILL');
  } catch {
    // ignore
  }
}

function startMcpClient(extraEnv = {}, extraArgs = [], { cwd } = {}) {
  const child = spawn(process.execPath, [BIN, ...extraArgs], {
    stdio: ['pipe', 'pipe', 'pipe'],
    env: { ...process.env, ...extraEnv },
    ...(cwd ? { cwd } : {}),
  });
  let stderr = '';
  child.stderr.on('data', (c) => {
    stderr += c.toString('utf8');
  });
  const rl = readline.createInterface({ input: child.stdout });
  const pending = new Map();
  const notifications = [];
  rl.on('line', (line) => {
    if (!line.trim()) return;
    const msg = JSON.parse(line);
    if (msg.id !== undefined && pending.has(msg.id)) {
      const resolve = pending.get(msg.id);
      pending.delete(msg.id);
      resolve(msg);
    } else if (msg.method) {
      notifications.push(msg);
    }
  });
  let nextId = 1;
  const notify = (method, params) =>
    child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method, params })}\n`);
  const rpcWithId = (method, params, timeoutMs = 25_000) => {
    const id = nextId++;
    let timer = null;
    const response = new Promise((resolve, reject) => {
      timer = setTimeout(
        () => reject(new Error(`RPC timeout for ${method}\nstderr: ${stderr}`)),
        timeoutMs,
      );
      timer.unref?.();
      pending.set(id, (msg) => {
        clearTimeout(timer);
        resolve(msg);
      });
      child.stdin.write(
        `${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`,
      );
    });
    const dispose = () => {
      clearTimeout(timer);
      pending.delete(id);
    };
    return { id, response, dispose };
  };
  const rpc = (method, params, timeoutMs = 25_000) =>
    rpcWithId(method, params, timeoutMs).response;
  return { child, rpc, rpcWithId, notify, notifications, getStderr: () => stderr };
}

async function parseToolResult(responsePromise) {
  const resp = await responsePromise;
  return JSON.parse(resp.result.content[0].text);
}

function writeFakeCodexStub(stubPath) {
  fs.writeFileSync(
    stubPath,
    `#!/usr/bin/env node
import readline from 'node:readline';
const args = process.argv.slice(2);
if (args[0] === '--version') {
  console.log('codex-cli 0.180.0-stub');
  process.exit(0);
}
const hasNoMcp = args.includes('mcp_servers={}');
// Slight delay on SIGTERM exit(0) to exercise P0-2 hot-reload race handling.
process.on('SIGTERM', () => {
  setTimeout(() => process.exit(0), 25);
});
const send = (o) => process.stdout.write(JSON.stringify(o) + '\\n');
let threadCounter = 0;
let turnCounter = 0;
const threadCwds = new Map();
const activeTimers = new Map();
const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  if (!line.trim()) return;
  const m = JSON.parse(line);
  if (m.id === undefined) return;
  if (m.method === 'initialize') {
    send({ id: m.id, result: { userAgent: 'codex-stub/0.180.0', codexHome: '/tmp', platformFamily: 'unix', platformOs: 'linux' } });
  } else if (m.method === 'model/list') {
    send({ id: m.id, result: { data: [{ id: 'gpt-6.3-astra', displayName: 'GPT 6.3 Astra', isDefault: true, defaultReasoningEffort: 'high' }], nextCursor: null } });
  } else if (m.method === 'thread/start') {
    const tid = 'thr-' + process.pid + '-' + (++threadCounter);
    threadCwds.set(tid, m.params.cwd || '/tmp');
    send({ id: m.id, result: { thread: { id: tid }, model: m.params.model || 'gpt-6.3-astra', modelProvider: 'custom', cwd: m.params.cwd || '/tmp', approvalPolicy: 'never', reasoningEffort: 'high' } });
  } else if (m.method === 'thread/resume') {
    send({ id: m.id, result: { thread: { id: m.params.threadId }, model: m.params.model || 'gpt-6.3-astra', modelProvider: 'custom', cwd: m.params.cwd || threadCwds.get(m.params.threadId) || '/tmp', approvalPolicy: 'never', reasoningEffort: 'high' } });
  } else if (m.method === 'turn/start') {
    const turnId = 'turn-' + (++turnCounter);
    const tid = m.params.threadId;
    const text = m.params.input?.[0]?.text || '';
    const cwd = m.params.cwd || threadCwds.get(tid) || '/tmp';

    if (text === 'FAST_SAME_CHUNK') {
      const resp = JSON.stringify({ id: m.id, result: { turn: { id: turnId, status: 'inProgress', items: [] } } });
      const msgNotif = JSON.stringify({
        method: 'item/completed',
        params: {
          threadId: tid,
          turnId,
          completedAtMs: Date.now(),
          item: { type: 'agentMessage', id: 'am-fast', text: 'SAME_CHUNK_OK:' + turnId },
        },
      });
      const doneNotif = JSON.stringify({
        method: 'turn/completed',
        params: { threadId: tid, turn: { id: turnId, status: 'completed', items: [], durationMs: 2 } },
      });
      process.stdout.write(resp + '\\n' + msgNotif + '\\n' + doneNotif + '\\n');
      return;
    }

    if (text === 'LONG_SECRET_BOUNDARY') {
      send({ id: m.id, result: { turn: { id: turnId, status: 'inProgress', items: [] } } });
      setTimeout(() => {
        const key = process.env.CUSTOM_GATEWAY_KEY || 'sk-fallback-secret-000000';
        const longText = 'A'.repeat(59_990) + key + 'B'.repeat(500);
        send({
          method: 'item/completed',
          params: {
            threadId: tid,
            turnId,
            completedAtMs: Date.now(),
            item: { type: 'agentMessage', id: 'am-long', text: longText },
          },
        });
        send({ method: 'turn/completed', params: { threadId: tid, turn: { id: turnId, status: 'completed', items: [], durationMs: 5 } } });
      }, 15);
      return;
    }

    send({ id: m.id, result: { turn: { id: turnId, status: 'inProgress', items: [] } } });

    if (text === 'ERR_DUP') {
      setTimeout(() => {
        send({ method: 'error', params: { threadId: tid, turnId, willRetry: false, error: { message: 'upstream rate limit exceeded' } } });
        send({ method: 'error', params: { threadId: tid, turnId, willRetry: false, error: { message: 'upstream rate limit exceeded' } } });
        send({ method: 'turn/completed', params: { threadId: tid, turn: { id: turnId, status: 'failed', items: [], durationMs: 12, error: { message: 'upstream rate limit exceeded' } } } });
      }, 15);
      return;
    }

    let delay = 20;
    if (text === 'SLOW_TIMEOUT_DETACH' || text === 'SLOW_TIMEOUT_INTERRUPT') delay = 11_400;
    else if (text === 'SLOW_POLL' || text === 'SLOW_DAEMON' || text === 'SLOW_DELAYED_CANCEL') delay = 1600;
    else if (text === 'SLOW_SHUTDOWN') delay = 5000;
    else if (text === 'SLOW_MEDIUM') delay = 1100;
    else if (text === 'SLOW_FAST') delay = 220;
    else if (text.includes('SLOW')) delay = 260;

    let extraTimer = null;
    if (text === 'SLOW_TIMEOUT_DETACH') {
      // Emit a command event AFTER the 10s sync timeout detaches (at 10.4s)
      extraTimer = setTimeout(() => {
        send({ method: 'item/started', params: { threadId: tid, turnId, item: { type: 'commandExecution', command: 'post-detach-cmd' } } });
      }, 10_400);
    }

    const t = setTimeout(() => {
      if (extraTimer) clearTimeout(extraTimer);
      activeTimers.delete(tid);
      send({
        method: 'item/completed',
        params: {
          threadId: tid,
          turnId,
          completedAtMs: Date.now(),
          item: {
            type: 'fileChange',
            id: 'fc1',
            status: 'completed',
            changes: [
              { path: 'src/app.ts', kind: { type: 'update' } },
              { path: 'src/app.ts', kind: { type: 'update' } },
              { path: 'src/new.ts', kind: { action: 'add' } },
            ],
          },
        },
      });
      send({
        method: 'item/completed',
        params: {
          threadId: tid,
          turnId,
          completedAtMs: Date.now(),
          item: {
            type: 'agentMessage',
            id: 'am1',
            text: 'PID=' + process.pid + ':NOMCP=' + (hasNoMcp ? '1' : '0') + ':CWD=' + cwd + ':MSG=' + text + ':KEY=' + (process.env.CUSTOM_GATEWAY_KEY || ''),
          },
        },
      });
      send({ method: 'thread/tokenUsage/updated', params: { threadId: tid, turnId, tokenUsage: { last: { inputTokens: 100, outputTokens: 12 }, total: { inputTokens: 100, outputTokens: 12 }, modelContextWindow: 200000 } } });
      send({ method: 'turn/completed', params: { threadId: tid, turn: { id: turnId, status: 'completed', items: [], durationMs: delay } } });
    }, delay);
    activeTimers.set(tid, { timer: t, extraTimer, turnId, delayedCancel: text === 'SLOW_DELAYED_CANCEL' });
  } else if (m.method === 'turn/steer') {
    const { threadId, expectedTurnId: turnId } = m.params;
    const steerText = m.params.input?.[0]?.text || '';
    if (activeTimers.get(threadId)?.turnId !== turnId) {
      send({ id: m.id, error: { code: -32000, message: 'turn is no longer active' } });
      return;
    }
    if (steerText === 'emit_batch') {
      for (let i = 1; i <= 4; i++) {
        const command = 'step ' + i + ' ' + (process.env.CUSTOM_GATEWAY_KEY || '');
        send({ method: 'item/started', params: { threadId, turnId, item: { type: 'commandExecution', command } } });
        send({
          method: 'item/completed',
          params: {
            threadId,
            turnId,
            item: {
              type: 'commandExecution',
              command,
              exitCode: i === 2 ? 2 : 0,
              status: i === 2 ? 'failed' : 'completed',
            },
          },
        });
      }
      send({
        method: 'item/completed',
        params: {
          threadId,
          turnId,
          item: {
            type: 'fileChange',
            id: 'fc-steer',
            status: 'completed',
            changes: [{ path: 'src/in-progress.ts', kind: { type: 'update' } }],
          },
        },
      });
    } else if (steerText === 'continue') {
      for (let i = 1; i <= 7; i++) {
        const command = 'step ' + i + ' ' + (process.env.CUSTOM_GATEWAY_KEY || '');
        send({ method: 'item/started', params: { threadId, turnId, item: { type: 'commandExecution', command } } });
      }
    }
    send({ id: m.id, result: { turnId } });
  } else if (m.method === 'turn/interrupt') {
    const entry = activeTimers.get(m.params.threadId);
    if (entry) {
      clearTimeout(entry.timer);
      if (entry.extraTimer) clearTimeout(entry.extraTimer);
      activeTimers.delete(m.params.threadId);
      if (entry.delayedCancel) {
        send({ id: m.id, result: {} });
        setTimeout(() => {
          send({ method: 'turn/completed', params: { threadId: m.params.threadId, turn: { id: m.params.turnId, status: 'interrupted', items: [], durationMs: 25 } } });
        }, 30);
        return;
      }
      send({ method: 'turn/completed', params: { threadId: m.params.threadId, turn: { id: m.params.turnId, status: 'interrupted', items: [], durationMs: 5 } } });
    }
    send({ id: m.id, result: {} });
  } else if (m.method === 'review/start') {
    const turnId = 'turn-' + (++turnCounter);
    const tid = m.params.threadId;
    const target = m.params.target || {};
    const revCwd = threadCwds.get(tid) || '/tmp';
    send({ id: m.id, result: { reviewThreadId: tid, turn: { id: turnId, status: 'inProgress', items: [] } } });
    setTimeout(() => {
      send({
        method: 'item/completed',
        params: {
          threadId: tid,
          turnId,
          completedAtMs: Date.now(),
          item: {
            type: 'exitedReviewMode',
            id: 'rev1',
            review: 'REVIEW_OK:' + target.type + ':NOMCP=' + (hasNoMcp ? '1' : '0') + ':CWD=' + revCwd + ':TARGET=' + JSON.stringify(target),
          },
        },
      });
      send({ method: 'turn/completed', params: { threadId: tid, turn: { id: turnId, status: 'completed', items: [], durationMs: 15 } } });
    }, 15);
  } else if (m.method === 'thread/compact/start') {
    send({ id: m.id, result: {} });
  } else {
    send({ id: m.id, error: { code: -32601, message: 'unknown ' + m.method } });
  }
});
`,
    { mode: 0o755 },
  );
}

// ─── Test 1: Pooled Async Zstd Relay ─────────────────────────────────
{
  let receivedEncoding = null;
  let receivedDecoded = '';
  let requestCount = 0;
  const upstream = http.createServer((req, res) => {
    requestCount += 1;
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const raw = Buffer.concat(chunks);
      receivedEncoding = req.headers['content-encoding'] || null;
      receivedDecoded =
        receivedEncoding === 'zstd'
          ? zlib.zstdDecompressSync(raw).toString('utf8')
          : raw.toString('utf8');
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, requestCount }));
    });
  });
  await new Promise((r) => upstream.listen(0, '127.0.0.1', r));
  try {
    const port = upstream.address().port;
    const relayUrl = await ensureZstdRelayForBaseUrl(
      `http://127.0.0.1:${port}/v1`,
    );
    assert.ok(relayUrl, 'zstd relay should initialize on Node with zlib.zstdCompress');
    const payload = JSON.stringify({ text: 'hello '.repeat(1200) }); // > 4 KiB
    const r = await fetch(`${relayUrl}/responses`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: payload,
    });
    assert.equal(r.status, 200);
    assert.equal(receivedEncoding, 'zstd');
    assert.equal(receivedDecoded, payload);
    console.log('PASS 1: pooled async zstd relay');
  } finally {
    closeAllZstdRelays();
    upstream.close();
  }
}

// ─── Test 2: Standalone Mode (CODEX_MCP_DAEMON=0) Full Protocol & v2.3 Features ─
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'codex-mcp-suite-'));
  const repoA = path.join(tmp, 'repo-alpha');
  const repoB = path.join(tmp, 'repo-beta');
  const stateDir = path.join(tmp, 'state-runs');
  fs.mkdirSync(repoA, { recursive: true });
  fs.mkdirSync(repoB, { recursive: true });

  // Initialize repoA as a real git repo with 1 modified tracked file + 1 untracked file (P0-4)
  execFileSync('git', ['init', '-q'], { cwd: repoA });
  execFileSync('git', ['config', 'user.email', 'test@example.com'], { cwd: repoA });
  execFileSync('git', ['config', 'user.name', 'Test User'], { cwd: repoA });
  fs.writeFileSync(path.join(repoA, 'tracked.txt'), 'line 1\n', 'utf8');
  execFileSync('git', ['add', 'tracked.txt'], { cwd: repoA });
  execFileSync('git', ['commit', '-q', '-m', 'init'], { cwd: repoA });
  fs.writeFileSync(path.join(repoA, 'tracked.txt'), 'line 1\nline 2\n', 'utf8');
  fs.writeFileSync(path.join(repoA, 'untracked.txt'), 'hello\n', 'utf8');

  const fakeApiKey = 'sk-provider-secret-test-999999';
  const apiKeyFile = path.join(tmp, 'provider.key');
  fs.writeFileSync(apiKeyFile, `${fakeApiKey}\n`, { mode: 0o600 });

  // Mock gateway serving /v1/models (counts hits to verify TTL cache & summary no-fetch)
  let modelsFetchCount = 0;
  const mockGateway = http.createServer((req, res) => {
    if (req.url === '/v1/models') {
      modelsFetchCount += 1;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          data: [
            { id: 'gpt-6.3-astra' },
            { id: 'gpt-6.2-sol' },
            { id: 'gpt-image-2' },
          ],
        }),
      );
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise((r) => mockGateway.listen(0, '127.0.0.1', r));
  const mockGwPort = mockGateway.address().port;

  // Mock webhook receiver
  const webhookSecret = 'whsec-test-signing-key-123456';
  const receivedWebhooks = [];
  const webhookServer = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      receivedWebhooks.push({
        headers: req.headers,
        raw,
        json: JSON.parse(raw),
      });
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end('{"ok":true}');
    });
  });
  await new Promise((r) => webhookServer.listen(0, '127.0.0.1', r));
  const webhookUrl = `http://127.0.0.1:${webhookServer.address().port}/hook`;

  const configFile = path.join(tmp, 'config.toml');
  fs.writeFileSync(
    configFile,
    `model_provider = "custom"
model = "gpt-6.3-astra"
model_reasoning_effort = "high"

[model_providers.custom]
name = "custom"
base_url = "http://127.0.0.1:${mockGwPort}/v1"
env_key = "CUSTOM_GATEWAY_KEY"
wire_api = "responses"

  [model_providers.custom.capabilities]
  remote_compaction = "v2"
`,
    { mode: 0o600 },
  );

  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  const sharedEnv = {
    CODEX_MCP_DAEMON: '0',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: configFile,
    CODEX_MCP_API_KEY_FILE: apiKeyFile,
    CODEX_MCP_UPSTREAM_URL: '',
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_WEBHOOK_SECRET: webhookSecret,
    CODEX_MCP_MAX_CONCURRENT_TURNS: '2',
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
    CUSTOM_GATEWAY_KEY: '',
  };

  const { child, rpc, rpcWithId, notify } = startMcpClient(sharedEnv);
  try {
    // Initialize: v2.3.0 + dual MCP Tasks capabilities
    const init = await rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'suite', version: '2.3' },
    });
    assert.equal(init.result.serverInfo.version, '2.3.0');
    assert.equal(init.result.capabilities.tools.listChanged, true);
    assert.ok(
      init.result.capabilities.extensions['io.modelcontextprotocol/tasks'] !==
        undefined,
    );
    assert.ok(init.result.capabilities.tasks?.list !== undefined);
    assert.ok(init.result.capabilities.tasks?.cancel !== undefined);
    assert.ok(init.result.capabilities.tasks?.requests?.tools?.call !== undefined);

    const tools = (await rpc('tools/list', {})).result.tools;
    assert.deepEqual(
      tools.map((t) => t.name).sort(),
      ['codex_control', 'codex_exec', 'codex_resume', 'codex_review', 'codex_status'],
    );
    assert.ok(
      tools.find((t) => t.name === 'codex_exec').description.includes('gpt-6.3-astra'),
    );
    for (const toolName of ['codex_exec', 'codex_resume', 'codex_review']) {
      assert.equal(
        tools.find((t) => t.name === toolName)?.execution?.taskSupport,
        'optional',
      );
    }

    // P1-3: codex_status default detail='summary' is compact & does NOT cold-spawn app-server
    const summaryBefore = await parseToolResult(
      rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    assert.equal(summaryBefore.detail, 'summary');
    assert.equal(summaryBefore.daemon?.mode, 'standalone');
    assert.equal(summaryBefore.daemon?.connected_clients, 1);
    assert.equal(summaryBefore.app_server?.running, false);
    assert.equal(summaryBefore.app_server?.pid, null);
    assert.equal(summaryBefore.gateways?.default?.codex_models, undefined);
    assert.equal(modelsFetchCount, 0, 'summary status must not fetch gateway models');

    // 2a) Dynamic working directory loading across repoA & repoB on ONE warm app-server PID
    //     + P0-4 file_changes normalization/dedup + git_summary on real git repo
    const execA = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'work A', cwd: repoA, webhook_url: webhookUrl },
      }),
    );
    const execB = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'work B', cwd: repoB },
      }),
    );
    assert.equal(execA.ok, true);
    assert.equal(execB.ok, true);
    assert.ok(execA.answer.includes(`CWD=${repoA}`));
    assert.ok(execB.answer.includes(`CWD=${repoB}`));
    const pidA = /PID=(\d+)/.exec(execA.answer)?.[1];
    const pidB = /PID=(\d+)/.exec(execB.answer)?.[1];
    assert.ok(pidA && pidA === pidB, `expected shared warm PID, got ${pidA} vs ${pidB}`);
    assert.ok(!execA.answer.includes(fakeApiKey));
    assert.ok(execA.answer.includes('KEY=[REDACTED]'));

    // P0-4 assertions: object kind normalized, deduplicated by path, never '[object Object]'
    assert.deepEqual(execA.file_changes, [
      { path: 'src/app.ts', kind: 'update' },
      { path: 'src/new.ts', kind: 'add' },
    ]);
    assert.ok(!JSON.stringify(execA).includes('[object Object]'));
    assert.ok(execA.git_summary, 'real git repo turn should populate git_summary');
    assert.deepEqual(execA.git_summary.changed_files, ['tracked.txt']);
    assert.deepEqual(execA.git_summary.untracked_files, ['untracked.txt']);
    assert.equal(execA.git_summary.total_changed, 2);
    assert.ok(
      typeof execA.git_summary.diff_stat === 'string' &&
        execA.git_summary.diff_stat.includes('1 file changed'),
    );
    assert.equal(execB.git_summary, undefined, 'non-git dir should omit git_summary');

    // 2b) Signed webhook delivery + SSRF rejection
    for (let i = 0; i < 25 && receivedWebhooks.length === 0; i++) {
      await sleep(40);
    }
    assert.equal(receivedWebhooks.length, 1);
    const expectedSig =
      'sha256=' +
      crypto
        .createHmac('sha256', webhookSecret)
        .update(receivedWebhooks[0].raw)
        .digest('hex');
    assert.equal(
      receivedWebhooks[0].headers['x-codex-signature-256'],
      expectedSig,
    );
    assert.ok(!receivedWebhooks[0].raw.includes(fakeApiKey));

    const ssrf = await rpc('tools/call', {
      name: 'codex_exec',
      arguments: {
        prompt: 'x',
        cwd: repoA,
        webhook_url: 'https://untrusted.example.com/hook',
      },
    });
    assert.equal(ssrf.result.isError, true);
    assert.ok(ssrf.result.content[0].text.includes('not allowed'));

    // 2c) Dynamic catalog TTL caching + detail='models' + force_refresh (P1-3)
    const st1 = await parseToolResult(
      rpc('tools/call', { name: 'codex_status', arguments: { detail: 'models' } }),
    );
    assert.equal(st1.detail, 'models');
    assert.equal(st1.app_server?.running, true);
    assert.ok(Array.isArray(st1.app_server?.models) && st1.app_server.models.length > 0);
    assert.deepEqual(st1.gateways.default.codex_models, [
      'gpt-6.2-sol',
      'gpt-6.3-astra',
    ]);
    assert.equal(modelsFetchCount, 1);

    const st2 = await parseToolResult(
      rpc('tools/call', { name: 'codex_status', arguments: { detail: 'models' } }),
    );
    assert.equal(st2.gateways.default.cached, true);
    assert.equal(modelsFetchCount, 1);

    const st3 = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_status',
        arguments: { force_refresh: true },
      }),
    );
    assert.equal(st3.detail, 'full');
    assert.equal(modelsFetchCount, 2);

    // 2d) Poll cancellation, steering, active turn recovery + P1-2 compact/incremental/verbose poll
    const start = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_exec',
        arguments: {
          prompt: 'SLOW_POLL',
          cwd: repoA,
          background: true,
          model: 'gpt-6.2-sol',
          reasoning_effort: 'medium',
        },
      }),
    );
    assert.equal(start.status, 'inProgress');
    const control = (action, options = {}) => ({
      name: 'codex_control',
      arguments: { action, session_id: start.session_id, ...options },
    });

    const wait = rpcWithId('tools/call', control('poll', { wait_sec: 30 }));
    const cancelledAt = performance.now();
    notify('notifications/cancelled', { requestId: wait.id });
    const cancelled = await parseToolResult(wait.response);
    assert.ok(performance.now() - cancelledAt < 1000, 'poll should exit promptly');
    assert.equal(cancelled.poll_cancelled, true);
    assert.equal(cancelled.ok, true);
    assert.equal(cancelled.status, 'inProgress');
    assert.equal(cancelled.turn_id, start.turn_id);

    // Steer with emit_batch (4 command executions including 1 failure + fileChange + secret)
    const steerBatch = await parseToolResult(
      rpc('tools/call', control('steer', { prompt: 'emit_batch' })),
    );
    assert.equal(steerBatch.ok, true);
    assert.equal(steerBatch.turn_id, start.turn_id);

    // P1-2: Default compact in-progress poll omits commands & file_changes arrays
    const compactProgress = await parseToolResult(
      rpc('tools/call', control('poll')),
    );
    assert.equal(compactProgress.status, 'inProgress');
    assert.equal(compactProgress.poll_cancelled, undefined);
    assert.equal(compactProgress.commands, undefined);
    assert.equal(compactProgress.file_changes, undefined);
    assert.equal(compactProgress.commands_count, 4);
    assert.equal(compactProgress.commands_total, 4);
    assert.equal(compactProgress.commands_failed, 1);
    assert.ok(compactProgress.last_command.includes('[REDACTED]'));
    assert.equal(compactProgress.file_changes_count, 1);
    assert.ok(Number.isInteger(compactProgress.events_cursor) && compactProgress.events_cursor > 0);
    assert.ok(!JSON.stringify(compactProgress).includes(fakeApiKey));

    // P1-2: Incremental since_cursor returns empty when no new events occurred
    const incEmpty = await parseToolResult(
      rpc('tools/call', control('poll', { since_cursor: compactProgress.events_cursor })),
    );
    assert.deepEqual(incEmpty.recent_events, []);

    // P1-2: Verbose in-progress poll includes full commands & file_changes
    const verboseProgress = await parseToolResult(
      rpc('tools/call', control('poll', { verbose: true })),
    );
    assert.equal(verboseProgress.commands?.length, 4);
    assert.equal(verboseProgress.commands[1].exit_code, 2);
    assert.deepEqual(verboseProgress.file_changes, [
      { path: 'src/in-progress.ts', kind: 'update' },
    ]);
    assert.ok(!JSON.stringify(verboseProgress).includes(fakeApiKey));

    // Steer again with 'continue' (emits 7 command starts + steered event)
    const steer = await parseToolResult(
      rpc('tools/call', control('steer', { prompt: 'continue' })),
    );
    assert.equal(steer.ok, true);

    // P1-2: Incremental since_cursor returns only events strictly newer than cursor
    const incNew = await parseToolResult(
      rpc('tools/call', control('poll', { since_cursor: compactProgress.events_cursor })),
    );
    assert.ok(incNew.recent_events.length > 0);
    for (const ev of incNew.recent_events) {
      assert.ok(ev.seq > compactProgress.events_cursor);
    }
    assert.equal(incNew.recent_events.at(-1).event, 'steered: continue');

    // Recover the active turn via codex_status.active_turns (last 5 events, redacted)
    const activeTurns = async () =>
      (await parseToolResult(rpc('tools/call', { name: 'codex_status', arguments: {} })))
        .active_turns;
    const active = await activeTurns();
    assert.equal(active.length, 1);
    const [turn] = active;
    assert.equal(turn.session_id, start.session_id);
    assert.equal(turn.turn_id, start.turn_id);
    assert.equal(turn.cwd, repoA);
    assert.equal(turn.gateway, 'default');
    assert.equal(turn.model, 'gpt-6.2-sol');
    assert.equal(turn.reasoning_effort, 'medium');
    assert.equal(new Date(turn.started_at).toISOString(), turn.started_at);
    assert.ok(Number.isInteger(turn.elapsed_ms) && turn.elapsed_ms >= 0);
    assert.equal(turn.elapsed_sec, Number((turn.elapsed_ms / 1000).toFixed(1)));
    assert.deepEqual(turn.recent_events.map(({ event }) => event), [
      'cmd start: step 4 [REDACTED]',
      'cmd start: step 5 [REDACTED]',
      'cmd start: step 6 [REDACTED]',
      'cmd start: step 7 [REDACTED]',
      'steered: continue',
    ]);
    for (const { at } of turn.recent_events) {
      assert.equal(new Date(at).toISOString(), at);
    }

    // Complete the turn: verify commands_summary (default compact) & verbose full commands
    const finalPoll = rpc('tools/call', control('poll', { wait_sec: 30 }));
    notify('notifications/cancelled', { requestId: wait.id });
    notify('notifications/cancelled', { requestId: 'unknown' });
    const completed = await parseToolResult(finalPoll);
    assert.equal(completed.status, 'completed');
    assert.equal(completed.turn_id, start.turn_id);
    assert.equal(completed.poll_cancelled, undefined);
    assert.equal(completed.commands, undefined, 'compact completed poll omits full commands');
    assert.equal(completed.commands_summary?.total, 4);
    assert.equal(completed.commands_summary?.failed, 1);
    assert.equal(completed.commands_summary?.failed_commands?.length, 1);
    assert.equal(completed.commands_summary.failed_commands[0].exit_code, 2);
    assert.ok(!JSON.stringify(completed).includes(fakeApiKey));

    const completedVerbose = await parseToolResult(
      rpc('tools/call', control('poll', { verbose: true })),
    );
    assert.equal(completedVerbose.commands?.length, 4);
    assert.equal(completedVerbose.commands_summary?.total, 4);
    assert.deepEqual(await activeTurns(), []);
    console.log('PASS 2a: compact/incremental/verbose poll, cancellation, steering & active turns');

    // 2e) P0-5: Dual MCP Tasks — legacy io.modelcontextprotocol/tasks + standard params.task / tasks/list / tasks/result
    const taskMeta = {
      'io.modelcontextprotocol/clientCapabilities': {
        extensions: { 'io.modelcontextprotocol/tasks': {} },
      },
    };
    const t1 = await rpc('tools/call', {
      name: 'codex_exec',
      arguments: { prompt: 'SLOW one', cwd: repoA, background: true },
      _meta: taskMeta,
    });
    assert.equal(t1.result.resultType, 'task');
    assert.equal(t1.result.status, 'working');

    const t2 = await rpc('tools/call', {
      name: 'codex_exec',
      arguments: { prompt: 'SLOW two', cwd: repoB, background: true },
      _meta: taskMeta,
    });
    assert.equal(t2.result.resultType, 'task');

    // 3rd concurrent turn hits CODEX_MCP_MAX_CONCURRENT_TURNS=2
    const t3 = await rpc('tools/call', {
      name: 'codex_exec',
      arguments: { prompt: 'SLOW three', cwd: repoA, background: true },
      _meta: taskMeta,
    });
    assert.equal(t3.result.isError, true);
    assert.ok(t3.result.content[0].text.includes('Too many concurrent'));

    // Cancel t2, wait for t1 to finish
    await rpc('tasks/cancel', { taskId: t2.result.taskId });
    assert.equal(
      (await rpc('tasks/get', { taskId: t2.result.taskId })).result.status,
      'cancelled',
    );

    let done1 = null;
    for (let i = 0; i < 25; i++) {
      await sleep(40);
      const p = await rpc('tasks/get', { taskId: t1.result.taskId });
      if (p.result.status !== 'working') {
        done1 = p.result;
        break;
      }
    }
    assert.equal(done1?.status, 'completed');
    assert.ok(done1?.result?.content?.[0]?.text.includes('SLOW one'));

    // Standard MCP Tasks: params.task augmentation + tasks/list + tasks/result
    const stdTask = await rpc('tools/call', {
      name: 'codex_exec',
      arguments: { prompt: 'SLOW stdtask', cwd: repoB },
      task: { ttl: 60_000 },
    });
    assert.ok(stdTask.result.task?.taskId, 'standard task call should return result.task');
    assert.equal(stdTask.result.task.status, 'working');
    assert.equal(stdTask.result.task.ttl, 60_000);
    assert.ok(Number.isInteger(stdTask.result.task.pollInterval));

    const taskList = await rpc('tasks/list', {});
    assert.ok(
      taskList.result.tasks.some((t) => t.taskId === stdTask.result.task.taskId),
      'tasks/list should include the standard task',
    );

    const stdTaskRes = await rpc('tasks/result', {
      taskId: stdTask.result.task.taskId,
    });
    const stdTaskPayload = JSON.parse(stdTaskRes.result.content[0].text);
    assert.equal(stdTaskPayload.ok, true);
    assert.equal(stdTaskPayload.status, 'completed');
    assert.ok(stdTaskPayload.answer.includes('SLOW stdtask'));
    console.log('PASS 2b: dual MCP Tasks (legacy extension + standard params.task/tasks/list/tasks/result)');

    // 2f) P0-1: codex_review combined targets, conflict rejection & default disable_nested_mcp=true
    const revBase = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_review',
        arguments: { cwd: repoA, base: 'main' },
      }),
    );
    assert.equal(revBase.ok, true);
    assert.ok(revBase.answer.startsWith('REVIEW_OK:baseBranch:NOMCP=1:'));
    assert.equal(revBase.git_summary, undefined, 'review turns should not collect git_summary');

    const revWithMcp = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_review',
        arguments: { cwd: repoA, base: 'main', disable_nested_mcp: false },
      }),
    );
    assert.equal(revWithMcp.ok, true);
    assert.ok(revWithMcp.answer.startsWith('REVIEW_OK:baseBranch:NOMCP=0:'));

    const revBasePrompt = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_review',
        arguments: { cwd: repoA, base: 'develop', prompt: 'Check SQL injection' },
      }),
    );
    assert.equal(revBasePrompt.ok, true);
    assert.ok(revBasePrompt.answer.startsWith('REVIEW_OK:custom:NOMCP=1:'));
    assert.ok(revBasePrompt.answer.includes('git diff develop...HEAD'));
    assert.ok(revBasePrompt.answer.includes('Check SQL injection'));

    const revCommitPrompt = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_review',
        arguments: {
          cwd: repoA,
          commit: 'abc1234',
          title: 'auth fix',
          prompt: 'Verify token expiry',
        },
      }),
    );
    assert.equal(revCommitPrompt.ok, true);
    assert.ok(revCommitPrompt.answer.startsWith('REVIEW_OK:custom:NOMCP=1:'));
    assert.ok(revCommitPrompt.answer.includes('git show abc1234'));
    assert.ok(revCommitPrompt.answer.includes('auth fix'));
    assert.ok(revCommitPrompt.answer.includes('Verify token expiry'));

    const revUncommittedPrompt = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_review',
        arguments: {
          cwd: repoA,
          uncommitted: true,
          prompt: 'Focus on error handling',
        },
      }),
    );
    assert.equal(revUncommittedPrompt.ok, true);
    assert.ok(revUncommittedPrompt.answer.startsWith('REVIEW_OK:custom:NOMCP=1:'));
    assert.ok(revUncommittedPrompt.answer.includes('uncommitted changes'));
    assert.ok(revUncommittedPrompt.answer.includes('Focus on error handling'));

    const revConflict = await rpc('tools/call', {
      name: 'codex_review',
      arguments: { cwd: repoA, base: 'main', commit: 'abc1234' },
    });
    assert.equal(revConflict.result.isError, true);
    assert.ok(revConflict.result.content[0].text.includes('Cannot specify both'));
    console.log('PASS 2c: codex_review combined targets, conflict check & default disable_nested_mcp');

    // Compact + resume
    const cmp = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_control',
        arguments: { action: 'compact', session_id: execA.session_id },
      }),
    );
    assert.equal(cmp.started, true);

    const resA = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_resume',
        arguments: {
          session_id: execA.session_id,
          prompt: 'followup',
          cwd: repoA,
        },
      }),
    );
    assert.equal(resA.ok, true);
    assert.ok(resA.answer.includes('MSG=followup'));

    // 2g) P1-5: Batch poll with wait_mode='any' and wait_mode='all'
    const fastBg = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'SLOW_FAST', cwd: repoB, background: true },
      }),
    );
    const slowBg = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'SLOW_MEDIUM', cwd: repoB, background: true },
      }),
    );
    const batchAny = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_control',
        arguments: {
          action: 'poll',
          session_ids: [fastBg.session_id, slowBg.session_id],
          wait_mode: 'any',
          wait_sec: 5,
        },
      }),
    );
    assert.equal(batchAny.ok, true);
    assert.equal(batchAny.wait_mode, 'any');
    assert.deepEqual(batchAny.completed_ids, [fastBg.session_id]);
    assert.deepEqual(batchAny.in_progress_ids, [slowBg.session_id]);
    assert.deepEqual(batchAny.failed_ids, []);
    assert.equal(batchAny.results[fastBg.session_id].status, 'completed');
    assert.equal(batchAny.results[slowBg.session_id].status, 'inProgress');

    const batchAll = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_control',
        arguments: {
          action: 'poll',
          session_ids: [fastBg.session_id, slowBg.session_id, 'missing-session-id'],
          wait_mode: 'all',
          wait_sec: 5,
        },
      }),
    );
    assert.equal(batchAll.ok, true);
    assert.equal(batchAll.wait_mode, 'all');
    assert.deepEqual(batchAll.completed_ids, [fastBg.session_id, slowBg.session_id]);
    assert.deepEqual(batchAll.in_progress_ids, []);
    assert.deepEqual(batchAll.failed_ids, ['missing-session-id']);
    assert.equal(batchAll.results['missing-session-id'].status, 'not_found');
    console.log('PASS 2d: batch poll (wait_mode=any & wait_mode=all)');

    // 2h) P2-2: Error deduplication
    const errDup = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'ERR_DUP', cwd: repoB },
      }),
    );
    assert.equal(errDup.ok, false);
    assert.equal(errDup.status, 'failed');
    assert.deepEqual(errDup.errors, ['upstream rate limit exceeded']);
    console.log('PASS 2e: error deduplication');

    // 2i) P0-2: Dynamic config.toml hot-reload race (must NOT fail with "exited with code 0")
    fs.writeFileSync(
      configFile,
      fs.readFileSync(configFile, 'utf8').replace('gpt-6.3-astra', 'gpt-6.2-sol'),
      { mode: 0o600 },
    );
    const future = new Date(Date.now() + 2000);
    fs.utimesSync(configFile, future, future);
    const updatedTools = (await rpc('tools/list', {})).result.tools;
    assert.ok(
      updatedTools
        .find((t) => t.name === 'codex_exec')
        .description.includes('gpt-6.2-sol'),
    );

    const postReload = await parseToolResult(
      rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'after config reload', cwd: repoB },
      }),
    );
    assert.equal(postReload.ok, true, `reload turn failed: ${JSON.stringify(postReload)}`);
    const reloadedPid = /PID=(\d+)/.exec(postReload.answer)?.[1];
    assert.ok(reloadedPid && reloadedPid !== pidA, `expected fresh app-server PID after reload, got ${reloadedPid} vs ${pidA}`);
    console.log('PASS 2f: config.toml hot-reload race handling');

    // Wait with bounded polling for async disk flush before testing restart recovery
    const diskCompleted = await waitUntil(() => {
      const p = path.join(stateDir, `${start.session_id}.latest.json`);
      if (!fs.existsSync(p)) return null;
      const parsed = JSON.parse(fs.readFileSync(p, 'utf8'));
      return parsed.status === 'completed' ? parsed : null;
    });
    assert.equal(diskCompleted.commands?.length, 4);

    // 2j) Fresh standalone process restores persisted result from disk via codex_control(poll)
    const fresh = startMcpClient(sharedEnv);
    try {
      await fresh.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'recovery', version: '1' },
      });
      const restored = await parseToolResult(
        fresh.rpc('tools/call', {
          name: 'codex_control',
          arguments: { action: 'poll', session_id: execA.session_id },
        }),
      );
      assert.equal(restored.ok, true);
      assert.equal(restored.restored_from_disk, true);
      assert.equal(restored.session_id, execA.session_id);
      console.log('PASS 2g: standalone cross-restart disk recovery');
    } finally {
      fresh.child.kill('SIGTERM');
      await waitForChildExit(fresh.child);
    }
  } finally {
    child.kill('SIGTERM');
    await waitForChildExit(child);
    mockGateway.close();
    webhookServer.close();
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 3: P0-3 Orphan Detection & Graceful Shutdown Flush ─────────
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'codex-mcp-p03-'));
  const stateDir = path.join(tmp, 'runs');
  fs.mkdirSync(stateDir, { recursive: true });
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  const env = {
    CODEX_MCP_DAEMON: '0',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: path.join(tmp, 'nonexistent-config.toml'),
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
  };

  try {
    // Spawn a short-lived process and wait for exit to obtain a guaranteed dead PID
    const ephemeral = spawn(process.execPath, ['-e', 'process.exit(0)'], {
      stdio: 'ignore',
    });
    const deadPid = ephemeral.pid;
    await waitForChildExit(ephemeral);
    assert.equal(isProcessAlive(deadPid), false);

    const orphanSessionId = 'thr-orphan-dead-pid';
    const orphanPath = path.join(stateDir, `${orphanSessionId}.latest.json`);
    fs.writeFileSync(
      orphanPath,
      JSON.stringify({
        ok: true,
        backend: 'codex-app-server',
        gateway: 'default',
        tool: 'exec',
        status: 'inProgress',
        session_id: orphanSessionId,
        turn_id: 'turn-orphan-1',
        owner_pid: deadPid,
        cwd: tmp,
      }),
      { mode: 0o600 },
    );

    const client = startMcpClient(env);
    let slowSessionId = null;
    try {
      await client.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'p03', version: '1' },
      });

      // Poll orphaned disk state -> must return status='orphaned', resumable=true
      const orphanPoll = await parseToolResult(
        client.rpc('tools/call', {
          name: 'codex_control',
          arguments: { action: 'poll', session_id: orphanSessionId },
        }),
      );
      assert.equal(orphanPoll.ok, false);
      assert.equal(orphanPoll.status, 'orphaned');
      assert.equal(orphanPoll.resumable, true);
      assert.equal(orphanPoll.restored_from_disk, true);
      assert.ok(
        orphanPoll.errors?.some((e) => e.includes('no longer running')),
      );

      // Persisted .latest.json should also be updated to status='orphaned'
      const updatedDisk = await waitUntil(() => {
        const parsed = JSON.parse(fs.readFileSync(orphanPath, 'utf8'));
        return parsed.status === 'orphaned' ? parsed : null;
      });
      assert.equal(updatedDisk.status, 'orphaned');
      assert.equal(updatedDisk.resumable, true);

      // Start an active turn and shut down server via SIGTERM -> flushed as interrupted
      const slow = await parseToolResult(
        client.rpc('tools/call', {
          name: 'codex_exec',
          arguments: { prompt: 'SLOW_SHUTDOWN', cwd: tmp, background: true },
        }),
      );
      assert.equal(slow.status, 'inProgress');
      slowSessionId = slow.session_id;
    } finally {
      client.child.kill('SIGTERM');
      await waitForChildExit(client.child);
    }

    const flushedDisk = JSON.parse(
      fs.readFileSync(path.join(stateDir, `${slowSessionId}.latest.json`), 'utf8'),
    );
    assert.equal(flushedDisk.status, 'interrupted');
    assert.equal(flushedDisk.ok, false);
    assert.ok(flushedDisk.errors?.includes('mcp_server_shutdown'));
    console.log('PASS 3: orphan detection (dead owner_pid) & graceful shutdown flush');
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 4: Shared Daemon Mode (Multi-client multiplexing & disconnect survival) ─
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cmcp-d-'));
  const stateDir = path.join(tmp, 'runs');
  const daemonDir = path.join(tmp, 'sock');
  fs.mkdirSync(stateDir, { recursive: true });
  fs.mkdirSync(daemonDir, { recursive: true });
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  const daemonEnv = {
    CODEX_MCP_DAEMON: '1',
    CODEX_MCP_STANDALONE: '',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: path.join(tmp, 'nonexistent-config.toml'),
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_DAEMON_DIR: daemonDir,
    CODEX_MCP_DAEMON_IDLE_TTL_SEC: '20',
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
  };

  let daemonPid = null;
  let daemonSocket = null;
  const c1 = startMcpClient(daemonEnv);
  const c2 = startMcpClient(daemonEnv);
  try {
    await Promise.all([
      c1.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'daemon-c1', version: '1' },
      }),
      c2.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'daemon-c2', version: '1' },
      }),
    ]);

    const s1 = await parseToolResult(
      c1.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    daemonPid = s1.daemon?.pid ?? null;
    daemonSocket = s1.daemon?.socket ?? null;
    const s2 = await parseToolResult(
      c2.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    if (!daemonPid) daemonPid = s2.daemon?.pid ?? null;
    if (!daemonSocket) daemonSocket = s2.daemon?.socket ?? null;
    assert.equal(s1.daemon?.mode, 'daemon');
    assert.equal(s2.daemon?.mode, 'daemon');
    assert.equal(s1.daemon.pid, s2.daemon.pid, 'both clients must share ONE daemon PID');
    assert.equal(s1.daemon.socket, s2.daemon.socket);
    assert.ok(Buffer.byteLength(s1.daemon.socket, 'utf8') <= 96);
    assert.equal(s2.daemon.connected_clients, 2);

    // Verify 0700 daemon dir & 0600 socket permissions
    assert.equal(fs.lstatSync(daemonDir).mode & 0o777, 0o700);
    assert.equal(fs.lstatSync(daemonSocket).mode & 0o777, 0o600);

    // Both clients share ONE warm app-server PID
    const e1 = await parseToolResult(
      c1.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'from client 1', cwd: tmp },
      }),
    );
    const e2 = await parseToolResult(
      c2.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'from client 2', cwd: tmp },
      }),
    );
    const appPid1 = /PID=(\d+)/.exec(e1.answer)?.[1];
    const appPid2 = /PID=(\d+)/.exec(e2.answer)?.[1];
    assert.ok(appPid1 && appPid1 === appPid2, `expected shared warm app-server PID, got ${appPid1} vs ${appPid2}`);

    // Client 1 starts a slow background turn AND opens a waiting poll, then abruptly disconnects
    const bg = await parseToolResult(
      c1.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'SLOW_DAEMON', cwd: tmp, background: true },
      }),
    );
    assert.equal(bg.status, 'inProgress');
    // Fire an in-flight waiting poll from Client 1 that will be aborted on disconnect
    c1.child.stdin.write(
      `${JSON.stringify({
        jsonrpc: '2.0',
        id: 999,
        method: 'tools/call',
        params: {
          name: 'codex_control',
          arguments: { action: 'poll', session_id: bg.session_id, wait_sec: 30 },
        },
      })}\n`,
    );
    await sleep(60);

    // Abruptly disconnect Client 1 and poll until daemon registers disconnect
    c1.child.stdin.end();
    c1.child.kill('SIGTERM');
    await waitForChildExit(c1.child);

    assert.equal(isProcessAlive(daemonPid), true);
    const s2After = await waitUntil(async () => {
      const st = await parseToolResult(
        c2.rpc('tools/call', { name: 'codex_status', arguments: {} }),
      );
      return st.daemon.connected_clients === 1 ? st : null;
    });
    assert.equal(s2After.daemon.connected_clients, 1);
    assert.equal(s2After.active_turns.length, 1);
    assert.equal(s2After.active_turns[0].session_id, bg.session_id);

    // Client 2 steers the turn in-place and polls it to completion
    const steered = await parseToolResult(
      c2.rpc('tools/call', {
        name: 'codex_control',
        arguments: {
          action: 'steer',
          session_id: bg.session_id,
          prompt: 'client 2 takeover',
        },
      }),
    );
    assert.equal(steered.ok, true);

    const finished = await parseToolResult(
      c2.rpc('tools/call', {
        name: 'codex_control',
        arguments: {
          action: 'poll',
          session_id: bg.session_id,
          wait_sec: 10,
        },
      }),
    );
    assert.equal(finished.ok, true);
    assert.equal(finished.status, 'completed');
    assert.ok(finished.answer.includes('MSG=SLOW_DAEMON'));
    console.log('PASS 4: shared daemon multiplexing, warm app-server sharing & disconnect takeover');
  } finally {
    c1.child.kill('SIGTERM');
    c2.child.kill('SIGTERM');
    await Promise.all([waitForChildExit(c1.child), waitForChildExit(c2.child)]);
    if (daemonPid) {
      await killPidAndWait(daemonPid);
    }
    if (daemonSocket) {
      try {
        fs.unlinkSync(daemonSocket);
      } catch {
        // already removed by daemon shutdown
      }
    }
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 5: P1-4 Sync on_timeout='detach' (default) vs on_timeout='interrupt' ─
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'codex-mcp-p14-'));
  const stateDir = path.join(tmp, 'runs');
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  const client = startMcpClient({
    CODEX_MCP_DAEMON: '0',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: path.join(tmp, 'nonexistent-config.toml'),
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_MAX_CONCURRENT_TURNS: '4',
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
  });
  try {
    await client.rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'p14', version: '1' },
    });

    // Run both 10s sync timeout cases in parallel (~10s total)
    const [detachRes, interruptRes] = await Promise.all([
      parseToolResult(
        client.rpc(
          'tools/call',
          {
            name: 'codex_exec',
            arguments: {
              prompt: 'SLOW_TIMEOUT_DETACH',
              cwd: tmp,
              timeout_sec: 10,
            },
            _meta: { progressToken: 'pt-detach-1' },
          },
          20_000,
        ),
      ),
      parseToolResult(
        client.rpc(
          'tools/call',
          {
            name: 'codex_exec',
            arguments: {
              prompt: 'SLOW_TIMEOUT_INTERRUPT',
              cwd: tmp,
              timeout_sec: 10,
              on_timeout: 'interrupt',
            },
          },
          20_000,
        ),
      ),
    ]);

    const progressCountAtDetach = client.notifications.filter(
      (n) =>
        n.method === 'notifications/progress' &&
        n.params?.progressToken === 'pt-detach-1',
    ).length;

    // Default on_timeout='detach': returns ok=true, status='inProgress', detached_on_timeout=true without interrupting
    assert.equal(detachRes.ok, true);
    assert.equal(detachRes.status, 'inProgress');
    assert.equal(detachRes.detached_on_timeout, true);
    assert.ok(typeof detachRes.hint === 'string' && detachRes.hint.includes('poll'));

    // Detached turn keeps running and completes ~1.4s later (emits post-detach-cmd at 10.4s)
    const detachedDone = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_control',
        arguments: {
          action: 'poll',
          session_id: detachRes.session_id,
          wait_sec: 5,
        },
      }),
    );
    assert.equal(detachedDone.ok, true);
    assert.equal(detachedDone.status, 'completed');
    assert.ok(detachedDone.answer.includes('SLOW_TIMEOUT_DETACH'));

    // P2: No progress notifications may be emitted after sync request returned on detach
    const progressCountAfterComplete = client.notifications.filter(
      (n) =>
        n.method === 'notifications/progress' &&
        n.params?.progressToken === 'pt-detach-1',
    ).length;
    assert.equal(
      progressCountAfterComplete,
      progressCountAtDetach,
      'must not emit notifications/progress after sync request returned on detach',
    );

    // on_timeout='interrupt': returns ok=false, status='timed_out', timed_out=true and interrupts turn
    assert.equal(interruptRes.ok, false);
    assert.equal(interruptRes.status, 'timed_out');
    assert.equal(interruptRes.timed_out, true);
    assert.equal(interruptRes.detached_on_timeout, undefined);

    const interruptedPoll = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_control',
        arguments: { action: 'poll', session_id: interruptRes.session_id },
      }),
    );
    assert.equal(interruptedPoll.status, 'interrupted');
    console.log('PASS 5: sync on_timeout=detach (default) vs on_timeout=interrupt');
  } finally {
    client.child.kill('SIGTERM');
    await waitForChildExit(client.child);
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 6: P2-1 Fail-Fast Missing Provider Key & Unknown Magpie Model ─
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'codex-mcp-p21-'));
  const stateDir = path.join(tmp, 'runs');
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  const mockMagpie = http.createServer((req, res) => {
    if (req.url === '/v1/codex/models') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          models: [
            { slug: 'gpt-6.3-magpie', display_name: 'GPT 6.3 Magpie' },
            { slug: 'gpt-6.2-magpie', display_name: 'GPT 6.2 Magpie' },
          ],
        }),
      );
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise((r) => mockMagpie.listen(0, '127.0.0.1', r));
  const magpiePort = mockMagpie.address().port;

  const configFile = path.join(tmp, 'config.toml');
  fs.writeFileSync(
    configFile,
    `model_provider = "custom"
model = "gpt-6.3-astra"

[model_providers.custom]
name = "custom"
base_url = "http://127.0.0.1:9/v1"
env_key = "CUSTOM_GATEWAY_KEY"
wire_api = "responses"
`,
    { mode: 0o600 },
  );

  const client = startMcpClient({
    CODEX_MCP_DAEMON: '0',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: configFile,
    CODEX_MCP_API_KEY_FILE: '',
    CODEX_MCP_CG_KEY_FILE: '',
    CUSTOM_GATEWAY_KEY: '',
    OPENAI_API_KEY: '',
    CODEX_MCP_MAGPIE_URL: `http://127.0.0.1:${magpiePort}/v1`,
    MAGPIE_API_KEY: 'sk-magpie-test-key-123456',
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
  });
  try {
    await client.rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'p21', version: '1' },
    });

    // Default gateway fails fast when env_key is configured but unresolved
    const missingKey = await client.rpc('tools/call', {
      name: 'codex_exec',
      arguments: { prompt: 'hello', cwd: tmp, gateway: 'default' },
    });
    assert.equal(missingKey.result.isError, true);
    const missingKeyPayload = JSON.parse(missingKey.result.content[0].text);
    assert.equal(missingKeyPayload.ok, false);
    assert.ok(
      missingKeyPayload.error.includes('Missing API key for default provider'),
    );
    assert.ok(missingKeyPayload.error.includes('CUSTOM_GATEWAY_KEY'));

    // Magpie gateway fails fast on unknown explicit model slug
    const badModel = await client.rpc('tools/call', {
      name: 'codex_exec',
      arguments: {
        prompt: 'hello',
        cwd: tmp,
        gateway: 'magpie',
        model: 'nonexistent-magpie-model',
      },
    });
    assert.equal(badModel.result.isError, true);
    const badModelPayload = JSON.parse(badModel.result.content[0].text);
    assert.equal(badModelPayload.ok, false);
    assert.ok(
      badModelPayload.error.includes('Unknown Magpie model "nonexistent-magpie-model"'),
    );
    assert.ok(badModelPayload.error.includes('gpt-6.3-magpie'));

    // Neither fail-fast check should have cold-spawned an app-server
    const status = await parseToolResult(
      client.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    assert.equal(status.app_server?.running, false);
    console.log('PASS 6: fail-fast missing provider key & unknown magpie model');
  } finally {
    client.child.kill('SIGTERM');
    await waitForChildExit(client.child);
    mockMagpie.close();
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Unit check: buildChildEnv includes ~/.local/bin when present ──
{
  const localBin = path.join(os.homedir(), '.local', 'bin');
  if (fs.existsSync(localBin)) {
    const prevPath = process.env.PATH;
    try {
      process.env.PATH = '/usr/bin:/bin';
      const childEnv = buildChildEnv('default');
      const parts = childEnv.PATH.split(path.delimiter);
      assert.ok(
        parts.includes(localBin),
        `expected ${localBin} in child PATH: ${childEnv.PATH}`,
      );
    } finally {
      process.env.PATH = prevPath;
    }
  }
}

// ─── Test 7: P0 Daemon Lockfile Ownership & Live Socket Protection ──
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cmcp-7-'));
  const stateDir = path.join(tmp, 'runs');
  const daemonDir = path.join(tmp, 'sock');
  fs.mkdirSync(stateDir, { recursive: true });
  fs.mkdirSync(daemonDir, { recursive: true });
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  let daemonPid = null;
  let daemonSocket = null;
  const c1 = startMcpClient({
    CODEX_MCP_DAEMON: '1',
    CODEX_MCP_STANDALONE: '',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: path.join(tmp, 'nonexistent-config.toml'),
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_DAEMON_DIR: daemonDir,
    CODEX_MCP_DAEMON_IDLE_TTL_SEC: '30',
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
  });
  try {
    // 7a) Atomic lock ownership & stale reclaim
    const lockPath = path.join(tmp, 'spawn.lock');
    const tok1 = tryAcquireLock(lockPath);
    assert.ok(typeof tok1 === 'string' && tok1.length > 0);
    assert.equal(tryAcquireLock(lockPath), null, 'second acquire must fail while live lock held');
    releaseLock(lockPath, 'wrong-token');
    assert.equal(fs.existsSync(lockPath), true, 'wrong token must not delete live lock');
    releaseLock(lockPath, tok1);
    assert.equal(fs.existsSync(lockPath), false, 'matching token releases lock');

    // Stale lock (dead PID) is atomically reclaimed
    const eph = spawn(process.execPath, ['-e', 'process.exit(0)'], { stdio: 'ignore' });
    const deadPid = eph.pid;
    await waitForChildExit(eph);
    fs.writeFileSync(
      lockPath,
      JSON.stringify({ pid: deadPid, ts: Date.now() - 60_000, token: 'dead' }),
      { mode: 0o600 },
    );
    const tok2 = tryAcquireLock(lockPath);
    assert.ok(typeof tok2 === 'string' && tok2.length > 0, 'stale lock must be reclaimed');
    releaseLock(lockPath, tok2);

    // 7b) Live daemon socket protection: second codex-mcpd targeting same socket must exit
    //     WITHOUT unlinking the live daemon's socket
    await c1.rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'p0lock-c1', version: '1' },
    });
    const st = await parseToolResult(
      c1.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    daemonPid = st.daemon?.pid ?? null;
    daemonSocket = st.daemon?.socket ?? null;
    assert.equal(st.daemon?.mode, 'daemon');
    assert.ok(daemonPid && daemonSocket);
    const originalIno = fs.lstatSync(daemonSocket).ino;

    const dupDaemon = spawn(
      process.execPath,
      [DAEMON_BIN, '--socket', daemonSocket],
      { stdio: 'ignore' },
    );
    await waitForChildExit(dupDaemon, 5000);
    assert.equal(fs.existsSync(daemonSocket), true, 'duplicate daemon must NOT unlink live socket');
    assert.equal(fs.lstatSync(daemonSocket).ino, originalIno, 'live socket inode must be unchanged');
    assert.equal(isProcessAlive(daemonPid), true);

    // Verify original daemon is still reachable by a new client
    const c2 = startMcpClient({
      CODEX_MCP_DAEMON: '1',
      CODEX_MCP_STANDALONE: '',
      CODEX_MCP_BIN: stubPath,
      CODEX_MCP_CONFIG_FILE: path.join(tmp, 'nonexistent-config.toml'),
      CODEX_MCP_STATE_DIR: stateDir,
      CODEX_MCP_DAEMON_DIR: daemonDir,
      CODEX_MCP_DAEMON_IDLE_TTL_SEC: '30',
      CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
    });
    try {
      await c2.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'p0lock-c2', version: '1' },
      });
      const st2 = await parseToolResult(
        c2.rpc('tools/call', { name: 'codex_status', arguments: {} }),
      );
      assert.equal(st2.daemon?.pid, daemonPid);
    } finally {
      c2.child.kill('SIGTERM');
      await waitForChildExit(c2.child);
    }
    console.log('PASS 7: P0 daemon lock ownership & live socket protection');
  } finally {
    c1.child.kill('SIGTERM');
    await waitForChildExit(c1.child);
    if (daemonPid) await killPidAndWait(daemonPid);
    if (daemonSocket) {
      try {
        fs.unlinkSync(daemonSocket);
      } catch {
        // ignore
      }
    }
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 8: P0 collectGitSummary Split-Brain & Wedged Git Timeout Guard ──
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cmcp-p0git-'));
  const stateDir = path.join(tmp, 'runs');
  const slowGitBinDir = path.join(tmp, 'slow-git-bin');
  const wedgedGitBinDir = path.join(tmp, 'wedged-git-bin');
  const repoDir = path.join(tmp, 'repo');
  fs.mkdirSync(stateDir, { recursive: true });
  fs.mkdirSync(slowGitBinDir, { recursive: true });
  fs.mkdirSync(wedgedGitBinDir, { recursive: true });
  fs.mkdirSync(repoDir, { recursive: true });

  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  // Fake git that sleeps 450ms before outputting status/diff
  const slowGitPath = path.join(slowGitBinDir, 'git');
  fs.writeFileSync(
    slowGitPath,
    `#!/bin/sh
sleep 0.45
if [ "$1" = "status" ]; then
  printf " M slow-file.txt\\n?? new-file.txt\\n"
elif [ "$1" = "diff" ]; then
  printf " 1 file changed, 2 insertions(+)\\n"
fi
`,
    { mode: 0o755 },
  );

  // Fake git that spawns a background child holding stdout open (simulates fsmonitor--daemon)
  const wedgedGitPath = path.join(wedgedGitBinDir, 'git');
  fs.writeFileSync(
    wedgedGitPath,
    `#!/bin/sh
(sleep 30) &
sleep 30
`,
    { mode: 0o755 },
  );

  const slowClient = startMcpClient({
    CODEX_MCP_DAEMON: '0',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: path.join(tmp, 'nonexistent-config.toml'),
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
    PATH: `${slowGitBinDir}:${process.env.PATH}`,
  });
  try {
    await slowClient.rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'p0git', version: '1' },
    });

    // 8a) Poll during slow collectGitSummary must wait and include git_summary
    const bg1 = await parseToolResult(
      slowClient.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'fast turn 1', cwd: repoDir, background: true },
      }),
    );
    // Sleep 60ms so turn/completed has arrived (stub takes 20ms) and collectGitSummary (450ms) is in-flight
    await sleep(80);
    const duringStatus = await parseToolResult(
      slowClient.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    assert.equal(
      duringStatus.active_turns.length,
      1,
      'turn must remain active while collectGitSummary is finalizing',
    );
    const polled = await parseToolResult(
      slowClient.rpc('tools/call', {
        name: 'codex_control',
        arguments: { action: 'poll', session_id: bg1.session_id, wait_sec: 5 },
      }),
    );
    assert.equal(polled.status, 'completed');
    assert.deepEqual(polled.git_summary?.changed_files, ['slow-file.txt']);
    assert.deepEqual(polled.git_summary?.untracked_files, ['new-file.txt']);

    // 8b) SIGTERM during collectGitSummary must flush completed status (NOT interrupted/inProgress)
    const bg2 = await parseToolResult(
      slowClient.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'fast turn 2', cwd: repoDir, background: true },
      }),
    );
    await sleep(80);
    slowClient.child.kill('SIGTERM');
    await waitForChildExit(slowClient.child);

    const flushed = JSON.parse(
      fs.readFileSync(path.join(stateDir, `${bg2.session_id}.latest.json`), 'utf8'),
    );
    assert.equal(
      flushed.status,
      'completed',
      `expected completed flush during collectGitSummary, got ${flushed.status}`,
    );
    assert.equal(flushed.ok, true);
    assert.ok(flushed.answer.includes('MSG=fast turn 2'));

    // 8c) Wedged git subprocess holding stdout open must not stall collectGitSummary past ~2s
    const prevPath = process.env.PATH;
    try {
      process.env.PATH = `${wedgedGitBinDir}:${prevPath}`;
      const t0 = performance.now();
      const summary = await collectGitSummary(repoDir);
      const elapsed = performance.now() - t0;
      assert.equal(summary, null);
      assert.ok(elapsed < 3500, `wedged collectGitSummary took too long: ${elapsed}ms`);
    } finally {
      process.env.PATH = prevPath;
    }
    console.log('PASS 8: P0 collectGitSummary split-brain fix & wedged git timeout guard');
  } finally {
    slowClient.child.kill('SIGTERM');
    await waitForChildExit(slowClient.child);
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 9: P1 Bounded Turn Tracking & Disconnected-Socket Memory Leak Fix ──
{
  const savedLatest = [...latestTurnByThread.entries()];
  const savedGateways = [...gatewayByThread.entries()];
  latestTurnByThread.clear();
  gatewayByThread.clear();

  const client = new CodexAppServerClient('default');
  try {
    const total = MAX_TRACKED_TURNS + 25;
    let firstRec = null;
    for (let i = 0; i < total; i += 1) {
      const tid = `thr-mem-${i}`;
      const turnId = `turn-mem-${i}`;
      let emitted = 0;
      const rec = createTurnRecord({
        threadId: tid,
        turnId,
        gateway: 'default',
        tool: 'review',
        cwd: null,
        progressToken: `pt-${i}`,
        emitProgress: () => {
          emitted += 1;
        },
      });
      rec.deltaBuffer = 'x'.repeat(2048);
      if (i === 0) firstRec = rec;
      client.registerTurn(rec);
      client._handleNotification('turn/completed', {
        threadId: tid,
        turn: { id: turnId, status: 'completed', items: [{ type: 'agentMessage', text: `done-${i}` }], durationMs: 1 },
      });
      await rec.donePromise;
      assert.equal(rec.emitProgress, null, 'emitProgress must be cleared on completion');
      assert.equal(rec.progressToken, null, 'progressToken must be cleared on completion');
      assert.equal(rec.deltaBuffer, '', 'deltaBuffer must be cleared on completion');
      assert.equal(emitted, 0);
    }
    assert.ok(firstRec && firstRec.status === 'completed');
    assert.ok(
      client.turnsByKey.size <= MAX_TRACKED_TURNS,
      `turnsByKey must be bounded (${client.turnsByKey.size} > ${MAX_TRACKED_TURNS})`,
    );
    assert.ok(
      latestTurnByThread.size <= MAX_TRACKED_TURNS,
      `latestTurnByThread must be bounded (${latestTurnByThread.size})`,
    );
    assert.ok(
      gatewayByThread.size <= MAX_TRACKED_TURNS,
      `gatewayByThread must be bounded (${gatewayByThread.size})`,
    );

    // loadedThreadsByGateway LRU bound check
    for (let i = 0; i < 250; i += 1) {
      markThreadLoaded('test:lru', `thr-lru-${i}`);
    }
    assert.ok(
      loadedThreadsByGateway.get('test:lru').size <= 200,
      'loadedThreadsByGateway must be bounded',
    );
    loadedThreadsByGateway.delete('test:lru');

    client.close();
    assert.equal(client.turnsByKey.size, 0, 'close() must clear turnsByKey');
    console.log('PASS 9: P1 bounded turnsByKey/gatewayByThread/loadedThreads & emitProgress release');
  } finally {
    client.close();
    latestTurnByThread.clear();
    gatewayByThread.clear();
    for (const [k, v] of savedLatest) latestTurnByThread.set(k, v);
    for (const [k, v] of savedGateways) gatewayByThread.set(k, v);
  }
}

// ─── Test 10: P1 child.stdin EPIPE Safety & Lifecycle Startup Races ──
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cmcp-p1life-'));
  const hangBin = path.join(tmp, 'hang-codex.mjs');
  fs.writeFileSync(
    hangBin,
    `#!/usr/bin/env node
// Reads stdin forever without answering initialize
process.stdin.resume();
setInterval(() => {}, 10_000);
`,
    { mode: 0o755 },
  );
  const okBin = path.join(tmp, 'ok-codex.mjs');
  writeFakeCodexStub(okBin);

  // 10a) EPIPE on SIGKILLed app-server stdin must not crash host process
  const epipeScript = `
    import { CodexAppServerClient } from ${JSON.stringify(path.join(ROOT, 'src', 'app-server.mjs'))};
    const client = new CodexAppServerClient('default');
    await client.ensureStarted();
    const pid = client.child.pid;
    process.kill(pid, 'SIGKILL');
    // Immediately write to broken stdin pipe before 'close' fires
    await client.request('model/list', {}, 2000).catch(() => {});
    client.close();
    console.log('EPIPE_SAFE_OK');
  `;
  const epipeOut = execFileSync(process.execPath, ['--input-type=module', '-e', epipeScript], {
    env: {
      ...process.env,
      CODEX_MCP_BIN: okBin,
      CODEX_MCP_CONFIG_FILE: path.join(tmp, 'missing.toml'),
      CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
    },
    encoding: 'utf8',
    timeout: 8000,
  });
  assert.ok(epipeOut.includes('EPIPE_SAFE_OK'));

  // 10b) Initialize timeout kills spawned child & cleans up tmpDir
  const timeoutScript = `
    import fs from 'node:fs';
    import { CodexAppServerClient } from ${JSON.stringify(path.join(ROOT, 'src', 'app-server.mjs'))};
    import { isProcessAlive } from ${JSON.stringify(path.join(ROOT, 'src', 'persistence.mjs'))};
    const client = new CodexAppServerClient('default', { initTimeoutMs: 180 });
    let spawnedPid = null;
    const origReq = client.request.bind(client);
    client.request = (...a) => {
      spawnedPid = client.child?.pid ?? null;
      return origReq(...a);
    };
    let threw = false;
    try {
      await client.ensureStarted();
    } catch {
      threw = true;
    }
    await new Promise((r) => setTimeout(r, 120));
    console.log(JSON.stringify({ threw, spawnedPid, alive: spawnedPid ? isProcessAlive(spawnedPid) : false, childNull: client.child === null }));
  `;
  const timeoutOut = JSON.parse(
    execFileSync(process.execPath, ['--input-type=module', '-e', timeoutScript], {
      env: {
        ...process.env,
        CODEX_MCP_BIN: hangBin,
        CODEX_MCP_CONFIG_FILE: path.join(tmp, 'missing.toml'),
        CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
      },
      encoding: 'utf8',
      timeout: 8000,
    }).trim(),
  );
  assert.equal(timeoutOut.threw, true);
  assert.ok(timeoutOut.spawnedPid > 0);
  assert.equal(timeoutOut.alive, false, 'timed-out initialize child must be killed');
  assert.equal(timeoutOut.childNull, true);

  // 10c) close() during pre-spawn await (slow Magpie /codex/models) must NOT spawn child or leak tmpDir
  const slowMagpie = http.createServer((req, res) => {
    setTimeout(() => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ models: [{ slug: 'gpt-6.3-magpie' }] }));
    }, 250);
  });
  await new Promise((r) => slowMagpie.listen(0, '127.0.0.1', r));
  try {
    const closeRaceScript = `
      import fs from 'node:fs';
      import { CodexAppServerClient } from ${JSON.stringify(path.join(ROOT, 'src', 'app-server.mjs'))};
      const client = new CodexAppServerClient('magpie');
      const p = client.ensureStarted();
      await new Promise((r) => setTimeout(r, 60));
      const observedTmp = client.tmpDir;
      client.close();
      let threw = false;
      try { await p; } catch { threw = true; }
      await new Promise((r) => setTimeout(r, 300));
      console.log(JSON.stringify({
        threw,
        childNull: client.child === null,
        tmpCleaned: observedTmp ? !fs.existsSync(observedTmp) : true,
      }));
    `;
    const closeRaceOut = JSON.parse(
      execFileSync(process.execPath, ['--input-type=module', '-e', closeRaceScript], {
        env: {
          ...process.env,
          CODEX_MCP_BIN: okBin,
          CODEX_MCP_MAGPIE_URL: `http://127.0.0.1:${slowMagpie.address().port}/v1`,
          MAGPIE_API_KEY: 'sk-magpie-race-key-123456',
          CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
        },
        encoding: 'utf8',
        timeout: 8000,
      }).trim(),
    );
    assert.equal(closeRaceOut.threw, true);
    assert.equal(closeRaceOut.childNull, true, 'must not spawn after close()');
    assert.equal(closeRaceOut.tmpCleaned, true, 'tmpDir must be cleaned up');

    // 10d) Concurrent ensureStarted() waiters when existing initPromise resolves right as child dies must not double-spawn
    const doubleSpawnScript = `
      import { CodexAppServerClient } from ${JSON.stringify(path.join(ROOT, 'src', 'app-server.mjs'))};
      const client = new CodexAppServerClient('default');
      let starts = 0;
      const origStart = client._start.bind(client);
      client._start = async () => {
        starts += 1;
        await origStart();
        if (starts === 1) {
          // Simulate child dying right as first init completes
          client.child.kill('SIGKILL');
          await new Promise((r) => setTimeout(r, 40));
        }
      };
      const first = client.ensureStarted().catch(() => {});
      // Two concurrent waiters join the in-flight first initPromise
      const [w1, w2] = await Promise.all([client.ensureStarted(), client.ensureStarted()]);
      await first;
      const alive = client.isAlive();
      client.close();
      console.log(JSON.stringify({ starts, alive }));
    `;
    const dsOut = JSON.parse(
      execFileSync(process.execPath, ['--input-type=module', '-e', doubleSpawnScript], {
        env: {
          ...process.env,
          CODEX_MCP_BIN: okBin,
          CODEX_MCP_CONFIG_FILE: path.join(tmp, 'missing.toml'),
          CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
        },
        encoding: 'utf8',
        timeout: 8000,
      }).trim(),
    );
    assert.equal(dsOut.alive, true);
    assert.equal(dsOut.starts, 2, `expected exactly 2 starts (1 failed + 1 shared retry), got ${dsOut.starts}`);
    console.log('PASS 10: P1 stdin EPIPE safety & ensureStarted/_start lifecycle races');
  } finally {
    slowMagpie.close();
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 11: P1 Shutdown Flush for Completed Turns & Same-Chunk turn/start Race ──
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cmcp-p1race-'));
  const stateDir = path.join(tmp, 'runs');
  fs.mkdirSync(stateDir, { recursive: true });
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  const env = {
    CODEX_MCP_DAEMON: '0',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: path.join(tmp, 'nonexistent-config.toml'),
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
  };

  const client = startMcpClient(env);
  try {
    await client.rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'p1race', version: '1' },
    });

    // 11a) Same-chunk turn/start + item/completed + turn/completed for BOTH exec and resume
    const fastExec = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'FAST_SAME_CHUNK', cwd: tmp },
      }, 5000),
    );
    assert.equal(fastExec.ok, true);
    assert.equal(fastExec.status, 'completed');
    assert.ok(fastExec.answer.startsWith('SAME_CHUNK_OK:'));

    const fastResume = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_resume',
        arguments: {
          session_id: fastExec.session_id,
          prompt: 'FAST_SAME_CHUNK',
          cwd: tmp,
        },
      }, 5000),
    );
    assert.equal(fastResume.ok, true);
    assert.equal(fastResume.status, 'completed');
    assert.notEqual(fastResume.turn_id, fastExec.turn_id);
    assert.equal(fastResume.answer, `SAME_CHUNK_OK:${fastResume.turn_id}`);

    // 11b) Immediately close stdin upon receiving response -> sync shutdown must flush completed .latest.json
    const lastExec = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'immediate stdin close', cwd: tmp },
      }),
    );
    client.child.stdin.end();
    await waitForChildExit(client.child);

    const diskLatest = JSON.parse(
      fs.readFileSync(path.join(stateDir, `${lastExec.session_id}.latest.json`), 'utf8'),
    );
    assert.equal(
      diskLatest.status,
      'completed',
      `expected completed on disk after immediate stdin close, got ${diskLatest.status}`,
    );
    assert.equal(diskLatest.ok, true);
    console.log('PASS 11: P1 same-chunk turn/start race (exec+resume) & immediate shutdown flush');
  } finally {
    client.child.kill('SIGTERM');
    await waitForChildExit(client.child);
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 12: P1 Daemon Security, Per-Client CWD, Overlapping Cancel, Idle Auto-Exit & Reconnect ──
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cmcp-12-'));
  const stateDir = path.join(tmp, 'runs');
  const daemonDir = path.join(tmp, 'sock');
  const repoA = path.join(tmp, 'repo-a');
  const repoB = path.join(tmp, 'repo-b');
  fs.mkdirSync(stateDir, { recursive: true });
  fs.mkdirSync(daemonDir, { recursive: true });
  fs.mkdirSync(repoA, { recursive: true });
  fs.mkdirSync(repoB, { recursive: true });
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  // 12a) ensurePrivateDir rejects symlink directory & shared /tmp directly
  const symlinkTarget = path.join(tmp, 'r');
  const symlinkDir = path.join(tmp, 's');
  fs.mkdirSync(symlinkTarget, { mode: 0o700 });
  fs.symlinkSync(symlinkTarget, symlinkDir);
  assert.throws(() => ensurePrivateDir(symlinkDir), /symlink/i);
  assert.throws(() => ensurePrivateDir('/tmp'), /shared temporary/i);

  // Symlink CODEX_MCP_DAEMON_DIR (<=96 bytes socket path) causes proxy to fall back to standalone
  const fallbackClient = startMcpClient({
    CODEX_MCP_DAEMON: '1',
    CODEX_MCP_STANDALONE: '',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: path.join(tmp, 'missing.toml'),
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_DAEMON_DIR: symlinkDir,
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
  });
  let unexpectedDaemonPid = null;
  try {
    await fallbackClient.rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'symlink-fallback', version: '1' },
    });
    const st = await parseToolResult(
      fallbackClient.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    if (st.daemon?.mode === 'daemon') unexpectedDaemonPid = st.daemon.pid;
    assert.equal(st.daemon?.mode, 'standalone', 'unsafe daemon dir must fall back to standalone');
  } finally {
    fallbackClient.child.kill('SIGTERM');
    await waitForChildExit(fallbackClient.child);
    if (unexpectedDaemonPid) await killPidAndWait(unexpectedDaemonPid);
  }

  // 12b) Two daemon clients with DIFFERENT process.cwd() sharing ONE daemon (omitted & relative cwd)
  //      + overlapping request IDs with notifications/cancelled + 1s idle auto-exit
  const daemonEnv = {
    CODEX_MCP_DAEMON: '1',
    CODEX_MCP_STANDALONE: '',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: path.join(tmp, 'missing.toml'),
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_DAEMON_DIR: daemonDir,
    CODEX_MCP_DAEMON_IDLE_TTL_SEC: '1',
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
  };
  let daemonPid = null;
  let daemonSocket = null;
  const cA = startMcpClient(daemonEnv, [], { cwd: repoA });
  const cB = startMcpClient(daemonEnv, [], { cwd: repoB });
  try {
    await Promise.all([
      cA.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'cwd-a', version: '1' },
      }),
      cB.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'cwd-b', version: '1' },
      }),
    ]);

    const sA = await parseToolResult(
      cA.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    daemonPid = sA.daemon?.pid ?? null;
    daemonSocket = sA.daemon?.socket ?? null;
    const sB = await parseToolResult(
      cB.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    assert.equal(sA.daemon?.mode, 'daemon');
    assert.equal(sA.daemon.pid, sB.daemon.pid);

    // Omitted cwd -> uses each client's own process.cwd() (realpath handles macOS /var -> /private/var)
    const realA = fs.realpathSync(repoA);
    const realB = fs.realpathSync(repoB);
    const [resA, resB, revA, revB] = await Promise.all([
      parseToolResult(cA.rpc('tools/call', { name: 'codex_exec', arguments: { prompt: 'no cwd A' } })),
      parseToolResult(cB.rpc('tools/call', { name: 'codex_exec', arguments: { prompt: 'dot cwd B', cwd: '.' } })),
      parseToolResult(cA.rpc('tools/call', { name: 'codex_review', arguments: {} })),
      parseToolResult(cB.rpc('tools/call', { name: 'codex_review', arguments: { cwd: '.' } })),
    ]);
    assert.equal(fs.realpathSync(resA.cwd), realA);
    assert.equal(fs.realpathSync(resB.cwd), realB);
    assert.ok(resA.answer.includes(`CWD=${resA.cwd}`));
    assert.ok(resB.answer.includes(`CWD=${resB.cwd}`));
    assert.equal(fs.realpathSync(revA.cwd), realA);
    assert.equal(fs.realpathSync(revB.cwd), realB);

    // Overlapping request IDs: both cA and cB send waiting polls with the EXACT SAME request id!
    const bgSlow = await parseToolResult(
      cA.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'SLOW_MEDIUM', background: true },
      }),
    );
    // Align next request IDs (both clients have sent exact same number of RPCs)
    const pollA = cA.rpcWithId('tools/call', {
      name: 'codex_control',
      arguments: { action: 'poll', session_id: bgSlow.session_id, wait_sec: 15 },
    });
    const pollB = cB.rpcWithId('tools/call', {
      name: 'codex_control',
      arguments: { action: 'poll', session_id: bgSlow.session_id, wait_sec: 15 },
    });
    await sleep(50);
    // Cancel only cA's poll
    cA.notify('notifications/cancelled', { requestId: pollA.id });
    const cancelledA = await parseToolResult(pollA.response);
    assert.equal(cancelledA.poll_cancelled, true);
    assert.equal(cancelledA.status, 'inProgress');
    // cB's poll with overlapping request ID must NOT be cancelled and must receive completion!
    const completedB = await parseToolResult(pollB.response);
    assert.equal(completedB.poll_cancelled, undefined);
    assert.equal(completedB.status, 'completed');

    // Disconnect both clients and verify 1s CODEX_MCP_DAEMON_IDLE_TTL_SEC auto-exit
    cA.child.stdin.end();
    cB.child.stdin.end();
    await Promise.all([waitForChildExit(cA.child), waitForChildExit(cB.child)]);

    await waitUntil(() => !isProcessAlive(daemonPid), 5000, 50);
    assert.equal(fs.existsSync(daemonSocket), false, 'idle daemon exit must clean up its socket');
    daemonPid = null;

    // 12c) Proxy reconnect/fallback when daemon socket closes immediately before first response
    const flakyDir = path.join(tmp, 'flaky');
    fs.mkdirSync(flakyDir, { mode: 0o700 });
    const flakySockPath = path.join(flakyDir, 'flaky.sock');
    const flakyServer = net.createServer((sock) => {
      // Simulate daemon exiting mid-handshake immediately upon client connect
      sock.destroy();
      flakyServer.close();
      try {
        fs.unlinkSync(flakySockPath);
      } catch {
        // ignore
      }
    });
    await new Promise((r) => flakyServer.listen(flakySockPath, r));
    fs.chmodSync(flakySockPath, 0o600);
    const proxyScript = `
      import { runDaemonProxy } from ${JSON.stringify(path.join(ROOT, 'src', 'daemon.mjs'))};
      await runDaemonProxy({
        socketPath: ${JSON.stringify(flakySockPath)},
        daemonScriptPath: ${JSON.stringify(path.join(tmp, 'nonexistent-daemon.mjs'))},
      });
    `;
    const proxyChild = spawn(process.execPath, ['--input-type=module', '-e', proxyScript], {
      stdio: ['pipe', 'pipe', 'pipe'],
      env: {
        ...process.env,
        CODEX_MCP_BIN: stubPath,
        CODEX_MCP_CONFIG_FILE: path.join(tmp, 'missing.toml'),
        CODEX_MCP_STATE_DIR: stateDir,
        CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
      },
    });
    try {
      const rl = readline.createInterface({ input: proxyChild.stdout });
      const firstLine = new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('proxy reconnect/fallback timed out')), 5000);
        rl.once('line', (line) => {
          clearTimeout(t);
          resolve(JSON.parse(line));
        });
      });
      proxyChild.stdin.write(
        `${JSON.stringify({
          jsonrpc: '2.0',
          id: 1,
          method: 'initialize',
          params: { protocolVersion: '2026-07-28', capabilities: {}, clientInfo: { name: 'flaky', version: '1' } },
        })}\n`,
      );
      const initResp = await firstLine;
      assert.equal(initResp.id, 1);
      assert.ok(initResp.result?.serverInfo?.name === 'codex-mcp');
    } finally {
      proxyChild.kill('SIGTERM');
      await waitForChildExit(proxyChild);
      try {
        flakyServer.close();
      } catch {
        // ignore
      }
    }
    console.log('PASS 12: P1 daemon dir security, per-client cwd, overlapping cancel, idle auto-exit & proxy fallback');
  } finally {
    cA.child.kill('SIGTERM');
    cB.child.kill('SIGTERM');
    await Promise.all([waitForChildExit(cA.child), waitForChildExit(cB.child)]);
    if (daemonPid) await killPidAndWait(daemonPid);
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Test 13: P1 MCP Tasks Protocol & P2 Reliability/Redaction/Review Validation ──
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cmcp-p1tasks-'));
  const stateDir = path.join(tmp, 'runs');
  fs.mkdirSync(stateDir, { recursive: true });
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  writeFakeCodexStub(stubPath);

  const secretKey = 'sk-boundary-secret-987654321';
  const keyFile = path.join(tmp, 'secret.key');
  fs.writeFileSync(keyFile, `${secretKey}\n`, { mode: 0o600 });
  const configFile = path.join(tmp, 'config.toml');
  fs.writeFileSync(
    configFile,
    `model_provider = "custom"
model = "gpt-6.3-astra"

[model_providers.custom]
name = "custom"
base_url = "http://127.0.0.1:9/v1"
env_key = "CUSTOM_GATEWAY_KEY"
wire_api = "responses"
`,
    { mode: 0o600 },
  );

  const client = startMcpClient({
    CODEX_MCP_DAEMON: '0',
    CODEX_MCP_BIN: stubPath,
    CODEX_MCP_CONFIG_FILE: configFile,
    CODEX_MCP_API_KEY_FILE: keyFile,
    CODEX_MCP_STATE_DIR: stateDir,
    CODEX_MCP_MAX_CONCURRENT_TURNS: '2',
    CODEX_MCP_DISABLE_ZSTD_RELAY: '1',
    CUSTOM_GATEWAY_KEY: '',
  });
  try {
    await client.rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'p1tasks', version: '1' },
    });

    // 13a) Unknown taskId returns JSON-RPC -32602 for get/result/cancel
    const badGet = await client.rpc('tasks/get', { taskId: 'missing-id' });
    assert.equal(badGet.error?.code, -32602);
    const badRes = await client.rpc('tasks/result', { taskId: 'missing-id' });
    assert.equal(badRes.error?.code, -32602);
    const badCancel = await client.rpc('tasks/cancel', { taskId: 'missing-id' });
    assert.equal(badCancel.error?.code, -32602);

    // 13b) tasks/cancel waits for delayed turn/completed and returns status='cancelled';
    //      cancelling already-terminal task returns -32602
    const delayedTask = await client.rpc('tools/call', {
      name: 'codex_exec',
      arguments: { prompt: 'SLOW_DELAYED_CANCEL', cwd: tmp },
      task: { ttl: 60_000 },
    });
    const delayedTaskId = delayedTask.result.task.taskId;
    const cancelRes = await client.rpc('tasks/cancel', { taskId: delayedTaskId });
    assert.equal(cancelRes.result?.status, 'cancelled');

    const secondCancel = await client.rpc('tasks/cancel', { taskId: delayedTaskId });
    assert.equal(secondCancel.error?.code, -32602);

    // 13c) Cancelling pending tasks/result via notifications/cancelled suppresses response
    const slowTask = await client.rpc('tools/call', {
      name: 'codex_exec',
      arguments: { prompt: 'SLOW_MEDIUM', cwd: tmp },
      task: { ttl: 60_000 },
    });
    const slowTaskId = slowTask.result.task.taskId;
    let unexpectedTasksResultReply = null;
    const resCall = client.rpcWithId('tasks/result', { taskId: slowTaskId });
    resCall.response.then((msg) => {
      unexpectedTasksResultReply = msg;
    });
    await sleep(40);
    client.notify('notifications/cancelled', { requestId: resCall.id });
    // Send a ping after cancel; server processes sequentially so if tasks/result had replied we'd see it
    const pingResp = await client.rpc('ping', {});
    assert.deepEqual(pingResp.result, {});
    await sleep(60);
    assert.equal(
      unexpectedTasksResultReply,
      null,
      'cancelled tasks/result must suppress JSON-RPC response',
    );
    resCall.dispose();
    // Clean up slowTask by waiting for completion via tasks/result
    const finalTaskRes = await client.rpc('tasks/result', { taskId: slowTaskId });
    assert.equal(JSON.parse(finalTaskRes.result.content[0].text).status, 'completed');

    // 13d) P2: Concurrency burst TOCTOU check (4 concurrent calls with max=2 -> 2 ok, 2 rejected)
    const burst = await Promise.all(
      [1, 2, 3, 4].map((n) =>
        client.rpc('tools/call', {
          name: 'codex_exec',
          arguments: { prompt: `SLOW burst ${n}`, cwd: tmp, background: true },
        }),
      ),
    );
    const burstOk = burst.filter((r) => !r.result?.isError);
    const burstErr = burst.filter((r) => r.result?.isError);
    assert.equal(burstOk.length, 2, `expected exactly 2 accepted, got ${burstOk.length}`);
    assert.equal(burstErr.length, 2, `expected exactly 2 rejected, got ${burstErr.length}`);
    for (const r of burstErr) {
      assert.ok(r.result.content[0].text.includes('Too many concurrent'));
    }
    // Wait for the 2 accepted turns to finish
    await Promise.all(
      burstOk.map((r) =>
        client.rpc('tools/call', {
          name: 'codex_control',
          arguments: {
            action: 'poll',
            session_id: JSON.parse(r.result.content[0].text).session_id,
            wait_sec: 5,
          },
        }),
      ),
    );

    // 13e) P2: Same-PID disk orphan detection & batch poll post-wait disk re-read
    const stInfo = await parseToolResult(
      client.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    const serverPid = stInfo.daemon.pid;
    const samePidOrphan = 'thr-same-pid-orphan';
    fs.writeFileSync(
      path.join(stateDir, `${samePidOrphan}.latest.json`),
      JSON.stringify({
        ok: true,
        status: 'inProgress',
        session_id: samePidOrphan,
        turn_id: 'turn-1',
        owner_pid: serverPid,
        cwd: tmp,
      }),
      { mode: 0o600 },
    );
    const orphanRes = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_control',
        arguments: { action: 'poll', session_id: samePidOrphan },
      }),
    );
    assert.equal(orphanRes.status, 'orphaned');
    assert.equal(orphanRes.ok, false);

    // Batch poll post-wait disk re-read: external session owned by THIS test runner PID transitions during wait
    const extSid = 'thr-external-live-proc';
    const extPath = path.join(stateDir, `${extSid}.latest.json`);
    fs.writeFileSync(
      extPath,
      JSON.stringify({
        ok: true,
        status: 'inProgress',
        session_id: extSid,
        turn_id: 'turn-ext-1',
        owner_pid: process.pid,
        cwd: tmp,
      }),
      { mode: 0o600 },
    );
    const liveWaitBg = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'SLOW_FAST', cwd: tmp, background: true },
      }),
    );
    setTimeout(() => {
      fs.writeFileSync(
        extPath,
        JSON.stringify({
          ok: true,
          status: 'completed',
          session_id: extSid,
          turn_id: 'turn-ext-1',
          owner_pid: process.pid,
          cwd: tmp,
          answer: 'EXTERNAL_DONE',
        }),
        { mode: 0o600 },
      );
    }, 60);
    const batchPostWait = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_control',
        arguments: {
          action: 'poll',
          session_ids: [liveWaitBg.session_id, extSid],
          wait_mode: 'all',
          wait_sec: 5,
        },
      }),
    );
    assert.equal(batchPostWait.results[extSid].status, 'completed');
    assert.equal(batchPostWait.results[extSid].answer, 'EXTERNAL_DONE');

    // 13f) P2: Redact BEFORE 60,000-char truncation (zero prefix leak of boundary-straddling secret)
    const longRes = await parseToolResult(
      client.rpc('tools/call', {
        name: 'codex_exec',
        arguments: { prompt: 'LONG_SECRET_BOUNDARY', cwd: tmp },
      }),
    );
    assert.equal(longRes.ok, true);
    assert.ok(!longRes.answer.includes('sk-boundary'), 'secret straddling 60k boundary must not leak prefix');
    assert.ok(longRes.answer.includes('[REDACTED]'));

    // 13g) P2: codex_review target validation
    for (const badArgs of [
      { cwd: tmp, uncommitted: true, base: 'main' },
      { cwd: tmp, uncommitted: true, commit: 'abc1234' },
      { cwd: tmp, uncommitted: false },
    ]) {
      const badRev = await client.rpc('tools/call', {
        name: 'codex_review',
        arguments: badArgs,
      });
      assert.equal(badRev.result.isError, true, `expected validation error for ${JSON.stringify(badArgs)}`);
    }

    console.log('PASS 13: P1 MCP Tasks protocol + P2 concurrency/orphan/batch-cache/redaction/review fixes');
  } finally {
    client.child.kill('SIGTERM');
    await waitForChildExit(client.child);
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

// ─── Optional Live Probe: Standalone + Isolated Shared Daemon (--live) ──
if (RUN_LIVE) {
  // Live 1: Standalone summary vs models
  const standalone = startMcpClient({ CODEX_MCP_DAEMON: '0' });
  try {
    await standalone.rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'live-standalone', version: '1' },
    });
    const summary = await parseToolResult(
      standalone.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    assert.equal(summary.backend, 'codex-app-server');
    assert.equal(summary.detail, 'summary');
    assert.equal(summary.app_server?.running, false);

    const models = await parseToolResult(
      standalone.rpc('tools/call', {
        name: 'codex_status',
        arguments: { detail: 'models' },
      }),
    );
    assert.equal(models.backend, 'codex-app-server');
    assert.equal(models.app_server?.running, true);
    console.log(
      `PASS LIVE (standalone): ${models.codex_version}, default=${models.default_config?.model}, native_models=${models.app_server?.models?.length}`,
    );
  } finally {
    standalone.child.kill('SIGTERM');
    await waitForChildExit(standalone.child);
  }

  // Live 2: Isolated shared daemon startup/sharing/shutdown
  const liveTmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cmcp-live-'));
  const liveStateDir = path.join(liveTmp, 'runs');
  const liveDaemonDir = path.join(liveTmp, 'sock');
  fs.mkdirSync(liveStateDir, { recursive: true });
  fs.mkdirSync(liveDaemonDir, { recursive: true });

  const liveDaemonEnv = {
    CODEX_MCP_DAEMON: '1',
    CODEX_MCP_STANDALONE: '',
    CODEX_MCP_STATE_DIR: liveStateDir,
    CODEX_MCP_DAEMON_DIR: liveDaemonDir,
    CODEX_MCP_DAEMON_IDLE_TTL_SEC: '15',
  };
  let liveDaemonPid = null;
  let liveDaemonSocket = null;
  const lc1 = startMcpClient(liveDaemonEnv);
  const lc2 = startMcpClient(liveDaemonEnv);
  try {
    await Promise.all([
      lc1.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'live-daemon-1', version: '1' },
      }),
      lc2.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'live-daemon-2', version: '1' },
      }),
    ]);
    const st1 = await parseToolResult(
      lc1.rpc('tools/call', { name: 'codex_status', arguments: { detail: 'models' } }),
    );
    liveDaemonPid = st1.daemon?.pid ?? null;
    liveDaemonSocket = st1.daemon?.socket ?? null;
    const st2 = await parseToolResult(
      lc2.rpc('tools/call', { name: 'codex_status', arguments: {} }),
    );
    if (!liveDaemonPid) liveDaemonPid = st2.daemon?.pid ?? null;
    if (!liveDaemonSocket) liveDaemonSocket = st2.daemon?.socket ?? null;
    assert.equal(st1.daemon?.mode, 'daemon');
    assert.equal(st2.daemon?.mode, 'daemon');
    assert.equal(st1.daemon.pid, st2.daemon.pid);
    assert.equal(st2.daemon.connected_clients, 2);
    assert.equal(st1.app_server?.running, true);
    assert.equal(st2.app_server?.running, true);
    assert.equal(st1.app_server.pid, st2.app_server.pid);
    console.log(
      `PASS LIVE (daemon): daemon_pid=${liveDaemonPid}, shared_app_server_pid=${st1.app_server.pid}, clients=${st2.daemon.connected_clients}`,
    );
  } finally {
    lc1.child.kill('SIGTERM');
    lc2.child.kill('SIGTERM');
    await Promise.all([waitForChildExit(lc1.child), waitForChildExit(lc2.child)]);
    if (liveDaemonPid) {
      await killPidAndWait(liveDaemonPid);
    }
    if (liveDaemonSocket) {
      try {
        fs.unlinkSync(liveDaemonSocket);
      } catch {
        // ignore
      }
    }
    fs.rmSync(liveTmp, { recursive: true, force: true });
  }
}
