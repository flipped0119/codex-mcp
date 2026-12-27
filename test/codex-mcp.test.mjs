#!/usr/bin/env node
/**
 * Comprehensive automated test suite for @flipped0119/codex-mcp.
 *
 * Default (`npm test`): deterministic, self-contained, zero external network
 * calls (CI-safe on macOS/Linux/Node 20+).
 * Optional (`npm run test:live`): additionally probes the local native
 * `codex app-server` binary.
 */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';
import zlib from 'node:zlib';

import { buildChildEnv } from '../src/config.mjs';
import {
  closeAllZstdRelays,
  ensureZstdRelayForBaseUrl,
} from '../src/zstd-relay.mjs';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const BIN = path.join(ROOT, 'bin', 'codex-mcp.mjs');
const RUN_LIVE = process.argv.includes('--live');

function startMcpClient(extraEnv = {}) {
  const child = spawn(process.execPath, [BIN], {
    stdio: ['pipe', 'pipe', 'pipe'],
    env: { ...process.env, ...extraEnv },
  });
  let stderr = '';
  child.stderr.on('data', (c) => {
    stderr += c.toString('utf8');
  });
  const rl = readline.createInterface({ input: child.stdout });
  const pending = new Map();
  const notifications = [];
  rl.on('line', (line) => {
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
  const rpcWithId = (method, params) => {
    const id = nextId++;
    const response = new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error(`RPC timeout for ${method}\nstderr: ${stderr}`)),
        20_000,
      );
      pending.set(id, (msg) => {
        clearTimeout(timer);
        resolve(msg);
      });
      child.stdin.write(
        `${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`,
      );
    });
    return { id, response };
  };
  const rpc = (method, params) => rpcWithId(method, params).response;
  return { child, rpc, rpcWithId, notify, notifications };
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

// ─── Test 2: Full Deterministic Protocol, Dynamic Dir/Catalog, Tasks, Webhooks ─
{
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'codex-mcp-suite-'));
  const repoA = path.join(tmp, 'repo-alpha');
  const repoB = path.join(tmp, 'repo-beta');
  const stateDir = path.join(tmp, 'state-runs');
  fs.mkdirSync(repoA, { recursive: true });
  fs.mkdirSync(repoB, { recursive: true });

  const fakeApiKey = 'sk-provider-secret-test-999999';
  const apiKeyFile = path.join(tmp, 'provider.key');
  fs.writeFileSync(apiKeyFile, `${fakeApiKey}\n`, { mode: 0o600 });

  // Mock gateway serving /v1/models (counts hits to verify TTL cache)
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

  // Stub codex app-server tracking its PID and per-thread cwd
  const stubPath = path.join(tmp, 'fake-codex.mjs');
  fs.writeFileSync(
    stubPath,
    `#!/usr/bin/env node
import readline from 'node:readline';
const args = process.argv.slice(2);
if (args[0] === '--version') {
  console.log('codex-cli 0.180.0-stub');
  process.exit(0);
}
const send = (o) => process.stdout.write(JSON.stringify(o) + '\\n');
let threadCounter = 0;
let turnCounter = 0;
const threadCwds = new Map();
const activeTimers = new Map();
const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  const m = JSON.parse(line);
  if (m.id === undefined) return;
  if (m.method === 'initialize') {
    send({ id: m.id, result: { userAgent: 'codex-stub/0.180.0', codexHome: '/tmp', platformFamily: 'unix', platformOs: 'linux' } });
  } else if (m.method === 'model/list') {
    send({ id: m.id, result: { data: [{ id: 'gpt-6.3-astra', displayName: 'GPT 6.3 Astra', isDefault: true, defaultReasoningEffort: 'high' }], nextCursor: null } });
  } else if (m.method === 'thread/start') {
    const tid = 'thr-' + (++threadCounter);
    threadCwds.set(tid, m.params.cwd || '/tmp');
    send({ id: m.id, result: { thread: { id: tid }, model: m.params.model || 'gpt-6.3-astra', modelProvider: 'custom', cwd: m.params.cwd || '/tmp', approvalPolicy: 'never', reasoningEffort: 'high' } });
  } else if (m.method === 'thread/resume') {
    send({ id: m.id, result: { thread: { id: m.params.threadId }, model: m.params.model || 'gpt-6.3-astra', modelProvider: 'custom', cwd: m.params.cwd || threadCwds.get(m.params.threadId) || '/tmp', approvalPolicy: 'never', reasoningEffort: 'high' } });
  } else if (m.method === 'turn/start') {
    const turnId = 'turn-' + (++turnCounter);
    const tid = m.params.threadId;
    const text = m.params.input?.[0]?.text || '';
    const cwd = m.params.cwd || threadCwds.get(tid) || '/tmp';
    send({ id: m.id, result: { turn: { id: turnId, status: 'inProgress', items: [] } } });
    const delay = text === 'SLOW_POLL' ? 1500 : text.includes('SLOW') ? 260 : 20;
    const t = setTimeout(() => {
      activeTimers.delete(tid);
      send({ method: 'item/completed', params: { threadId: tid, turnId, completedAtMs: Date.now(), item: { type: 'fileChange', id: 'fc1', status: 'completed', changes: [{ path: 'src/app.ts', kind: 'update' }] } } });
      send({ method: 'item/completed', params: { threadId: tid, turnId, completedAtMs: Date.now(), item: { type: 'agentMessage', id: 'am1', text: 'PID=' + process.pid + ':CWD=' + cwd + ':MSG=' + text + ':KEY=' + (process.env.CUSTOM_GATEWAY_KEY || '') } } });
      send({ method: 'thread/tokenUsage/updated', params: { threadId: tid, turnId, tokenUsage: { last: { inputTokens: 100, outputTokens: 12 }, total: { inputTokens: 100, outputTokens: 12 }, modelContextWindow: 200000 } } });
      send({ method: 'turn/completed', params: { threadId: tid, turn: { id: turnId, status: 'completed', items: [], durationMs: delay } } });
    }, delay);
    activeTimers.set(tid, { timer: t, turnId });
  } else if (m.method === 'turn/steer') {
    const { threadId, expectedTurnId: turnId } = m.params;
    if (activeTimers.get(threadId)?.turnId !== turnId) {
      send({ id: m.id, error: { code: -32000, message: 'turn is no longer active' } });
      return;
    }
    for (let i = 1; i <= 7; i++) {
      const command = 'step ' + i + ' ' + process.env.CUSTOM_GATEWAY_KEY;
      send({ method: 'item/started', params: { threadId, turnId, item: { type: 'commandExecution', command } } });
    }
    send({ id: m.id, result: { turnId } });
  } else if (m.method === 'turn/interrupt') {
    const entry = activeTimers.get(m.params.threadId);
    if (entry) {
      clearTimeout(entry.timer);
      activeTimers.delete(m.params.threadId);
      send({ method: 'turn/completed', params: { threadId: m.params.threadId, turn: { id: m.params.turnId, status: 'interrupted', items: [], durationMs: 5 } } });
    }
    send({ id: m.id, result: {} });
  } else if (m.method === 'review/start') {
    const turnId = 'turn-' + (++turnCounter);
    const tid = m.params.threadId;
    send({ id: m.id, result: { reviewThreadId: tid, turn: { id: turnId, status: 'inProgress', items: [] } } });
    setTimeout(() => {
      send({ method: 'item/completed', params: { threadId: tid, turnId, completedAtMs: Date.now(), item: { type: 'exitedReviewMode', id: 'rev1', review: 'REVIEW_OK:' + m.params.target.type } } });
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

  const sharedEnv = {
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
    const init = await rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'suite', version: '2.2' },
    });
    assert.equal(init.result.serverInfo.version, '2.2.0');
    assert.equal(init.result.capabilities.tools.listChanged, true);
    assert.ok(
      init.result.capabilities.extensions['io.modelcontextprotocol/tasks'] !==
        undefined,
    );

    const tools = (await rpc('tools/list', {})).result.tools;
    assert.deepEqual(
      tools.map((t) => t.name).sort(),
      ['codex_control', 'codex_exec', 'codex_resume', 'codex_review', 'codex_status'],
    );
    assert.ok(
      tools.find((t) => t.name === 'codex_exec').description.includes('gpt-6.3-astra'),
    );

    // 2a) Dynamic working directory loading across repoA & repoB on ONE warm app-server PID
    const execA = JSON.parse(
      (
        await rpc('tools/call', {
          name: 'codex_exec',
          arguments: { prompt: 'work A', cwd: repoA, webhook_url: webhookUrl },
        })
      ).result.content[0].text,
    );
    const execB = JSON.parse(
      (
        await rpc('tools/call', {
          name: 'codex_exec',
          arguments: { prompt: 'work B', cwd: repoB },
        })
      ).result.content[0].text,
    );
    assert.equal(execA.ok, true);
    assert.equal(execB.ok, true);
    assert.ok(execA.answer.includes(`CWD=${repoA}`));
    assert.ok(execB.answer.includes(`CWD=${repoB}`));
    // Same warm app-server PID served both directories without restart!
    const pidA = /PID=(\d+)/.exec(execA.answer)?.[1];
    const pidB = /PID=(\d+)/.exec(execB.answer)?.[1];
    assert.ok(pidA && pidA === pidB, `expected shared warm PID, got ${pidA} vs ${pidB}`);
    assert.ok(!execA.answer.includes(fakeApiKey));
    assert.ok(execA.answer.includes('KEY=[REDACTED]'));

    // 2b) Signed webhook delivery + SSRF rejection
    for (let i = 0; i < 20 && receivedWebhooks.length === 0; i++) {
      await new Promise((r) => setTimeout(r, 40));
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

    // 2c) Dynamic catalog TTL caching + force_refresh
    const st1 = JSON.parse(
      (await rpc('tools/call', { name: 'codex_status', arguments: {} })).result
        .content[0].text,
    );
    assert.deepEqual(st1.gateways.default.codex_models, [
      'gpt-6.2-sol',
      'gpt-6.3-astra',
    ]);
    assert.equal(modelsFetchCount, 1);

    const st2 = JSON.parse(
      (await rpc('tools/call', { name: 'codex_status', arguments: {} })).result
        .content[0].text,
    );
    assert.equal(st2.gateways.default.cached, true);
    assert.equal(modelsFetchCount, 1);

    await rpc('tools/call', {
      name: 'codex_status',
      arguments: { force_refresh: true },
    });
    assert.equal(modelsFetchCount, 2);

    // Cancel a single wait, then steer the same background turn.
    const payload = async (response) => JSON.parse((await response).result.content[0].text);
    const start = await payload(rpc('tools/call', {
      name: 'codex_exec',
      arguments: {
        prompt: 'SLOW_POLL', cwd: repoA, background: true,
        model: 'gpt-6.2-sol', reasoning_effort: 'medium',
      },
    }));
    assert.equal(start.status, 'inProgress');
    const control = (action, options = {}) => ({
      name: 'codex_control',
      arguments: { action, session_id: start.session_id, ...options },
    });
    const wait = rpcWithId('tools/call', control('poll', { wait_sec: 30 }));
    const cancelledAt = performance.now();
    notify('notifications/cancelled', { requestId: wait.id });
    const cancelled = await payload(wait.response);
    assert.ok(performance.now() - cancelledAt < 1000, 'poll should exit promptly');
    assert.equal(cancelled.poll_cancelled, true);
    assert.equal(cancelled.ok, true);
    assert.equal(cancelled.status, 'inProgress');
    assert.equal(cancelled.turn_id, start.turn_id);

    const steer = await payload(rpc('tools/call', control('steer', { prompt: 'continue' })));
    assert.equal(steer.ok, true);
    assert.equal(steer.turn_id, start.turn_id);
    const progress = await payload(rpc('tools/call', control('poll')));
    assert.equal(progress.status, 'inProgress');
    assert.equal(progress.poll_cancelled, undefined);
    assert.ok(!JSON.stringify(progress).includes(fakeApiKey));

    // Recover the active turn with only the five most recent events.
    const activeTurns = async () =>
      (await payload(rpc('tools/call', { name: 'codex_status', arguments: {} }))).active_turns;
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

    const finalPoll = rpc('tools/call', control('poll', { wait_sec: 30 }));
    notify('notifications/cancelled', { requestId: wait.id });
    notify('notifications/cancelled', { requestId: 'unknown' });
    const completed = await payload(finalPoll);
    assert.equal(completed.status, 'completed');
    assert.equal(completed.turn_id, start.turn_id);
    assert.equal(completed.poll_cancelled, undefined);
    assert.deepEqual(await activeTurns(), []);
    console.log('PASS: poll cancellation, steering and active turn recovery');

    // 2d) MCP Tasks (io.modelcontextprotocol/tasks) + concurrency cap + cancel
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
    for (let i = 0; i < 20; i++) {
      await new Promise((r) => setTimeout(r, 40));
      const p = await rpc('tasks/get', { taskId: t1.result.taskId });
      if (p.result.status !== 'working') {
        done1 = p.result;
        break;
      }
    }
    assert.equal(done1?.status, 'completed');
    assert.ok(done1?.result?.content?.[0]?.text.includes('SLOW one'));

    // 2e) Review + compact + resume
    const rev = JSON.parse(
      (
        await rpc('tools/call', {
          name: 'codex_review',
          arguments: { cwd: repoA, base: 'main' },
        })
      ).result.content[0].text,
    );
    assert.equal(rev.ok, true);
    assert.equal(rev.answer, 'REVIEW_OK:baseBranch');

    const cmp = JSON.parse(
      (
        await rpc('tools/call', {
          name: 'codex_control',
          arguments: { action: 'compact', session_id: execA.session_id },
        })
      ).result.content[0].text,
    );
    assert.equal(cmp.started, true);

    const resA = JSON.parse(
      (
        await rpc('tools/call', {
          name: 'codex_resume',
          arguments: {
            session_id: execA.session_id,
            prompt: 'followup',
            cwd: repoA,
          },
        })
      ).result.content[0].text,
    );
    assert.equal(resA.ok, true);
    assert.ok(resA.answer.includes('MSG=followup'));

    // 2f) Dynamic config.toml hot-reload without restarting MCP server
    fs.writeFileSync(
      configFile,
      fs.readFileSync(configFile, 'utf8').replace('gpt-6.3-astra', 'gpt-6.2-sol'),
      { mode: 0o600 },
    );
    // Ensure mtime shifts on fast filesystems
    const future = new Date(Date.now() + 2000);
    fs.utimesSync(configFile, future, future);
    const updatedTools = (await rpc('tools/list', {})).result.tools;
    assert.ok(
      updatedTools
        .find((t) => t.name === 'codex_exec')
        .description.includes('gpt-6.2-sol'),
    );

    // Wait briefly for async disk flush before testing restart recovery
    await new Promise((r) => setTimeout(r, 120));
    console.log(
      'PASS 2: dynamic cwd/catalog/config, MCP Tasks 2026-07-28, concurrency cap, signed webhook & SSRF guard',
    );

    // 2g) Fresh process restores persisted result from disk via codex_control(poll)
    const fresh = startMcpClient(sharedEnv);
    try {
      await fresh.rpc('initialize', {
        protocolVersion: '2026-07-28',
        capabilities: {},
        clientInfo: { name: 'recovery', version: '1' },
      });
      const restored = JSON.parse(
        (
          await fresh.rpc('tools/call', {
            name: 'codex_control',
            arguments: { action: 'poll', session_id: execA.session_id },
          })
        ).result.content[0].text,
      );
      assert.equal(restored.ok, true);
      assert.equal(restored.restored_from_disk, true);
      assert.equal(restored.session_id, execA.session_id);
      console.log('PASS 3: cross-restart disk state recovery');
    } finally {
      fresh.child.kill('SIGTERM');
    }
  } finally {
    child.kill('SIGTERM');
    mockGateway.close();
    webhookServer.close();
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

// ─── Optional Test 3: Live local `codex app-server` probe (--live) ──
if (RUN_LIVE) {
  const { child, rpc } = startMcpClient();
  try {
    await rpc('initialize', {
      protocolVersion: '2026-07-28',
      capabilities: {},
      clientInfo: { name: 'live-probe', version: '1' },
    });
    const st = JSON.parse(
      (await rpc('tools/call', { name: 'codex_status', arguments: {} })).result
        .content[0].text,
    );
    assert.equal(st.backend, 'codex-app-server');
    assert.equal(st.app_server?.running, true);
    console.log(
      `PASS LIVE: ${st.codex_version}, default=${st.default_config?.model}, native_models=${st.app_server?.models?.length}`,
    );
  } finally {
    child.kill('SIGTERM');
  }
}
