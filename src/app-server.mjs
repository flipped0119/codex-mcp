/**
 * Persistent warm `codex app-server` JSON-RPC 2.0 client.
 *
 * Key properties:
 * - Single long-lived `codex app-server` per gateway serves arbitrary project
 *   working directories (`cwd`) dynamically via `thread/start` & `thread/resume`.
 * - Idle TTL auto-reclaim (`CODEX_MCP_IDLE_TTL_SEC`, default 30m, 0 disables)
 *   releases memory when no turns are running.
 * - Detects `~/.codex/config.toml` or Magpie catalog changes when idle and
 *   transparently restarts on the next request without dropping active turns.
 */
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';

import { ensureMagpieCatalogFile } from './catalog.mjs';
import {
  buildChildEnv,
  CODEX_BIN,
  collectSecretsToRedact,
  getConfigFingerprint,
  getIdleTtlMs,
  MAGPIE_BASE_URL,
  MAX_EVENTS_SUMMARY,
  MAX_OUTPUT_CHARS,
  MAX_RECENT_EVENTS,
  MAX_TRACKED_TURNS,
  parseDefaultCodexConfig,
  redactText,
  SERVER_NAME,
  SERVER_VERSION,
  tomlString,
} from './config.mjs';
import {
  appendDiskEvent,
  deliverWebhookCallback,
  statePathsForSession,
  writeDiskLatest,
} from './persistence.mjs';
import { ensureZstdRelayForBaseUrl } from './zstd-relay.mjs';

/** @type {Map<string, CodexAppServerClient>} */
export const appServerClients = new Map();
/** @type {Map<string, Set<string>>} */
export const loadedThreadsByGateway = new Map();
/** @type {Map<string, TurnRecord>} */
export const latestTurnByThread = new Map();
/** @type {Map<string, string>} */
export const gatewayByThread = new Map();

let progressEmitter = null;
export function setProgressEmitter(fn) {
  progressEmitter = fn;
}

export function killProcessGroup(child, signal) {
  try {
    if (child?.pid) process.kill(-child.pid, signal);
  } catch {
    try {
      child?.kill(signal);
    } catch {
      // already exited
    }
  }
}

export function markThreadLoaded(gateway, threadId) {
  let set = loadedThreadsByGateway.get(gateway);
  if (!set) {
    set = new Set();
    loadedThreadsByGateway.set(gateway, set);
  }
  set.add(threadId);
}

export function isThreadLoaded(gateway, threadId) {
  return loadedThreadsByGateway.get(gateway)?.has(threadId) === true;
}

export function countActiveTurns() {
  let count = 0;
  for (const rec of latestTurnByThread.values()) {
    if (rec.status === 'inProgress') count += 1;
  }
  return count;
}

export function recentEventSummary(rec, limit) {
  const secrets = collectSecretsToRedact();
  return rec.recentEvents.slice(-limit).map(({ at, event }) => ({
    at,
    event: redactText(event, secrets),
  }));
}

export function buildTurnPayloadObject(
  rec,
  { isBackgroundStart = false, timedOut = false, pollCancelled = false } = {},
) {
  const answer =
    rec.reviewText || rec.lastAgentMessage || rec.deltaBuffer.trim() || '';
  const ok = isBackgroundStart
    ? true
    : !timedOut && rec.status === 'completed' && rec.errors.length === 0;
  const elapsedMs = rec.durationMs ?? Date.now() - rec.startedAt;

  return {
    ok,
    backend: 'codex-app-server',
    gateway: rec.gateway,
    status: timedOut ? 'timed_out' : rec.status,
    session_id: rec.threadId,
    turn_id: rec.turnId,
    ...(rec.taskId ? { task_id: rec.taskId } : {}),
    ...(rec.model ? { model: rec.model } : {}),
    ...(rec.reasoningEffort ? { reasoning_effort: rec.reasoningEffort } : {}),
    cwd: rec.cwd,
    duration_ms: elapsedMs,
    ...(timedOut ? { timed_out: true } : {}),
    ...(pollCancelled ? { poll_cancelled: true } : {}),
    ...(rec.compactedCount > 0 ? { compacted_count: rec.compactedCount } : {}),
    ...(rec.usage ? { usage: rec.usage } : {}),
    ...(rec.fileChanges.length > 0 ? { file_changes: rec.fileChanges } : {}),
    ...(rec.commands.length > 0 ? { commands: rec.commands } : {}),
    ...(rec.status === 'inProgress' && rec.recentEvents.length > 0
      ? { recent_events: recentEventSummary(rec, 10) }
      : {}),
    ...(rec.eventFile ? { event_file: rec.eventFile } : {}),
    ...(rec.resultFile ? { result_file: rec.resultFile } : {}),
    ...(rec.webhookDelivery ? { webhook_delivery: rec.webhookDelivery } : {}),
    ...(rec.errors.length > 0
      ? { errors: rec.errors.map((e) => redactText(e)) }
      : {}),
    ...(answer
      ? {
          answer:
            answer.length > MAX_OUTPUT_CHARS
              ? `${redactText(answer.slice(0, MAX_OUTPUT_CHARS))}\n\n...[truncated ${answer.length - MAX_OUTPUT_CHARS} chars]`
              : redactText(answer),
        }
      : {}),
  };
}

export function createTurnRecord({
  threadId,
  turnId,
  gateway,
  model,
  reasoningEffort,
  cwd,
  progressToken,
  webhookUrl,
  onTaskUpdated,
}) {
  let resolveDone;
  const donePromise = new Promise((resolve) => {
    resolveDone = resolve;
  });
  const nowIso = new Date().toISOString();
  const paths = statePathsForSession(threadId);
  const rec = {
    threadId,
    turnId,
    gateway,
    model,
    reasoningEffort,
    cwd,
    status: 'inProgress',
    createdAt: nowIso,
    lastUpdatedAt: nowIso,
    startedAt: Date.now(),
    completedAt: null,
    durationMs: null,
    lastAgentMessage: '',
    deltaBuffer: '',
    reviewText: '',
    commands: [],
    fileChanges: [],
    recentEvents: [],
    usage: null,
    compactedCount: 0,
    errors: [],
    progressToken: progressToken ?? null,
    progressSeq: 0,
    webhookUrl: webhookUrl || null,
    webhookDelivery: null,
    eventFile: paths?.ndjson ?? null,
    resultFile: paths?.latest ?? null,
    taskId: null,
    onTaskUpdated: onTaskUpdated || null,
    donePromise,
    resolveDone,
  };
  void appendDiskEvent(threadId, {
    type: 'turn_started',
    turn_id: turnId,
    gateway,
    model,
    reasoning_effort: reasoningEffort,
    cwd,
  });
  void writeDiskLatest(
    threadId,
    buildTurnPayloadObject(rec, { isBackgroundStart: true }),
  );
  return rec;
}

export function pushRecentEvent(rec, text) {
  if (!text) return;
  const nowIso = new Date().toISOString();
  rec.lastUpdatedAt = nowIso;
  rec.onTaskUpdated?.(rec, nowIso);
  rec.recentEvents.push({ at: nowIso, event: text });
  if (rec.recentEvents.length > MAX_RECENT_EVENTS) {
    rec.recentEvents.shift();
  }
  void appendDiskEvent(rec.threadId, {
    type: 'event',
    turn_id: rec.turnId,
    event: text,
  });
  if (
    progressEmitter &&
    rec.progressToken !== null &&
    rec.progressToken !== undefined
  ) {
    rec.progressSeq += 1;
    progressEmitter(
      rec.progressToken,
      rec.progressSeq,
      redactText(text).slice(0, 300),
    );
  }
}

function finalizeTurnArtifacts(rec) {
  rec.lastUpdatedAt = new Date().toISOString();
  rec.onTaskUpdated?.(rec, rec.lastUpdatedAt);
  const payloadObj = buildTurnPayloadObject(rec);
  void appendDiskEvent(rec.threadId, {
    type: 'turn_completed',
    turn_id: rec.turnId,
    status: rec.status,
    duration_ms: rec.durationMs,
    ok: payloadObj.ok,
  });
  void writeDiskLatest(rec.threadId, payloadObj);
  if (rec.webhookUrl) {
    void deliverWebhookCallback(rec, payloadObj).then(() => {
      void writeDiskLatest(rec.threadId, buildTurnPayloadObject(rec));
    });
  }
}

function pruneTrackedTurns() {
  if (latestTurnByThread.size <= MAX_TRACKED_TURNS) return;
  for (const [tid, rec] of latestTurnByThread) {
    if (rec.status !== 'inProgress') {
      latestTurnByThread.delete(tid);
      if (latestTurnByThread.size <= MAX_TRACKED_TURNS) break;
    }
  }
}

export class CodexAppServerClient {
  constructor(gateway, { disableNestedMcp = false } = {}) {
    this.gateway = gateway;
    this.disableNestedMcp = disableNestedMcp;
    this.child = null;
    this.rl = null;
    this.nextId = 1;
    this.pending = new Map();
    this.turnsByKey = new Map();
    this.activeTurnByThread = new Map();
    this.stderrTail = '';
    this.tmpDir = null;
    this.initPromise = null;
    this.userAgent = null;
    this.closed = false;
    this.configFingerprint = null;
    this.catalogHash = null;
    this.lastActivityAt = Date.now();
    this.idleTimer = null;
  }

  isAlive() {
    return (
      !this.closed &&
      this.child !== null &&
      this.child.exitCode === null &&
      !this.child.killed
    );
  }

  touchActivity() {
    this.lastActivityAt = Date.now();
    this._scheduleIdleReclaim();
  }

  _scheduleIdleReclaim() {
    if (this.idleTimer) {
      clearTimeout(this.idleTimer);
      this.idleTimer = null;
    }
    const ttlMs = getIdleTtlMs();
    if (!ttlMs || !this.isAlive()) return;
    this.idleTimer = setTimeout(() => {
      this.idleTimer = null;
      if (!this.isAlive()) return;
      if (this.activeTurnByThread.size > 0 || this.pending.size > 0) {
        this._scheduleIdleReclaim();
        return;
      }
      if (Date.now() - this.lastActivityAt >= ttlMs) {
        this.close();
      } else {
        this._scheduleIdleReclaim();
      }
    }, ttlMs);
    this.idleTimer.unref();
  }

  /**
   * If ~/.codex/config.toml changed while this app-server is idle, restart it
   * cleanly so new provider/model/feature settings take effect without manual
   * MCP server restart.
   */
  _needsConfigReload() {
    if (!this.isAlive()) return false;
    if (this.activeTurnByThread.size > 0 || this.pending.size > 0) return false;
    return this.configFingerprint !== getConfigFingerprint();
  }

  async ensureStarted() {
    if (this._needsConfigReload()) {
      this.close();
    }
    if (this.isAlive() && this.initPromise) {
      await this.initPromise;
      this.touchActivity();
      return;
    }
    if (this.initPromise) {
      await this.initPromise;
      if (this.isAlive()) {
        this.touchActivity();
        return;
      }
    }
    this.initPromise = this._start();
    try {
      await this.initPromise;
      this.touchActivity();
    } catch (err) {
      this.initPromise = null;
      throw err;
    }
  }

  async _start() {
    this.closed = false;
    this.stderrTail = '';
    this.configFingerprint = getConfigFingerprint();
    const args = ['app-server'];
    if (this.disableNestedMcp) {
      args.push('-c', 'mcp_servers={}');
    }

    if (this.gateway === 'magpie') {
      this.tmpDir = fs.mkdtempSync(
        path.join(os.tmpdir(), 'codex-mcp-appserver-'),
      );
      const catalog = await ensureMagpieCatalogFile(this.tmpDir);
      this.catalogHash = catalog.hash;
      args.push(
        '-c',
        'model_provider="magpie"',
        '-c',
        'model_providers.magpie.name="magpie"',
        '-c',
        `model_providers.magpie.base_url=${tomlString(MAGPIE_BASE_URL)}`,
        '-c',
        'model_providers.magpie.env_key="MAGPIE_API_KEY"',
        '-c',
        'model_providers.magpie.wire_api="responses"',
      );
      if (catalog.path) {
        args.push('-c', `model_catalog_json=${tomlString(catalog.path)}`);
      }
    } else {
      const cfg = parseDefaultCodexConfig();
      const upstreamUrl =
        process.env.CODEX_MCP_UPSTREAM_URL?.trim() || cfg?.base_url || null;
      const disableRelay =
        process.env.CODEX_MCP_DISABLE_ZSTD_RELAY === '1' ||
        process.env.CODEX_MCP_DISABLE_ZSTD_RELAY === 'true';
      if (!disableRelay && cfg?.model_provider && upstreamUrl) {
        const relayBaseUrl = await ensureZstdRelayForBaseUrl(upstreamUrl);
        if (relayBaseUrl) {
          args.push(
            '-c',
            `model_providers.${cfg.model_provider}.base_url=${tomlString(relayBaseUrl)}`,
          );
        }
      }
    }

    const env = buildChildEnv(this.gateway);
    const child = spawn(CODEX_BIN, args, {
      cwd: process.cwd(),
      env,
      detached: true,
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    this.child = child;
    this.rl = readline.createInterface({
      input: child.stdout,
      crlfDelay: Infinity,
    });

    this.rl.on('line', (line) => this._handleLine(line));
    child.stderr.on('data', (chunk) => {
      this.stderrTail = (this.stderrTail + chunk.toString('utf8')).slice(-8192);
    });
    child.on('error', (err) => this._handleExit(-1, err.message));
    child.on('close', (code) => this._handleExit(code ?? -1));

    const initResult = await this.request(
      'initialize',
      {
        clientInfo: {
          name: SERVER_NAME,
          title: 'Codex MCP Server',
          version: SERVER_VERSION,
        },
        capabilities: {
          experimentalApi: false,
          requestAttestation: false,
          optOutNotificationMethods: [
            'item/reasoning/summaryTextDelta',
            'item/reasoning/summaryPartAdded',
            'item/reasoning/textDelta',
            'item/commandExecution/outputDelta',
            'rawResponseItem/completed',
          ],
        },
      },
      20_000,
    );
    this.userAgent = initResult?.userAgent ?? null;
    this.notify('initialized', {});
  }

  _handleExit(code, errMsg) {
    if (this.idleTimer) {
      clearTimeout(this.idleTimer);
      this.idleTimer = null;
    }
    const wasLoaded = loadedThreadsByGateway.get(this.gateway);
    if (wasLoaded) wasLoaded.clear();

    const reason = errMsg
      ? `codex app-server error: ${errMsg}`
      : `codex app-server exited with code ${code}`;

    for (const [, waiter] of this.pending) {
      clearTimeout(waiter.timer);
      waiter.reject(new Error(reason));
    }
    this.pending.clear();

    for (const rec of this.activeTurnByThread.values()) {
      if (rec.status === 'inProgress') {
        rec.status = 'failed';
        rec.completedAt = Date.now();
        rec.durationMs = rec.completedAt - rec.startedAt;
        rec.errors.push(reason);
        finalizeTurnArtifacts(rec);
        rec.resolveDone(rec);
      }
    }
    this.activeTurnByThread.clear();
    this.child = null;
    this.initPromise = null;
    if (this.tmpDir) {
      try {
        fs.rmSync(this.tmpDir, { recursive: true, force: true });
      } catch {
        // ignore
      }
      this.tmpDir = null;
    }
  }

  _handleLine(rawLine) {
    const line = rawLine.trim();
    if (!line || !line.startsWith('{')) return;
    let msg;
    try {
      msg = JSON.parse(line);
    } catch {
      return;
    }
    if (!msg || typeof msg !== 'object') return;

    if (
      msg.id !== undefined &&
      msg.id !== null &&
      msg.method === undefined &&
      this.pending.has(msg.id)
    ) {
      const waiter = this.pending.get(msg.id);
      this.pending.delete(msg.id);
      clearTimeout(waiter.timer);
      if (msg.error) {
        const errText =
          msg.error.message || JSON.stringify(msg.error) || 'RPC error';
        waiter.reject(new Error(errText));
      } else {
        waiter.resolve(msg.result);
      }
      return;
    }

    if (
      msg.id !== undefined &&
      msg.id !== null &&
      typeof msg.method === 'string'
    ) {
      this._sendRaw({
        id: msg.id,
        error: {
          code: -32601,
          message: `Non-interactive MCP bridge does not handle server request: ${msg.method}`,
        },
      });
      return;
    }

    if (typeof msg.method === 'string') {
      this._handleNotification(msg.method, msg.params || {});
    }
  }

  _resolveTurn(threadId, turnId) {
    if (threadId && turnId) {
      const exact = this.turnsByKey.get(`${threadId}:${turnId}`);
      if (exact) return exact;
    }
    if (threadId) {
      return (
        this.activeTurnByThread.get(threadId) ||
        latestTurnByThread.get(threadId) ||
        null
      );
    }
    return null;
  }

  _handleNotification(method, params) {
    const threadId = params.threadId || null;
    const turnId = params.turnId || params.turn?.id || null;
    const rec = this._resolveTurn(threadId, turnId);
    if (!rec) return;
    this.touchActivity();

    switch (method) {
      case 'item/agentMessage/delta': {
        if (
          typeof params.delta === 'string' &&
          rec.deltaBuffer.length < MAX_OUTPUT_CHARS * 2
        ) {
          rec.deltaBuffer += params.delta;
        }
        break;
      }
      case 'item/started': {
        const item = params.item;
        if (item?.type === 'commandExecution' && item.command) {
          pushRecentEvent(
            rec,
            `cmd start: ${String(item.command).slice(0, 120)}`,
          );
        }
        break;
      }
      case 'item/completed': {
        const item = params.item;
        if (!item) break;
        if (
          item.type === 'agentMessage' &&
          typeof item.text === 'string' &&
          item.text.trim()
        ) {
          rec.lastAgentMessage = item.text.trim();
        } else if (
          item.type === 'exitedReviewMode' &&
          typeof item.review === 'string' &&
          item.review.trim()
        ) {
          rec.reviewText = item.review.trim();
          pushRecentEvent(rec, 'review completed');
        } else if (item.type === 'commandExecution') {
          const entry = {
            command: String(item.command || '').slice(0, 200),
            exit_code: item.exitCode ?? item.exit_code ?? null,
            status: item.status ?? null,
          };
          if (rec.commands.length < MAX_EVENTS_SUMMARY) {
            rec.commands.push(entry);
          }
          pushRecentEvent(
            rec,
            `cmd done (${entry.exit_code ?? entry.status}): ${entry.command.slice(0, 100)}`,
          );
        } else if (item.type === 'fileChange' && Array.isArray(item.changes)) {
          for (const ch of item.changes) {
            const fc = {
              path: String(ch.path || ''),
              kind: String(ch.kind || ''),
            };
            if (rec.fileChanges.length < MAX_EVENTS_SUMMARY) {
              rec.fileChanges.push(fc);
            }
            pushRecentEvent(rec, `file ${fc.kind}: ${fc.path}`);
          }
        } else if (item.type === 'contextCompaction') {
          rec.compactedCount += 1;
          pushRecentEvent(rec, 'remote context compaction completed');
        }
        break;
      }
      case 'thread/compacted': {
        rec.compactedCount += 1;
        pushRecentEvent(rec, 'thread compacted');
        break;
      }
      case 'thread/tokenUsage/updated': {
        if (params.tokenUsage) {
          rec.usage = params.tokenUsage;
        }
        break;
      }
      case 'error': {
        const msg =
          params.error?.message ||
          (typeof params.message === 'string' ? params.message : null);
        if (msg) {
          if (params.willRetry) {
            pushRecentEvent(rec, `retrying: ${msg.slice(0, 140)}`);
          } else {
            rec.errors.push(msg);
          }
        }
        break;
      }
      case 'turn/completed': {
        const turn = params.turn || {};
        rec.status = turn.status || 'completed';
        rec.completedAt = Date.now();
        rec.durationMs = turn.durationMs ?? rec.completedAt - rec.startedAt;
        if (turn.error?.message) {
          rec.errors.push(String(turn.error.message));
        }
        if (Array.isArray(turn.items)) {
          for (const item of turn.items) {
            if (
              item?.type === 'agentMessage' &&
              typeof item.text === 'string' &&
              item.text.trim()
            ) {
              rec.lastAgentMessage = item.text.trim();
            } else if (
              item?.type === 'exitedReviewMode' &&
              typeof item.review === 'string' &&
              item.review.trim()
            ) {
              rec.reviewText = item.review.trim();
            }
          }
        }
        if (this.activeTurnByThread.get(rec.threadId) === rec) {
          this.activeTurnByThread.delete(rec.threadId);
        }
        finalizeTurnArtifacts(rec);
        rec.resolveDone(rec);
        break;
      }
      default:
        break;
    }
  }

  _sendRaw(obj) {
    if (!this.child || !this.child.stdin.writable) {
      throw new Error('codex app-server stdin is not writable');
    }
    this.child.stdin.write(`${JSON.stringify(obj)}\n`);
  }

  notify(method, params) {
    this._sendRaw({ method, params });
  }

  request(method, params, timeoutMs = 30_000) {
    this.touchActivity();
    return new Promise((resolve, reject) => {
      const id = this.nextId++;
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`codex app-server RPC timeout for ${method}`));
      }, timeoutMs);
      timer.unref();
      this.pending.set(id, { resolve, reject, timer });
      try {
        this._sendRaw({ id, method, params });
      } catch (err) {
        clearTimeout(timer);
        this.pending.delete(id);
        reject(err);
      }
    });
  }

  registerTurn(rec) {
    this.turnsByKey.set(`${rec.threadId}:${rec.turnId}`, rec);
    this.activeTurnByThread.set(rec.threadId, rec);
    latestTurnByThread.set(rec.threadId, rec);
    gatewayByThread.set(rec.threadId, this.gateway);
    pruneTrackedTurns();
    this.touchActivity();
  }

  close() {
    this.closed = true;
    if (this.idleTimer) {
      clearTimeout(this.idleTimer);
      this.idleTimer = null;
    }
    if (this.child) {
      killProcessGroup(this.child, 'SIGTERM');
      this.child = null;
    }
    if (this.tmpDir) {
      try {
        fs.rmSync(this.tmpDir, { recursive: true, force: true });
      } catch {
        // ignore
      }
      this.tmpDir = null;
    }
  }
}

export async function getAppServerClient(
  gateway,
  { disableNestedMcp = false } = {},
) {
  const key = `${gateway}:${disableNestedMcp ? 'nomcp' : 'default'}`;
  let client = appServerClients.get(key);
  if (!client) {
    client = new CodexAppServerClient(gateway, { disableNestedMcp });
    appServerClients.set(key, client);
  }
  await client.ensureStarted();
  return client;
}

export function closeAllAppServers() {
  for (const client of appServerClients.values()) {
    client.close();
  }
  appServerClients.clear();
}
