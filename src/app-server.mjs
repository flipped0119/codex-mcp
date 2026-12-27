/**
 * Persistent warm `codex app-server` JSON-RPC 2.0 client.
 *
 * Key properties:
 * - Single long-lived `codex app-server` per gateway (+ nested-MCP mode) serves
 *   arbitrary project working directories (`cwd`) dynamically via `thread/start`
 *   & `thread/resume`.
 * - Idle TTL auto-reclaim (`CODEX_MCP_IDLE_TTL_SEC`, default 30m, 0 disables)
 *   releases memory when no turns are running.
 * - Detects `~/.codex/config.toml` or Magpie catalog changes when idle and
 *   transparently restarts on the next request without dropping active turns or
 *   racing against an exiting previous child.
 */
import { execFile, spawn } from 'node:child_process';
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
  truncateText,
} from './config.mjs';
import {
  appendDiskEvent,
  deliverWebhookCallback,
  hasPendingWrite,
  statePathsForSession,
  writeDiskLatest,
  writeDiskLatestSync,
} from './persistence.mjs';
import { ensureZstdRelayForBaseUrl } from './zstd-relay.mjs';

const MAX_LOADED_THREADS = 200;
const EARLY_NOTIF_TTL_MS = 10_000;
const MAX_EARLY_NOTIF_KEYS = 50;
const MAX_EARLY_NOTIFS_PER_KEY = 200;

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

export function getClientKey(gateway, disableNestedMcp = false) {
  return `${gateway}:${disableNestedMcp ? 'nomcp' : 'default'}`;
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

export function markThreadLoaded(clientKey, threadId) {
  let set = loadedThreadsByGateway.get(clientKey);
  if (!set) {
    set = new Set();
    loadedThreadsByGateway.set(clientKey, set);
  }
  if (set.has(threadId)) {
    set.delete(threadId);
  }
  set.add(threadId);
  while (set.size > MAX_LOADED_THREADS) {
    const oldest = set.values().next().value;
    set.delete(oldest);
  }
}

export function isThreadLoaded(clientKey, threadId) {
  return loadedThreadsByGateway.get(clientKey)?.has(threadId) === true;
}

export function countActiveTurns() {
  let count = 0;
  for (const rec of latestTurnByThread.values()) {
    if (rec.status === 'inProgress') count += 1;
  }
  return count;
}

export function pushUniqueError(rec, msg) {
  const text = typeof msg === 'string' ? msg.trim() : String(msg ?? '').trim();
  if (!text) return;
  if (!rec.errors.includes(text)) {
    rec.errors.push(text);
  }
}

export function normalizeFileChangeKind(kind) {
  if (typeof kind === 'string') return kind.trim() || 'modified';
  if (kind && typeof kind === 'object') {
    const picked = kind.type || kind.kind || kind.action;
    if (typeof picked === 'string' && picked.trim()) return picked.trim();
  }
  return 'modified';
}

function upsertFileChange(rec, rawPath, rawKind) {
  const filePath = String(rawPath || '').trim();
  if (!filePath) return null;
  const kind = normalizeFileChangeKind(rawKind);
  const existing = rec.fileChanges.find((fc) => fc.path === filePath);
  if (existing) {
    existing.kind = kind;
  } else if (rec.fileChanges.length < MAX_EVENTS_SUMMARY) {
    rec.fileChanges.push({ path: filePath, kind });
  }
  return { path: filePath, kind };
}

function execGitWithGuard(args, cwd, timeoutMs = 1500) {
  return new Promise((resolve, reject) => {
    let settled = false;
    let child = null;
    const guard = setTimeout(() => {
      if (settled) return;
      settled = true;
      try {
        child?.kill('SIGKILL');
      } catch {
        // ignore
      }
      reject(new Error('git command timed out'));
    }, timeoutMs + 500);
    guard.unref?.();

    child = execFile(
      'git',
      args,
      {
        cwd,
        timeout: timeoutMs,
        killSignal: 'SIGKILL',
        maxBuffer: 512 * 1024,
        env: { ...process.env, GIT_OPTIONAL_LOCKS: '0' },
      },
      (err, stdout) => {
        if (settled) return;
        settled = true;
        clearTimeout(guard);
        if (err) reject(err);
        else resolve({ stdout });
      },
    );
  });
}

export async function collectGitSummary(cwd) {
  if (!cwd) return null;
  let outerTimer = null;
  try {
    const res = await Promise.race([
      Promise.all([
        execGitWithGuard(['status', '--porcelain'], cwd, 1500),
        execGitWithGuard(['diff', '--shortstat'], cwd, 1500).catch(() => ({
          stdout: '',
        })),
      ]),
      new Promise((_, reject) => {
        outerTimer = setTimeout(
          () => reject(new Error('collectGitSummary timeout')),
          2000,
        );
        outerTimer.unref?.();
      }),
    ]);
    const [statusRes, diffRes] = res;
    const lines = String(statusRes.stdout || '')
      .split(/\r?\n/)
      .filter((l) => l.length >= 4);
    const changed = [];
    const untracked = [];
    for (const line of lines) {
      const code = line.slice(0, 2);
      const filePath = line.slice(3).trim();
      if (!filePath) continue;
      if (code === '??') {
        untracked.push(filePath);
      } else {
        changed.push(filePath);
      }
    }
    const diffStat = String(diffRes.stdout || '').trim() || null;
    return {
      changed_files: changed.slice(0, 50),
      untracked_files: untracked.slice(0, 50),
      total_changed: changed.length + untracked.length,
      diff_stat: diffStat,
    };
  } catch {
    return null;
  } finally {
    if (outerTimer) clearTimeout(outerTimer);
  }
}

export function recentEventSummary(rec, limit = 5, sinceCursor = null) {
  const secrets = collectSecretsToRedact();
  const hasCursor =
    typeof sinceCursor === 'number' &&
    Number.isInteger(sinceCursor) &&
    sinceCursor >= 0;
  const source = hasCursor
    ? rec.recentEvents.filter((ev) => ev.seq > sinceCursor)
    : rec.recentEvents;
  return source.slice(-limit).map(({ seq, at, event }) => ({
    seq,
    at,
    event: redactText(event, secrets),
  }));
}

export function buildTurnPayloadObject(
  rec,
  {
    isBackgroundStart = false,
    timedOut = false,
    detachedOnTimeout = false,
    pollCancelled = false,
    verbose = false,
    sinceCursor = null,
  } = {},
) {
  const secrets = collectSecretsToRedact();
  const answer =
    rec.reviewText || rec.lastAgentMessage || rec.deltaBuffer.trim() || '';
  const ok =
    isBackgroundStart || detachedOnTimeout
      ? true
      : !timedOut && rec.status === 'completed' && rec.errors.length === 0;
  const elapsedMs = rec.durationMs ?? Date.now() - rec.startedAt;
  const isInProgress = rec.status === 'inProgress';
  const hasSinceCursor =
    typeof sinceCursor === 'number' &&
    Number.isInteger(sinceCursor) &&
    sinceCursor >= 0;

  const redactedCommands = () =>
    rec.commands.map((c) => ({
      ...c,
      command: redactText(c.command, secrets),
    }));

  const redactedFileChanges = () =>
    rec.fileChanges.map((fc) => ({
      ...fc,
      path: redactText(fc.path, secrets),
    }));

  const redactedGitSummary = () => ({
    ...rec.gitSummary,
    changed_files: Array.isArray(rec.gitSummary.changed_files)
      ? rec.gitSummary.changed_files.map((f) => redactText(f, secrets))
      : [],
    untracked_files: Array.isArray(rec.gitSummary.untracked_files)
      ? rec.gitSummary.untracked_files.map((f) => redactText(f, secrets))
      : [],
    diff_stat: rec.gitSummary.diff_stat
      ? redactText(rec.gitSummary.diff_stat, secrets)
      : null,
  });

  const buildCommandsSummary = () => ({
    total: rec.totalCommandCount,
    failed: rec.failedCommandCount,
    failed_commands: rec.failedCommands.slice(-5).map((c) => ({
      ...c,
      command: redactText(c.command, secrets),
    })),
  });

  const payload = {
    ok,
    backend: 'codex-app-server',
    gateway: rec.gateway,
    tool: rec.tool,
    status: timedOut ? 'timed_out' : rec.status,
    session_id: rec.threadId,
    turn_id: rec.turnId,
    owner_pid: rec.ownerPid,
    ...(rec.appServerPid ? { app_server_pid: rec.appServerPid } : {}),
    ...(rec.sandbox ? { sandbox: rec.sandbox } : {}),
    started_at: rec.createdAt,
    ...(rec.taskId ? { task_id: rec.taskId } : {}),
    ...(rec.model ? { model: rec.model } : {}),
    ...(rec.reasoningEffort ? { reasoning_effort: rec.reasoningEffort } : {}),
    cwd: rec.cwd,
    duration_ms: elapsedMs,
    ...(timedOut ? { timed_out: true } : {}),
    ...(detachedOnTimeout
      ? {
          detached_on_timeout: true,
          hint: 'Turn exceeded synchronous wait and continues running in background; call codex_control(action="poll", session_id=...) to continue waiting.',
        }
      : {}),
    ...(pollCancelled ? { poll_cancelled: true } : {}),
    ...(rec.compactedCount > 0 ? { compacted_count: rec.compactedCount } : {}),
    ...(rec.usage ? { usage: rec.usage } : {}),
  };

  if (isInProgress && !verbose) {
    payload.commands_count = rec.commands.length;
    payload.commands_total = rec.totalCommandCount;
    payload.commands_failed = rec.failedCommandCount;
    if (rec.lastCommand) {
      payload.last_command = redactText(rec.lastCommand, secrets);
    }
    payload.file_changes_count = rec.fileChanges.length;
    payload.events_cursor = rec.totalEventCount;
    if (hasSinceCursor) {
      payload.recent_events = recentEventSummary(rec, 10, sinceCursor);
    } else if (rec.recentEvents.length > 0) {
      payload.recent_events = recentEventSummary(rec, 5);
    }
  } else if (!isInProgress && !verbose) {
    if (rec.fileChanges.length > 0) {
      payload.file_changes = redactedFileChanges();
    }
    if (rec.totalCommandCount > 0) {
      payload.commands_summary = buildCommandsSummary();
    }
    if (rec.gitSummary) {
      payload.git_summary = redactedGitSummary();
    }
  } else {
    // verbose === true (or disk persistence)
    if (rec.fileChanges.length > 0) {
      payload.file_changes = redactedFileChanges();
    }
    if (rec.commands.length > 0) {
      payload.commands = redactedCommands();
    }
    if (rec.totalCommandCount > 0) {
      payload.commands_summary = buildCommandsSummary();
    }
    if (rec.gitSummary) {
      payload.git_summary = redactedGitSummary();
    }
    if (isInProgress) {
      payload.events_cursor = rec.totalEventCount;
      if (hasSinceCursor) {
        payload.recent_events = recentEventSummary(rec, 10, sinceCursor);
      } else if (rec.recentEvents.length > 0) {
        payload.recent_events = recentEventSummary(rec, 10);
      }
    }
  }

  if (rec.eventFile) payload.event_file = rec.eventFile;
  if (rec.resultFile) payload.result_file = rec.resultFile;
  if (rec.webhookDelivery) {
    payload.webhook_delivery =
      typeof rec.webhookDelivery.error === 'string'
        ? {
            ...rec.webhookDelivery,
            error: redactText(rec.webhookDelivery.error, secrets),
          }
        : rec.webhookDelivery;
  }
  if (rec.errors.length > 0) {
    payload.errors = rec.errors.map((e) => redactText(e, secrets));
  }
  if (answer) {
    payload.answer = truncateText(
      redactText(answer, secrets),
      MAX_OUTPUT_CHARS,
    );
  }
  return payload;
}

export function createTurnRecord({
  threadId,
  turnId,
  gateway,
  tool = 'exec',
  sandbox = null,
  disableNestedMcp = false,
  appServerPid = null,
  model,
  reasoningEffort,
  cwd,
  progressToken,
  emitProgress = null,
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
    tool,
    sandbox,
    disableNestedMcp: Boolean(disableNestedMcp),
    ownerPid: process.pid,
    appServerPid: appServerPid ?? null,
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
    totalCommandCount: 0,
    failedCommandCount: 0,
    failedCommands: [],
    lastCommand: null,
    fileChanges: [],
    gitSummary: null,
    recentEvents: [],
    totalEventCount: 0,
    usage: null,
    compactedCount: 0,
    errors: [],
    progressToken: progressToken ?? null,
    progressSeq: 0,
    emitProgress: typeof emitProgress === 'function' ? emitProgress : null,
    webhookUrl: webhookUrl || null,
    webhookDelivery: null,
    eventFile: paths?.ndjson ?? null,
    resultFile: paths?.latest ?? null,
    taskId: null,
    onTaskUpdated: onTaskUpdated || null,
    finalizing: false,
    finalized: false,
    pendingCompletion: null,
    diskLatestFlushed: false,
    donePromise,
    resolveDone,
  };
  void appendDiskEvent(threadId, {
    type: 'turn_started',
    turn_id: turnId,
    tool,
    gateway,
    sandbox,
    owner_pid: rec.ownerPid,
    app_server_pid: rec.appServerPid,
    model,
    reasoning_effort: reasoningEffort,
    cwd,
  });
  void writeDiskLatest(
    threadId,
    buildTurnPayloadObject(rec, { isBackgroundStart: true, verbose: true }),
  );
  return rec;
}

export function pushRecentEvent(rec, text) {
  if (!text) return;
  const nowIso = new Date().toISOString();
  rec.lastUpdatedAt = nowIso;
  rec.onTaskUpdated?.(rec, nowIso);
  rec.totalEventCount += 1;
  rec.recentEvents.push({ seq: rec.totalEventCount, at: nowIso, event: text });
  if (rec.recentEvents.length > MAX_RECENT_EVENTS) {
    rec.recentEvents.shift();
  }
  void appendDiskEvent(rec.threadId, {
    type: 'event',
    seq: rec.totalEventCount,
    turn_id: rec.turnId,
    event: text,
  });
  const emitter = rec.emitProgress || progressEmitter;
  if (
    emitter &&
    rec.progressToken !== null &&
    rec.progressToken !== undefined
  ) {
    rec.progressSeq += 1;
    try {
      emitter(
        rec.progressToken,
        rec.progressSeq,
        redactText(text).slice(0, 300),
      );
    } catch {
      // ignore closed client during progress emission
    }
  }
}

function releaseCompletedTurnBuffers(rec) {
  if (!rec.reviewText && !rec.lastAgentMessage && rec.deltaBuffer) {
    rec.lastAgentMessage = rec.deltaBuffer.trim();
  }
  rec.deltaBuffer = '';
  rec.emitProgress = null;
  rec.progressToken = null;
}

export function finalizeTurnArtifacts(rec) {
  rec.finalizing = false;
  rec.finalized = true;
  rec.pendingCompletion = null;
  releaseCompletedTurnBuffers(rec);
  rec.lastUpdatedAt = new Date().toISOString();
  rec.onTaskUpdated?.(rec, rec.lastUpdatedAt);
  const diskPayload = buildTurnPayloadObject(rec, { verbose: true });
  void appendDiskEvent(rec.threadId, {
    type: 'turn_completed',
    turn_id: rec.turnId,
    status: rec.status,
    duration_ms: rec.durationMs,
    ok: diskPayload.ok,
  });
  rec.diskLatestFlushed = false;
  void writeDiskLatest(rec.threadId, diskPayload).then(() => {
    rec.diskLatestFlushed = true;
  });
  if (rec.webhookUrl) {
    const webhookPayload = buildTurnPayloadObject(rec);
    void deliverWebhookCallback(rec, webhookPayload).then(() => {
      rec.diskLatestFlushed = false;
      void writeDiskLatest(
        rec.threadId,
        buildTurnPayloadObject(rec, { verbose: true }),
      ).then(() => {
        rec.diskLatestFlushed = true;
      });
    });
  }
}

/**
 * Synchronously finalize active/finalizing turns and flush any pending
 * `.latest.json` snapshots to disk before process exit.
 */
export function finalizeActiveTurnsSync(reason = 'mcp_server_shutdown') {
  const now = Date.now();
  const nowIso = new Date(now).toISOString();
  for (const rec of latestTurnByThread.values()) {
    if (rec.status === 'inProgress') {
      if (rec.pendingCompletion) {
        rec.status = rec.pendingCompletion.status;
        rec.completedAt = rec.pendingCompletion.completedAt;
        rec.durationMs = rec.pendingCompletion.durationMs;
      } else {
        rec.status = 'interrupted';
        rec.completedAt = now;
        rec.durationMs = Math.max(0, now - rec.startedAt);
        pushUniqueError(rec, reason);
      }
      rec.finalizing = false;
      rec.finalized = true;
      rec.pendingCompletion = null;
      rec.lastUpdatedAt = nowIso;
      releaseCompletedTurnBuffers(rec);
      rec.onTaskUpdated?.(rec, nowIso);
      writeDiskLatestSync(
        rec.threadId,
        buildTurnPayloadObject(rec, { verbose: true }),
      );
      rec.diskLatestFlushed = true;
      rec.resolveDone(rec);
    } else if (!rec.diskLatestFlushed || hasPendingWrite(rec.threadId)) {
      releaseCompletedTurnBuffers(rec);
      writeDiskLatestSync(
        rec.threadId,
        buildTurnPayloadObject(rec, { verbose: true }),
      );
      rec.diskLatestFlushed = true;
    }
  }
}

function pruneTrackedTurns() {
  if (latestTurnByThread.size <= MAX_TRACKED_TURNS) return;
  for (const [tid, rec] of latestTurnByThread) {
    if (rec.status !== 'inProgress') {
      latestTurnByThread.delete(tid);
      gatewayByThread.delete(tid);
      if (latestTurnByThread.size <= MAX_TRACKED_TURNS) break;
    }
  }
}

export class CodexAppServerClient {
  constructor(
    gateway,
    { disableNestedMcp = false, initTimeoutMs = 20_000 } = {},
  ) {
    this.gateway = gateway;
    this.disableNestedMcp = disableNestedMcp;
    this.initTimeoutMs = initTimeoutMs;
    this.clientKey = getClientKey(gateway, disableNestedMcp);
    this.child = null;
    this.rl = null;
    this.nextId = 1;
    this.pending = new Map();
    this.turnsByKey = new Map();
    this.activeTurnByThread = new Map();
    this.earlyNotificationsByKey = new Map();
    this.stderrTail = '';
    this.tmpDir = null;
    this.initPromise = null;
    this.startEpoch = 0;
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
    while (true) {
      const existing = this.initPromise;
      if (existing) {
        await existing;
        if (this.isAlive()) {
          this.touchActivity();
          return;
        }
        if (this.initPromise && this.initPromise !== existing) {
          continue;
        }
      }
      if (this.isAlive()) {
        this.touchActivity();
        return;
      }
      const startPromise = this._start();
      this.initPromise = startPromise;
      try {
        await startPromise;
        if (this.isAlive()) {
          this.touchActivity();
          return;
        }
        if (this.initPromise === startPromise) {
          this.initPromise = null;
        }
        throw new Error('codex app-server exited during startup');
      } catch (err) {
        if (this.initPromise === startPromise) {
          this.initPromise = null;
        }
        throw err;
      }
    }
  }

  async _start() {
    const epoch = ++this.startEpoch;
    this.closed = false;
    this.stderrTail = '';
    this.configFingerprint = getConfigFingerprint();
    const args = ['app-server'];
    if (this.disableNestedMcp) {
      args.push('-c', 'mcp_servers={}');
    }

    let tmpDir = null;
    let child = null;
    let rl = null;

    const cleanupLocal = () => {
      if (rl) {
        rl.removeAllListeners();
        try {
          rl.close();
        } catch {
          // ignore
        }
        if (this.rl === rl) this.rl = null;
        rl = null;
      }
      if (child) {
        child.removeAllListeners();
        child.stdin?.removeAllListeners();
        child.stdin?.on('error', () => {});
        child.stdout?.removeAllListeners();
        child.stderr?.removeAllListeners();
        child.on('error', () => {});
        killProcessGroup(child, 'SIGTERM');
        if (this.child === child) this.child = null;
        child = null;
      }
      if (tmpDir) {
        try {
          fs.rmSync(tmpDir, { recursive: true, force: true });
        } catch {
          // ignore
        }
        if (this.tmpDir === tmpDir) this.tmpDir = null;
        tmpDir = null;
      }
    };

    const assertNotSuperseded = () => {
      if (this.closed || this.startEpoch !== epoch) {
        throw new Error('codex app-server closed during startup');
      }
    };

    try {
      if (this.gateway === 'magpie') {
        tmpDir = fs.mkdtempSync(
          path.join(os.tmpdir(), 'codex-mcp-appserver-'),
        );
        this.tmpDir = tmpDir;
        const catalog = await ensureMagpieCatalogFile(tmpDir);
        assertNotSuperseded();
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
          assertNotSuperseded();
          if (relayBaseUrl) {
            args.push(
              '-c',
              `model_providers.${cfg.model_provider}.base_url=${tomlString(relayBaseUrl)}`,
            );
          }
        }
      }

      const env = buildChildEnv(this.gateway);
      assertNotSuperseded();
      child = spawn(CODEX_BIN, args, {
        cwd: process.cwd(),
        env,
        detached: true,
        stdio: ['pipe', 'pipe', 'pipe'],
      });
      child.stdin.on('error', () => {});
      this.child = child;
      rl = readline.createInterface({
        input: child.stdout,
        crlfDelay: Infinity,
      });
      this.rl = rl;

      rl.on('line', (line) => {
        if (this.child === child) this._handleLine(line);
      });
      rl.on('error', () => {});
      child.stderr.on('data', (chunk) => {
        if (this.child === child) {
          this.stderrTail = (this.stderrTail + chunk.toString('utf8')).slice(
            -8192,
          );
        }
      });
      child.on('error', (err) =>
        this._handleExit(child, -1, err.message, tmpDir),
      );
      child.on('close', (code) =>
        this._handleExit(child, code ?? -1, null, tmpDir),
      );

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
        this.initTimeoutMs,
      );
      assertNotSuperseded();
      this.userAgent = initResult?.userAgent ?? null;
      this.notify('initialized', {});
    } catch (err) {
      cleanupLocal();
      throw err;
    }
  }

  _handleExit(exitingChild, code, errMsg, exitingTmpDir = null) {
    // Ignore stale exit events from a previously closed/replaced child process.
    if (this.child !== exitingChild) {
      if (exitingTmpDir && exitingTmpDir !== this.tmpDir) {
        try {
          fs.rmSync(exitingTmpDir, { recursive: true, force: true });
        } catch {
          // ignore
        }
      }
      return;
    }

    if (this.idleTimer) {
      clearTimeout(this.idleTimer);
      this.idleTimer = null;
    }
    const wasLoaded = loadedThreadsByGateway.get(this.clientKey);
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
        if (rec.pendingCompletion) {
          rec.status = rec.pendingCompletion.status;
          rec.completedAt = rec.pendingCompletion.completedAt;
          rec.durationMs = rec.pendingCompletion.durationMs;
        } else {
          rec.status = 'failed';
          rec.completedAt = Date.now();
          rec.durationMs = rec.completedAt - rec.startedAt;
          pushUniqueError(rec, reason);
        }
        finalizeTurnArtifacts(rec);
        rec.resolveDone(rec);
      }
    }
    this.activeTurnByThread.clear();
    this.turnsByKey.clear();
    this.earlyNotificationsByKey.clear();
    if (this.rl) {
      try {
        this.rl.close();
      } catch {
        // ignore
      }
      this.rl = null;
    }
    this.child = null;
    this.initPromise = null;
    const dirToRemove = exitingTmpDir || this.tmpDir;
    if (dirToRemove) {
      try {
        fs.rmSync(dirToRemove, { recursive: true, force: true });
      } catch {
        // ignore
      }
      if (this.tmpDir === dirToRemove) {
        this.tmpDir = null;
      }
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
        if (typeof waiter.onResponse === 'function') {
          try {
            waiter.onResponse(msg.result);
          } catch (err) {
            waiter.reject(err);
            return;
          }
        }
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
      return this.turnsByKey.get(`${threadId}:${turnId}`) || null;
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

  _bufferEarlyNotification(threadId, turnId, method, params) {
    const now = Date.now();
    for (const [k, entry] of this.earlyNotificationsByKey) {
      if (now - entry.createdAt > EARLY_NOTIF_TTL_MS) {
        this.earlyNotificationsByKey.delete(k);
      }
    }
    const key = `${threadId}:${turnId}`;
    let entry = this.earlyNotificationsByKey.get(key);
    if (!entry) {
      while (this.earlyNotificationsByKey.size >= MAX_EARLY_NOTIF_KEYS) {
        const oldest = this.earlyNotificationsByKey.keys().next().value;
        this.earlyNotificationsByKey.delete(oldest);
      }
      entry = { createdAt: now, events: [] };
      this.earlyNotificationsByKey.set(key, entry);
    }
    if (entry.events.length < MAX_EARLY_NOTIFS_PER_KEY) {
      entry.events.push({ method, params });
    }
  }

  _pruneTurnsByKey() {
    if (this.turnsByKey.size <= MAX_TRACKED_TURNS) return;
    for (const [k, rec] of this.turnsByKey) {
      if (rec.status !== 'inProgress') {
        this.turnsByKey.delete(k);
        if (this.turnsByKey.size <= MAX_TRACKED_TURNS) break;
      }
    }
  }

  _handleNotification(method, params) {
    const threadId = params.threadId || null;
    const turnId = params.turnId || params.turn?.id || null;
    const rec = this._resolveTurn(threadId, turnId);
    if (!rec) {
      if (threadId && turnId) {
        this._bufferEarlyNotification(threadId, turnId, method, params);
      }
      return;
    }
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
          const cmdPreview = String(item.command).slice(0, 120);
          rec.lastCommand = cmdPreview;
          pushRecentEvent(rec, `cmd start: ${cmdPreview}`);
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
          const exitCode = item.exitCode ?? item.exit_code ?? null;
          const entry = {
            command: String(item.command || '').slice(0, 200),
            exit_code: exitCode,
            status: item.status ?? null,
          };
          rec.totalCommandCount += 1;
          rec.lastCommand = entry.command.slice(0, 120);
          const failed =
            (typeof exitCode === 'number' && exitCode !== 0) ||
            entry.status === 'failed';
          if (failed) {
            rec.failedCommandCount += 1;
            if (rec.failedCommands.length >= 20) {
              rec.failedCommands.shift();
            }
            rec.failedCommands.push(entry);
          }
          if (rec.commands.length < MAX_EVENTS_SUMMARY) {
            rec.commands.push(entry);
          }
          pushRecentEvent(
            rec,
            `cmd done (${entry.exit_code ?? entry.status}): ${entry.command.slice(0, 100)}`,
          );
        } else if (item.type === 'fileChange' && Array.isArray(item.changes)) {
          for (const ch of item.changes) {
            const fc = upsertFileChange(rec, ch?.path, ch?.kind);
            if (fc) {
              pushRecentEvent(rec, `file ${fc.kind}: ${fc.path}`);
            }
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
            pushUniqueError(rec, msg);
          }
        }
        break;
      }
      case 'turn/completed': {
        if (rec.finalizing || rec.finalized || rec.status !== 'inProgress') {
          break;
        }
        const turn = params.turn || {};
        const completedStatus = turn.status || 'completed';
        const completedAt = Date.now();
        const durationMs = turn.durationMs ?? completedAt - rec.startedAt;
        if (turn.error?.message) {
          pushUniqueError(rec, String(turn.error.message));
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
        const completeTurn = () => {
          if (rec.finalized) return;
          rec.status = completedStatus;
          rec.completedAt = completedAt;
          rec.durationMs = durationMs;
          if (this.activeTurnByThread.get(rec.threadId) === rec) {
            this.activeTurnByThread.delete(rec.threadId);
          }
          finalizeTurnArtifacts(rec);
          this._pruneTurnsByKey();
          rec.resolveDone(rec);
        };
        if (rec.tool !== 'review' && rec.cwd) {
          rec.finalizing = true;
          rec.pendingCompletion = {
            status: completedStatus,
            completedAt,
            durationMs,
          };
          void collectGitSummary(rec.cwd)
            .then((summary) => {
              if (summary && !rec.finalized) rec.gitSummary = summary;
            })
            .catch(() => {})
            .finally(() => {
              completeTurn();
            });
        } else {
          completeTurn();
        }
        break;
      }
      default:
        break;
    }
  }

  _sendRaw(obj, onWriteError = null) {
    if (!this.child || !this.child.stdin.writable) {
      throw new Error('codex app-server stdin is not writable');
    }
    this.child.stdin.write(`${JSON.stringify(obj)}\n`, (err) => {
      if (err && typeof onWriteError === 'function') {
        onWriteError(err);
      }
    });
  }

  notify(method, params) {
    this._sendRaw({ method, params });
  }

  request(method, params, timeoutMs = 30_000, { onResponse } = {}) {
    this.touchActivity();
    return new Promise((resolve, reject) => {
      const id = this.nextId++;
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`codex app-server RPC timeout for ${method}`));
      }, timeoutMs);
      timer.unref();
      this.pending.set(id, { resolve, reject, timer, onResponse });
      try {
        this._sendRaw({ id, method, params }, (err) => {
          if (this.pending.has(id)) {
            clearTimeout(timer);
            this.pending.delete(id);
            reject(err);
          }
        });
      } catch (err) {
        clearTimeout(timer);
        this.pending.delete(id);
        reject(err);
      }
    });
  }

  registerTurn(rec) {
    const key = `${rec.threadId}:${rec.turnId}`;
    this.turnsByKey.set(key, rec);
    this.activeTurnByThread.set(rec.threadId, rec);
    latestTurnByThread.set(rec.threadId, rec);
    gatewayByThread.set(rec.threadId, this.gateway);
    pruneTrackedTurns();
    this._pruneTurnsByKey();
    this.touchActivity();

    const buffered = this.earlyNotificationsByKey.get(key);
    if (buffered) {
      this.earlyNotificationsByKey.delete(key);
      for (const ev of buffered.events) {
        this._handleNotification(ev.method, ev.params);
      }
    }
  }

  close() {
    this.closed = true;
    this.startEpoch += 1;
    if (this.idleTimer) {
      clearTimeout(this.idleTimer);
      this.idleTimer = null;
    }
    const oldChild = this.child;
    const oldRl = this.rl;
    const oldTmpDir = this.tmpDir;
    this.child = null;
    this.rl = null;
    this.initPromise = null;
    this.tmpDir = null;

    const wasLoaded = loadedThreadsByGateway.get(this.clientKey);
    if (wasLoaded) wasLoaded.clear();

    for (const [, waiter] of this.pending) {
      clearTimeout(waiter.timer);
      waiter.reject(new Error('codex app-server closed'));
    }
    this.pending.clear();
    this.activeTurnByThread.clear();
    this.turnsByKey.clear();
    this.earlyNotificationsByKey.clear();

    if (oldRl) {
      oldRl.removeAllListeners();
      try {
        oldRl.close();
      } catch {
        // ignore
      }
    }
    if (oldChild) {
      oldChild.removeAllListeners();
      oldChild.stdin?.removeAllListeners();
      oldChild.stdin?.on('error', () => {});
      oldChild.stdout?.removeAllListeners();
      oldChild.stderr?.removeAllListeners();
      oldChild.on('error', () => {});
      killProcessGroup(oldChild, 'SIGTERM');
    }
    if (oldTmpDir) {
      try {
        fs.rmSync(oldTmpDir, { recursive: true, force: true });
      } catch {
        // ignore
      }
    }
  }
}

export async function getAppServerClient(
  gateway,
  { disableNestedMcp = false } = {},
) {
  const key = getClientKey(gateway, disableNestedMcp);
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
