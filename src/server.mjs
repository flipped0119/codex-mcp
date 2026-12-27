/**
 * codex-mcp v2.3: Zero-dependency MCP stdio server & shared local daemon backed
 * by persistent native OpenAI `codex app-server` (JSON-RPC 2.0 over stdio://).
 *
 * Capabilities:
 * - Shared local Unix-socket daemon multiplexing multiple concurrent MCP clients
 *   onto one warm `codex app-server` per gateway (+ standalone stdio fallback)
 * - Dual-compatible MCP Tasks: standard `capabilities.tasks` + `params.task` +
 *   `tasks/result` + `tasks/list`, alongside `io.modelcontextprotocol/tasks`
 * - Dynamic working directory loading across repos/worktrees on one warm app-server
 * - Dynamic model catalog & ~/.codex/config.toml mtime hot-reloading (+ list_changed)
 * - Compact poll payloads with incremental cursor, batch multi-session poll,
 *   detach-on-timeout, orphan detection, and graceful shutdown flush
 * - Performance: keep-alive pooled async zstd relay, idle TTL auto-reclaim,
 *   concurrency cap, non-blocking disk event persistence, and HMAC webhooks
 */
import { spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import readline from 'node:readline';

import {
  appServerClients,
  buildTurnPayloadObject,
  closeAllAppServers,
  countActiveTurns,
  createTurnRecord,
  finalizeActiveTurnsSync,
  finalizeTurnArtifacts,
  gatewayByThread,
  getAppServerClient,
  getClientKey,
  isThreadLoaded,
  latestTurnByThread,
  markThreadLoaded,
  pushRecentEvent,
  recentEventSummary,
} from './app-server.mjs';
import { discoverDefaultGatewayModels, discoverMagpieModels } from './catalog.mjs';
import {
  clampTimeoutMs,
  CODEX_BIN,
  CODEX_CONFIG_FILE,
  DEFAULT_TIMEOUT_SEC,
  getConfigFingerprint,
  getIdleTtlMs,
  getMaxConcurrentTurns,
  MAGPIE_BASE_URL,
  MAX_TIMEOUT_SEC,
  MAX_TRACKED_TURNS,
  parseDefaultCodexConfig,
  readMagpieApiKey,
  readProviderApiKey,
  redactText,
  SERVER_NAME,
  SERVER_VERSION,
  validateDirectory,
} from './config.mjs';
import {
  isProcessAlive,
  readDiskLatest,
  resolveAndValidateWebhookUrl,
  writeDiskLatest,
} from './persistence.mjs';
import { closeAllZstdRelays } from './zstd-relay.mjs';

const MCP_TASK_EXTENSION_ID = 'io.modelcontextprotocol/tasks';
const MCP_TASK_TTL_MS = 30 * 60 * 1000;
const MCP_TASK_POLL_INTERVAL_MS = 2000;
const MAX_BATCH_POLL_SESSIONS = 16;

class JsonRpcError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

/** @type {Map<string, { taskId: string, createdAt: string, lastUpdatedAt: string, ttlMs: number, rec: any }>} */
const mcpTasksById = new Map();
/** @type {Set<{ id: number, send: (msg: any) => void, close: () => void }>} */
const connectedClients = new Set();
let nextClientSeq = 1;
let inflightStarts = 0;
let configWatcher = null;
let lastNotifiedConfigFingerprint = null;
let cachedCodexVersion = undefined;
let codexVersionInflight = null;

const daemonRuntimeInfo = {
  mode: 'standalone',
  pid: process.pid,
  socket: null,
};

export function setDaemonRuntimeInfo(info = {}) {
  if (info.mode === 'daemon' || info.mode === 'standalone') {
    daemonRuntimeInfo.mode = info.mode;
  }
  if (Number.isInteger(info.pid) && info.pid > 0) {
    daemonRuntimeInfo.pid = info.pid;
  }
  if (info.socket !== undefined) {
    daemonRuntimeInfo.socket = info.socket || null;
  }
}

export function getConnectedClientCount() {
  return connectedClients.size;
}

export function shutdownServer(reason = 'mcp_server_shutdown') {
  if (configWatcher) {
    try {
      configWatcher.close();
    } catch {
      // ignore
    }
    configWatcher = null;
  }
  finalizeActiveTurnsSync(reason);
  closeAllAppServers();
  closeAllZstdRelays();
}

function buildUserInput(prompt, images, cwd) {
  const input = [{ type: 'text', text: prompt, text_elements: [] }];
  if (Array.isArray(images)) {
    for (const img of images) {
      if (typeof img === 'string' && img.trim()) {
        input.push({
          type: 'localImage',
          path: path.resolve(cwd, img.trim()),
        });
      }
    }
  }
  return input;
}

function formatTurnPayload(rec, opts = {}) {
  const payload = buildTurnPayloadObject(rec, opts);
  return {
    content: [
      {
        type: 'text',
        text: redactText(JSON.stringify(payload, null, 2)),
      },
    ],
    isError: !payload.ok,
  };
}

function reserveConcurrencySlot() {
  const max = getMaxConcurrentTurns();
  const active = countActiveTurns() + inflightStarts;
  if (active >= max) {
    throw new Error(
      `Too many concurrent Codex turns (${active}/${max}); wait for one to finish or interrupt an active turn via codex_control`,
    );
  }
  inflightStarts += 1;
  let released = false;
  return () => {
    if (released) return;
    released = true;
    inflightStarts = Math.max(0, inflightStarts - 1);
  };
}

async function runGatewayPreChecks(gateway, model) {
  if (gateway === 'default') {
    const cfg = parseDefaultCodexConfig();
    const envKeyName = cfg?.env_key?.trim();
    if (envKeyName && !readProviderApiKey(cfg)) {
      throw new Error(
        `Missing API key for default provider: config.toml specifies env_key="${envKeyName}", but neither ${envKeyName}, OPENAI_API_KEY, nor CODEX_MCP_API_KEY_FILE is set.`,
      );
    }
  } else if (gateway === 'magpie' && model) {
    const catalog = await discoverMagpieModels();
    if (
      catalog?.reachable &&
      Array.isArray(catalog.models) &&
      catalog.models.length > 0
    ) {
      const slugs = catalog.models.map((m) => m.slug);
      if (!slugs.includes(model)) {
        throw new Error(
          `Unknown Magpie model "${model}". Available models: ${slugs.join(', ')}`,
        );
      }
    }
  }
}

// ─── Dual-Compatible MCP Tasks (Standard MCP Tasks + io.modelcontextprotocol/tasks) ──

function clientSupportsTasksExtension(clientCtx, meta) {
  const perReq =
    meta?.['io.modelcontextprotocol/clientCapabilities']?.extensions?.[
      MCP_TASK_EXTENSION_ID
    ];
  return perReq !== undefined || clientCtx.clientNegotiatedTasksExtension;
}

function mapTurnStatusToMcpTaskStatus(turnStatus) {
  if (turnStatus === 'inProgress') return 'working';
  if (turnStatus === 'interrupted') return 'cancelled';
  if (turnStatus === 'failed') return 'failed';
  return 'completed';
}

function formatTaskStatusMessage(rec, status) {
  const lastEv = rec.recentEvents.at(-1)?.event;
  return status === 'working'
    ? lastEv
      ? `Codex working: ${redactText(lastEv).slice(0, 160)}`
      : `Codex ${rec.model || 'default'} working (session_id=${rec.threadId})`
    : `Codex ${status} (${rec.durationMs ?? 0}ms, session_id=${rec.threadId})`;
}

function createMcpTaskEntry(rec, requestedTtlMs = null) {
  const taskId = crypto.randomBytes(18).toString('base64url');
  const ttlMs =
    typeof requestedTtlMs === 'number' &&
    Number.isFinite(requestedTtlMs) &&
    requestedTtlMs > 0
      ? Math.trunc(requestedTtlMs)
      : MCP_TASK_TTL_MS;
  rec.taskId = taskId;
  const entry = {
    taskId,
    createdAt: rec.createdAt,
    lastUpdatedAt: rec.lastUpdatedAt,
    ttlMs,
    rec,
  };
  mcpTasksById.set(taskId, entry);
  if (mcpTasksById.size > MAX_TRACKED_TURNS) {
    for (const [id, item] of mcpTasksById) {
      if (item.rec.status !== 'inProgress') {
        mcpTasksById.delete(id);
        if (mcpTasksById.size <= MAX_TRACKED_TURNS) break;
      }
    }
  }
  return entry;
}

function formatStandardCreateTaskResult(entry) {
  const { rec } = entry;
  return {
    task: {
      taskId: entry.taskId,
      status: 'working',
      createdAt: entry.createdAt,
      lastUpdatedAt: entry.lastUpdatedAt,
      ttl: entry.ttlMs,
      pollInterval: MCP_TASK_POLL_INTERVAL_MS,
      statusMessage: `Codex ${rec.model || 'default'} running (session_id=${rec.threadId})`,
    },
  };
}

function formatExtensionCreateTaskResult(entry) {
  const { rec } = entry;
  return {
    resultType: 'task',
    taskId: entry.taskId,
    status: 'working',
    createdAt: entry.createdAt,
    lastUpdatedAt: entry.lastUpdatedAt,
    ttlMs: entry.ttlMs,
    pollIntervalMs: MCP_TASK_POLL_INTERVAL_MS,
    statusMessage: `Codex ${rec.model || 'default'} running (session_id=${rec.threadId})`,
  };
}

function formatBackgroundStartResult(rec, clientCtx, meta, taskAugmentation) {
  if (taskAugmentation && typeof taskAugmentation === 'object') {
    const entry = createMcpTaskEntry(rec, taskAugmentation.ttl);
    return formatStandardCreateTaskResult(entry);
  }
  if (clientSupportsTasksExtension(clientCtx, meta)) {
    const entry = createMcpTaskEntry(rec);
    return formatExtensionCreateTaskResult(entry);
  }
  return formatTurnPayload(rec, { isBackgroundStart: true });
}

function syncTaskUpdated(rec, iso) {
  if (rec.taskId && mcpTasksById.has(rec.taskId)) {
    mcpTasksById.get(rec.taskId).lastUpdatedAt = iso;
  }
}

function serializeTaskEntry(entry, { includeResult = false } = {}) {
  const { rec } = entry;
  const status = mapTurnStatusToMcpTaskStatus(rec.status);
  const ttlMs = entry.ttlMs ?? MCP_TASK_TTL_MS;
  const base = {
    taskId: entry.taskId,
    status,
    createdAt: entry.createdAt,
    lastUpdatedAt: rec.lastUpdatedAt,
    ttl: ttlMs,
    ttlMs,
    pollInterval: MCP_TASK_POLL_INTERVAL_MS,
    pollIntervalMs: MCP_TASK_POLL_INTERVAL_MS,
    statusMessage: formatTaskStatusMessage(rec, status),
  };
  if (includeResult && status !== 'working') {
    return { ...base, result: formatTurnPayload(rec) };
  }
  return base;
}

function handleTasksGet(params) {
  const taskId = typeof params?.taskId === 'string' ? params.taskId.trim() : '';
  const entry = taskId ? mcpTasksById.get(taskId) : null;
  if (!entry) {
    throw new JsonRpcError(-32602, `Unknown MCP taskId: ${taskId}`);
  }
  return serializeTaskEntry(entry, { includeResult: true });
}

function handleTasksList() {
  const tasks = [];
  for (const entry of mcpTasksById.values()) {
    tasks.push(serializeTaskEntry(entry, { includeResult: false }));
  }
  return { tasks };
}

async function handleTasksResult(params, { signal } = {}) {
  const taskId = typeof params?.taskId === 'string' ? params.taskId.trim() : '';
  const entry = taskId ? mcpTasksById.get(taskId) : null;
  if (!entry) {
    throw new JsonRpcError(-32602, `Unknown MCP taskId: ${taskId}`);
  }
  const { rec } = entry;
  if (rec.status === 'inProgress') {
    let onAbort;
    try {
      await Promise.race([
        rec.donePromise,
        new Promise((resolve) => {
          onAbort = resolve;
          if (signal?.aborted) resolve();
          else signal?.addEventListener('abort', onAbort, { once: true });
        }),
      ]);
    } finally {
      if (onAbort) signal?.removeEventListener('abort', onAbort);
    }
  }
  if (signal?.aborted) {
    return null;
  }
  if (rec.status === 'inProgress') {
    return null;
  }
  return formatTurnPayload(rec);
}

async function handleTasksCancel(params) {
  const taskId = typeof params?.taskId === 'string' ? params.taskId.trim() : '';
  const entry = taskId ? mcpTasksById.get(taskId) : null;
  if (!entry) {
    throw new JsonRpcError(-32602, `Unknown MCP taskId: ${taskId}`);
  }
  const { rec } = entry;
  if (rec.status !== 'inProgress') {
    const terminal = mapTurnStatusToMcpTaskStatus(rec.status);
    throw new JsonRpcError(
      -32602,
      `Cannot cancel task ${taskId}: already in terminal status "${terminal}"`,
    );
  }
  const client = await getAppServerClient(rec.gateway, {
    disableNestedMcp: rec.disableNestedMcp,
  });
  try {
    await client.request('turn/interrupt', {
      threadId: rec.threadId,
      turnId: rec.turnId,
    });
  } catch (err) {
    if (rec.status === 'inProgress') {
      throw new JsonRpcError(
        -32603,
        `Failed to interrupt task ${taskId}: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }
  if (rec.status === 'inProgress') {
    let timer;
    try {
      await Promise.race([
        rec.donePromise,
        new Promise((resolve) => {
          timer = setTimeout(resolve, 2000);
          timer.unref?.();
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  }
  if (rec.status === 'inProgress' && !rec.finalized) {
    rec.status = 'interrupted';
    rec.completedAt = Date.now();
    rec.durationMs = Math.max(0, rec.completedAt - rec.startedAt);
    if (client.activeTurnByThread.get(rec.threadId) === rec) {
      client.activeTurnByThread.delete(rec.threadId);
    }
    finalizeTurnArtifacts(rec);
    rec.resolveDone(rec);
  }
  return serializeTaskEntry(entry, { includeResult: false });
}

async function waitForTurnOrTimeout(client, rec, timeoutMs, onTimeout = 'detach') {
  let timer;
  try {
    const result = await Promise.race([
      rec.donePromise.then(() => ({ timedOut: false })),
      new Promise((resolve) => {
        timer = setTimeout(() => resolve({ timedOut: true }), timeoutMs);
        timer.unref();
      }),
    ]);
    clearTimeout(timer);
    if (result.timedOut && rec.status === 'inProgress') {
      if (onTimeout === 'interrupt') {
        await client
          .request('turn/interrupt', {
            threadId: rec.threadId,
            turnId: rec.turnId,
          })
          .catch(() => {});
        return { timedOut: true, detachedOnTimeout: false };
      }
      return { timedOut: false, detachedOnTimeout: true };
    }
    return { timedOut: false, detachedOnTimeout: false };
  } finally {
    clearTimeout(timer);
    rec.progressToken = null;
    rec.emitProgress = null;
  }
}

function resolveDiskTurn(threadId) {
  const fromDisk = readDiskLatest(threadId);
  if (!fromDisk) return null;
  const ownerPid = Number(fromDisk.owner_pid);
  const appServerPid =
    fromDisk.app_server_pid !== undefined && fromDisk.app_server_pid !== null
      ? Number(fromDisk.app_server_pid)
      : null;
  const isOrphaned =
    fromDisk.status === 'inProgress' &&
    (ownerPid === process.pid ||
      !isProcessAlive(ownerPid) ||
      (appServerPid !== null && !isProcessAlive(appServerPid)));
  if (isOrphaned) {
    const orphanMsg =
      'Owning codex-mcp process is no longer running; use codex_resume with this session_id to continue.';
    const errors = Array.isArray(fromDisk.errors) ? [...fromDisk.errors] : [];
    if (!errors.includes(orphanMsg)) {
      errors.push(orphanMsg);
    }
    const orphaned = {
      ...fromDisk,
      ok: false,
      status: 'orphaned',
      resumable: true,
      restored_from_disk: true,
      errors,
    };
    const { restored_from_disk: _skip, ...toPersist } = orphaned;
    void writeDiskLatest(threadId, toPersist);
    return orphaned;
  }
  return { ...fromDisk, restored_from_disk: true };
}

// ─── Tool Handlers ────────────────────────────────────────────────────

async function handleCodexExec(params, meta, clientCtx, taskAugmentation) {
  const prompt = typeof params?.prompt === 'string' ? params.prompt.trim() : '';
  if (!prompt) {
    throw new Error('`prompt` is required and must be a non-empty string');
  }
  const cwd = validateDirectory(params.cwd, clientCtx.defaultCwd);
  const gateway = params.gateway === 'magpie' ? 'magpie' : 'default';
  const sandbox = ['read-only', 'workspace-write', 'danger-full-access'].includes(
    params.sandbox,
  )
    ? params.sandbox
    : 'workspace-write';
  const model =
    typeof params.model === 'string' && params.model.trim()
      ? params.model.trim()
      : null;
  const effort =
    typeof params.reasoning_effort === 'string' &&
    ['low', 'medium', 'high', 'xhigh'].includes(params.reasoning_effort.trim())
      ? params.reasoning_effort.trim()
      : null;
  const isTaskAugmented = Boolean(
    taskAugmentation && typeof taskAugmentation === 'object',
  );
  const background = params.background === true || isTaskAugmented;
  const onTimeout = params.on_timeout === 'interrupt' ? 'interrupt' : 'detach';
  const verbose = params.verbose === true;
  const disableNestedMcp = params.disable_nested_mcp === true;
  const webhookUrl = resolveAndValidateWebhookUrl(params.webhook_url);
  const timeoutMs = clampTimeoutMs(params.timeout_sec);

  const releaseSlot = reserveConcurrencySlot();
  let client;
  let rec = null;
  try {
    await runGatewayPreChecks(gateway, model);

    client = await getAppServerClient(gateway, { disableNestedMcp });

    const threadRes = await client.request('thread/start', {
      cwd,
      model,
      approvalPolicy: 'never',
      sandbox,
      ephemeral: false,
    });
    const threadId = threadRes?.thread?.id;
    if (!threadId) {
      throw new Error('codex app-server thread/start did not return thread.id');
    }
    markThreadLoaded(client.clientKey, threadId);

    const turnRes = await client.request(
      'turn/start',
      {
        threadId,
        input: buildUserInput(prompt, params.images, cwd),
        cwd,
        approvalPolicy: 'never',
        ...(model ? { model } : {}),
        ...(effort ? { effort } : {}),
      },
      30_000,
      {
        onResponse: (res) => {
          const turnId = res?.turn?.id;
          if (!turnId) return;
          rec = createTurnRecord({
            threadId,
            turnId,
            gateway,
            tool: 'exec',
            sandbox,
            disableNestedMcp,
            appServerPid: client.child?.pid ?? null,
            model: model || threadRes.model || null,
            reasoningEffort: effort || threadRes.reasoningEffort || null,
            cwd,
            progressToken: background ? null : meta?.progressToken,
            emitProgress: clientCtx.emitProgress,
            webhookUrl,
            onTaskUpdated: syncTaskUpdated,
          });
          client.registerTurn(rec);
          releaseSlot();
        },
      },
    );
    const turnId = turnRes?.turn?.id;
    if (!turnId) {
      throw new Error('codex app-server turn/start did not return turn.id');
    }
    if (!rec) {
      rec = createTurnRecord({
        threadId,
        turnId,
        gateway,
        tool: 'exec',
        sandbox,
        disableNestedMcp,
        appServerPid: client.child?.pid ?? null,
        model: model || threadRes.model || null,
        reasoningEffort: effort || threadRes.reasoningEffort || null,
        cwd,
        progressToken: background ? null : meta?.progressToken,
        emitProgress: clientCtx.emitProgress,
        webhookUrl,
        onTaskUpdated: syncTaskUpdated,
      });
      client.registerTurn(rec);
    }
  } finally {
    releaseSlot();
  }

  if (background) {
    return formatBackgroundStartResult(rec, clientCtx, meta, taskAugmentation);
  }
  const { timedOut, detachedOnTimeout } = await waitForTurnOrTimeout(
    client,
    rec,
    timeoutMs,
    onTimeout,
  );
  return formatTurnPayload(rec, { timedOut, detachedOnTimeout, verbose });
}

async function handleCodexResume(params, meta, clientCtx, taskAugmentation) {
  const threadId =
    typeof params?.session_id === 'string' ? params.session_id.trim() : '';
  const prompt = typeof params?.prompt === 'string' ? params.prompt.trim() : '';
  if (!threadId) {
    throw new Error('`session_id` (from a prior codex_exec call) is required');
  }
  if (!prompt) {
    throw new Error('`prompt` is required and must be a non-empty string');
  }
  const cwd = validateDirectory(params.cwd, clientCtx.defaultCwd);
  const prevRec = latestTurnByThread.get(threadId) || null;
  const gateway =
    params.gateway === 'magpie'
      ? 'magpie'
      : params.gateway === 'default'
        ? 'default'
        : prevRec?.gateway ||
          gatewayByThread.get(threadId) ||
          readDiskLatest(threadId)?.gateway ||
          'default';
  const model =
    typeof params.model === 'string' && params.model.trim()
      ? params.model.trim()
      : null;
  const effort =
    typeof params.reasoning_effort === 'string' &&
    ['low', 'medium', 'high', 'xhigh'].includes(params.reasoning_effort.trim())
      ? params.reasoning_effort.trim()
      : null;
  const isTaskAugmented = Boolean(
    taskAugmentation && typeof taskAugmentation === 'object',
  );
  const background = params.background === true || isTaskAugmented;
  const onTimeout = params.on_timeout === 'interrupt' ? 'interrupt' : 'detach';
  const verbose = params.verbose === true;
  const disableNestedMcp = params.disable_nested_mcp === true;
  const webhookUrl = resolveAndValidateWebhookUrl(params.webhook_url);
  const timeoutMs = clampTimeoutMs(params.timeout_sec);

  const releaseSlot = reserveConcurrencySlot();
  let client;
  let rec = null;
  try {
    await runGatewayPreChecks(gateway, model);

    client = await getAppServerClient(gateway, { disableNestedMcp });

    let resumedModel = null;
    let resumedEffort = null;
    if (!isThreadLoaded(client.clientKey, threadId)) {
      const resumeRes = await client.request('thread/resume', {
        threadId,
        cwd,
        approvalPolicy: 'never',
        excludeTurns: true,
        ...(model ? { model } : {}),
      });
      resumedModel = resumeRes?.model ?? null;
      resumedEffort = resumeRes?.reasoningEffort ?? null;
      markThreadLoaded(client.clientKey, threadId);
    } else {
      resumedModel = prevRec?.model ?? null;
      resumedEffort = prevRec?.reasoningEffort ?? null;
    }

    const turnRes = await client.request(
      'turn/start',
      {
        threadId,
        input: buildUserInput(prompt, params.images, cwd),
        cwd,
        approvalPolicy: 'never',
        ...(model ? { model } : {}),
        ...(effort ? { effort } : {}),
      },
      30_000,
      {
        onResponse: (res) => {
          const turnId = res?.turn?.id;
          if (!turnId) return;
          rec = createTurnRecord({
            threadId,
            turnId,
            gateway,
            tool: 'resume',
            sandbox: prevRec?.sandbox ?? null,
            disableNestedMcp,
            appServerPid: client.child?.pid ?? null,
            model: model || resumedModel,
            reasoningEffort: effort || resumedEffort,
            cwd,
            progressToken: background ? null : meta?.progressToken,
            emitProgress: clientCtx.emitProgress,
            webhookUrl,
            onTaskUpdated: syncTaskUpdated,
          });
          client.registerTurn(rec);
          releaseSlot();
        },
      },
    );
    const turnId = turnRes?.turn?.id;
    if (!turnId) {
      throw new Error('codex app-server turn/start did not return turn.id');
    }
    if (!rec) {
      rec = createTurnRecord({
        threadId,
        turnId,
        gateway,
        tool: 'resume',
        sandbox: prevRec?.sandbox ?? null,
        disableNestedMcp,
        appServerPid: client.child?.pid ?? null,
        model: model || resumedModel,
        reasoningEffort: effort || resumedEffort,
        cwd,
        progressToken: background ? null : meta?.progressToken,
        emitProgress: clientCtx.emitProgress,
        webhookUrl,
        onTaskUpdated: syncTaskUpdated,
      });
      client.registerTurn(rec);
    }
  } finally {
    releaseSlot();
  }

  if (background) {
    return formatBackgroundStartResult(rec, clientCtx, meta, taskAugmentation);
  }
  const { timedOut, detachedOnTimeout } = await waitForTurnOrTimeout(
    client,
    rec,
    timeoutMs,
    onTimeout,
  );
  return formatTurnPayload(rec, { timedOut, detachedOnTimeout, verbose });
}

function buildReviewTarget({ base, commit, title, prompt, uncommitted }) {
  if (base && commit) {
    throw new Error(
      'Cannot specify both `base` and `commit` in codex_review; choose one review target.',
    );
  }
  if (uncommitted === true && (base || commit)) {
    throw new Error(
      'Cannot combine `uncommitted: true` with `base` or `commit` in codex_review; choose one review target.',
    );
  }
  if (uncommitted === false && !base && !commit && !prompt) {
    throw new Error(
      'Cannot set `uncommitted: false` without specifying `base`, `commit`, or `prompt` in codex_review.',
    );
  }
  if (prompt && commit) {
    return {
      type: 'custom',
      instructions: `Review the changes introduced by commit ${commit}${title ? ` (${title})` : ''} (inspect via \`git show ${commit}\`). Follow these review instructions:\n\n${prompt}`,
    };
  }
  if (prompt && base) {
    return {
      type: 'custom',
      instructions: `Review all changes on the current branch relative to base branch "${base}" (inspect via \`git diff ${base}...HEAD\`). Follow these review instructions:\n\n${prompt}`,
    };
  }
  if (prompt && uncommitted === true) {
    return {
      type: 'custom',
      instructions: `Review all uncommitted changes (staged, unstaged, and untracked files; inspect via \`git status\` and \`git diff\`). Follow these review instructions:\n\n${prompt}`,
    };
  }
  if (commit) {
    return { type: 'commit', sha: commit, title: title || null };
  }
  if (base) {
    return { type: 'baseBranch', branch: base };
  }
  if (prompt) {
    return { type: 'custom', instructions: prompt };
  }
  return { type: 'uncommittedChanges' };
}

async function handleCodexReview(params, meta, clientCtx, taskAugmentation) {
  const cwd = validateDirectory(params?.cwd, clientCtx.defaultCwd);
  const gateway = params?.gateway === 'magpie' ? 'magpie' : 'default';
  const model =
    typeof params?.model === 'string' && params.model.trim()
      ? params.model.trim()
      : null;
  const effort =
    typeof params?.reasoning_effort === 'string' &&
    ['low', 'medium', 'high', 'xhigh'].includes(params.reasoning_effort.trim())
      ? params.reasoning_effort.trim()
      : null;
  const isTaskAugmented = Boolean(
    taskAugmentation && typeof taskAugmentation === 'object',
  );
  const background = params?.background === true || isTaskAugmented;
  const onTimeout = params?.on_timeout === 'interrupt' ? 'interrupt' : 'detach';
  const verbose = params?.verbose === true;
  const disableNestedMcp = params?.disable_nested_mcp !== false;
  const webhookUrl = resolveAndValidateWebhookUrl(params?.webhook_url);
  const timeoutMs = clampTimeoutMs(params?.timeout_sec);

  const base = typeof params?.base === 'string' ? params.base.trim() : '';
  const commit = typeof params?.commit === 'string' ? params.commit.trim() : '';
  const title = typeof params?.title === 'string' ? params.title.trim() : '';
  const prompt = typeof params?.prompt === 'string' ? params.prompt.trim() : '';
  const uncommitted = params?.uncommitted;

  const target = buildReviewTarget({ base, commit, title, prompt, uncommitted });

  const releaseSlot = reserveConcurrencySlot();
  let client;
  let rec = null;
  try {
    await runGatewayPreChecks(gateway, model);

    client = await getAppServerClient(gateway, { disableNestedMcp });

    const threadRes = await client.request('thread/start', {
      cwd,
      model,
      approvalPolicy: 'never',
      sandbox: 'read-only',
      ephemeral: false,
      ...(effort ? { config: { model_reasoning_effort: effort } } : {}),
    });
    const threadId = threadRes?.thread?.id;
    if (!threadId) {
      throw new Error('codex app-server thread/start did not return thread.id');
    }
    markThreadLoaded(client.clientKey, threadId);

    const reviewRes = await client.request(
      'review/start',
      {
        threadId,
        target,
        delivery: 'inline',
      },
      30_000,
      {
        onResponse: (res) => {
          const reviewThreadId = res?.reviewThreadId || threadId;
          const turnId = res?.turn?.id;
          if (!turnId) return;
          if (reviewThreadId !== threadId) {
            markThreadLoaded(client.clientKey, reviewThreadId);
          }
          rec = createTurnRecord({
            threadId: reviewThreadId,
            turnId,
            gateway,
            tool: 'review',
            sandbox: 'read-only',
            disableNestedMcp,
            appServerPid: client.child?.pid ?? null,
            model: model || threadRes.model || null,
            reasoningEffort: effort || threadRes.reasoningEffort || null,
            cwd,
            progressToken: background ? null : meta?.progressToken,
            emitProgress: clientCtx.emitProgress,
            webhookUrl,
            onTaskUpdated: syncTaskUpdated,
          });
          client.registerTurn(rec);
          releaseSlot();
        },
      },
    );
    const reviewThreadId = reviewRes?.reviewThreadId || threadId;
    const turnId = reviewRes?.turn?.id;
    if (!turnId) {
      throw new Error('codex app-server review/start did not return turn.id');
    }
    if (!rec) {
      if (reviewThreadId !== threadId) {
        markThreadLoaded(client.clientKey, reviewThreadId);
      }
      rec = createTurnRecord({
        threadId: reviewThreadId,
        turnId,
        gateway,
        tool: 'review',
        sandbox: 'read-only',
        disableNestedMcp,
        appServerPid: client.child?.pid ?? null,
        model: model || threadRes.model || null,
        reasoningEffort: effort || threadRes.reasoningEffort || null,
        cwd,
        progressToken: background ? null : meta?.progressToken,
        emitProgress: clientCtx.emitProgress,
        webhookUrl,
        onTaskUpdated: syncTaskUpdated,
      });
      client.registerTurn(rec);
    }
  } finally {
    releaseSlot();
  }

  if (background) {
    return formatBackgroundStartResult(rec, clientCtx, meta, taskAugmentation);
  }
  const { timedOut, detachedOnTimeout } = await waitForTurnOrTimeout(
    client,
    rec,
    timeoutMs,
    onTimeout,
  );
  return formatTurnPayload(rec, { timedOut, detachedOnTimeout, verbose });
}

function parseSinceCursor(raw) {
  if (raw === undefined || raw === null) return null;
  const n = Number(raw);
  return Number.isInteger(n) && n >= 0 ? n : null;
}

async function handleBatchPoll(params, { signal } = {}) {
  const rawList = params.session_ids;
  if (!Array.isArray(rawList) || rawList.length === 0) {
    throw new Error(
      '`session_ids` must be a non-empty array of 1 to 16 session IDs',
    );
  }
  const sessionIds = [
    ...new Set(
      rawList
        .map((s) => (typeof s === 'string' ? s.trim() : ''))
        .filter(Boolean),
    ),
  ];
  if (sessionIds.length === 0 || sessionIds.length > MAX_BATCH_POLL_SESSIONS) {
    throw new Error(
      `\`session_ids\` must contain between 1 and ${MAX_BATCH_POLL_SESSIONS} non-empty session IDs`,
    );
  }

  const waitMode = params.wait_mode === 'all' ? 'all' : 'any';
  const waitSec = Number(params.wait_sec);
  const verbose = params.verbose === true;
  const sinceCursor = parseSinceCursor(params.since_cursor);

  const diskCache = new Map();
  const liveInProgress = [];
  let alreadyTerminalCount = 0;

  for (const sid of sessionIds) {
    const rec = latestTurnByThread.get(sid) || null;
    if (rec) {
      if (rec.status === 'inProgress') {
        liveInProgress.push(rec);
      } else {
        alreadyTerminalCount += 1;
      }
    } else {
      const fromDisk = resolveDiskTurn(sid);
      diskCache.set(sid, fromDisk);
      if (!fromDisk || fromDisk.status !== 'inProgress') {
        alreadyTerminalCount += 1;
      }
    }
  }

  const shouldWait =
    Number.isFinite(waitSec) &&
    waitSec > 0 &&
    liveInProgress.length > 0 &&
    !(waitMode === 'any' && alreadyTerminalCount > 0);

  if (shouldWait) {
    const clampedMs = Math.min(300, Math.max(1, waitSec)) * 1000;
    let timer;
    let onAbort;
    try {
      const doneRace =
        waitMode === 'all'
          ? Promise.all(liveInProgress.map((r) => r.donePromise))
          : Promise.race(liveInProgress.map((r) => r.donePromise));
      await Promise.race([
        doneRace,
        new Promise((resolve) => {
          timer = setTimeout(resolve, clampedMs);
          timer.unref();
        }),
        new Promise((resolve) => {
          onAbort = resolve;
          if (signal?.aborted) resolve();
          else signal?.addEventListener('abort', onAbort, { once: true });
        }),
      ]);
    } finally {
      clearTimeout(timer);
      if (onAbort) signal?.removeEventListener('abort', onAbort);
    }
  }

  const results = {};
  const completedIds = [];
  const failedIds = [];
  const inProgressIds = [];

  for (const sid of sessionIds) {
    const rec = latestTurnByThread.get(sid) || null;
    let entryPayload;
    if (rec) {
      entryPayload = buildTurnPayloadObject(rec, {
        isBackgroundStart: rec.status === 'inProgress',
        verbose,
        sinceCursor,
      });
    } else {
      const fromDisk =
        !shouldWait && diskCache.has(sid)
          ? diskCache.get(sid)
          : resolveDiskTurn(sid);
      entryPayload = fromDisk || {
        ok: false,
        status: 'not_found',
        session_id: sid,
        error: `No tracked turn found for session_id: ${sid}`,
      };
    }
    results[sid] = entryPayload;
    if (entryPayload.status === 'inProgress') {
      inProgressIds.push(sid);
    } else if (
      entryPayload.status === 'completed' &&
      entryPayload.ok !== false
    ) {
      completedIds.push(sid);
    } else {
      failedIds.push(sid);
    }
  }

  return {
    content: [
      {
        type: 'text',
        text: redactText(
          JSON.stringify(
            {
              ok: true,
              action: 'poll',
              wait_mode: waitMode,
              ...(signal?.aborted ? { poll_cancelled: true } : {}),
              completed_ids: completedIds,
              failed_ids: failedIds,
              in_progress_ids: inProgressIds,
              results,
            },
            null,
            2,
          ),
        ),
      },
    ],
  };
}

async function handleCodexControl(params, { signal, clientCtx } = {}) {
  const action = typeof params?.action === 'string' ? params.action.trim() : '';
  if (action === 'poll' && params?.session_ids !== undefined) {
    return handleBatchPoll(params, { signal });
  }

  const threadId =
    typeof params?.session_id === 'string' ? params.session_id.trim() : '';
  if (!threadId) {
    throw new Error(
      action === 'poll'
        ? '`session_id` (or `session_ids`) is required when action="poll"'
        : '`session_id` is required',
    );
  }

  const rec = latestTurnByThread.get(threadId) || null;
  const gateway =
    params.gateway === 'magpie'
      ? 'magpie'
      : params.gateway === 'default'
        ? 'default'
        : rec?.gateway || gatewayByThread.get(threadId) || 'default';
  const verbose = params.verbose === true;
  const sinceCursor = parseSinceCursor(params.since_cursor);

  if (action === 'poll') {
    if (!rec) {
      const fromDisk = resolveDiskTurn(threadId);
      if (fromDisk) {
        return {
          content: [
            {
              type: 'text',
              text: redactText(JSON.stringify(fromDisk, null, 2)),
            },
          ],
          isError: fromDisk.ok === false,
        };
      }
      throw new Error(`No tracked turn found for session_id: ${threadId}`);
    }
    const waitSec = Number(params.wait_sec);
    if (
      rec.status === 'inProgress' &&
      Number.isFinite(waitSec) &&
      waitSec > 0
    ) {
      const clampedMs = Math.min(300, Math.max(1, waitSec)) * 1000;
      let timer;
      let onAbort;
      try {
        await Promise.race([
          rec.donePromise,
          new Promise((resolve) => {
            timer = setTimeout(resolve, clampedMs);
            timer.unref();
          }),
          new Promise((resolve) => {
            onAbort = resolve;
            if (signal?.aborted) resolve();
            else signal?.addEventListener('abort', onAbort, { once: true });
          }),
        ]);
      } finally {
        clearTimeout(timer);
        if (onAbort) signal?.removeEventListener('abort', onAbort);
      }
    }
    return formatTurnPayload(rec, {
      pollCancelled: Boolean(signal?.aborted),
      isBackgroundStart: rec.status === 'inProgress',
      verbose,
      sinceCursor,
    });
  }

  const disableNestedMcp =
    params.disable_nested_mcp === true
      ? true
      : params.disable_nested_mcp === false
        ? false
        : Boolean(rec?.disableNestedMcp);
  const client = await getAppServerClient(gateway, { disableNestedMcp });

  if (action === 'steer') {
    const prompt =
      typeof params?.prompt === 'string' ? params.prompt.trim() : '';
    if (!prompt) {
      throw new Error('`prompt` is required when action="steer"');
    }
    const activeTurnId =
      (typeof params.turn_id === 'string' && params.turn_id.trim()) ||
      (rec?.status === 'inProgress' ? rec.turnId : null);
    if (!activeTurnId) {
      throw new Error(
        `Session ${threadId} has no active in-progress turn to steer (use codex_resume instead)`,
      );
    }
    const steerRes = await client.request('turn/steer', {
      threadId,
      expectedTurnId: activeTurnId,
      input: buildUserInput(
        prompt,
        params.images,
        rec?.cwd || clientCtx?.defaultCwd || process.cwd(),
      ),
    });
    if (rec) pushRecentEvent(rec, `steered: ${prompt.slice(0, 100)}`);
    return {
      content: [
        {
          type: 'text',
          text: JSON.stringify(
            {
              ok: true,
              action: 'steer',
              session_id: threadId,
              turn_id: steerRes?.turnId || activeTurnId,
            },
            null,
            2,
          ),
        },
      ],
    };
  }

  if (action === 'interrupt') {
    const activeTurnId =
      (typeof params.turn_id === 'string' && params.turn_id.trim()) ||
      (rec?.status === 'inProgress' ? rec.turnId : null);
    if (!activeTurnId) {
      return {
        content: [
          {
            type: 'text',
            text: JSON.stringify(
              {
                ok: true,
                action: 'interrupt',
                session_id: threadId,
                interrupted: false,
                status: rec?.status || 'idle',
              },
              null,
              2,
            ),
          },
        ],
      };
    }
    await client.request('turn/interrupt', {
      threadId,
      turnId: activeTurnId,
    });
    return {
      content: [
        {
          type: 'text',
          text: JSON.stringify(
            {
              ok: true,
              action: 'interrupt',
              session_id: threadId,
              turn_id: activeTurnId,
              interrupted: true,
            },
            null,
            2,
          ),
        },
      ],
    };
  }

  if (action === 'compact') {
    if (!isThreadLoaded(client.clientKey, threadId)) {
      await client.request('thread/resume', {
        threadId,
        approvalPolicy: 'never',
        excludeTurns: true,
      });
      markThreadLoaded(client.clientKey, threadId);
    }
    await client.request('thread/compact/start', { threadId });
    return {
      content: [
        {
          type: 'text',
          text: JSON.stringify(
            {
              ok: true,
              action: 'compact',
              session_id: threadId,
              started: true,
            },
            null,
            2,
          ),
        },
      ],
    };
  }

  throw new Error(
    `Unknown action "${action}". Expected one of: poll, steer, interrupt, compact`,
  );
}

function getCodexCliVersion(forceRefresh = false) {
  if (!forceRefresh && cachedCodexVersion !== undefined) {
    return Promise.resolve(cachedCodexVersion);
  }
  if (!forceRefresh && codexVersionInflight) {
    return codexVersionInflight;
  }
  const p = new Promise((resolve) => {
    const child = spawn(CODEX_BIN, ['--version'], {
      stdio: ['ignore', 'pipe', 'ignore'],
    });
    let out = '';
    const timer = setTimeout(() => {
      child.kill('SIGTERM');
      resolve(null);
    }, 5000);
    timer.unref();
    child.stdout.on('data', (c) => {
      out += c.toString('utf8');
    });
    child.on('error', () => {
      clearTimeout(timer);
      resolve(null);
    });
    child.on('close', () => {
      clearTimeout(timer);
      resolve(out.trim() || null);
    });
  }).then((ver) => {
    cachedCodexVersion = ver;
    if (codexVersionInflight === p) codexVersionInflight = null;
    return ver;
  });
  codexVersionInflight = p;
  return p;
}

async function handleCodexStatus(params = {}) {
  const forceRefresh = params?.force_refresh === true;
  const rawDetail =
    typeof params?.detail === 'string' ? params.detail.trim() : '';
  const detail = ['summary', 'models', 'full'].includes(rawDetail)
    ? rawDetail
    : forceRefresh
      ? 'full'
      : 'summary';
  const includeModels =
    detail === 'models' || detail === 'full' || forceRefresh;

  const configSummary = parseDefaultCodexConfig();
  const effectiveDefaultUrl =
    process.env.CODEX_MCP_UPSTREAM_URL?.trim() ||
    configSummary?.base_url ||
    null;

  let codexVersion;
  let appServerInfo;
  let gateways;

  if (!includeModels) {
    codexVersion = await getCodexCliVersion(false);
    const existing =
      appServerClients.get(getClientKey('default', false)) || null;
    const running = existing?.isAlive() ?? false;
    appServerInfo = {
      running,
      pid: running ? (existing.child?.pid ?? null) : null,
      user_agent: existing?.userAgent ?? null,
      idle_ttl_sec: Math.floor(getIdleTtlMs() / 1000),
      max_concurrent_turns: getMaxConcurrentTurns(),
    };
    gateways = {
      default: { base_url: effectiveDefaultUrl },
      magpie: { base_url: MAGPIE_BASE_URL },
    };
  } else {
    const appServerModelsPromise = getAppServerClient('default')
      .then(async (client) => {
        const res = await client.request('model/list', { limit: 50 }, 8000);
        const data = Array.isArray(res?.data) ? res.data : [];
        return {
          running: true,
          pid: client.child?.pid ?? null,
          user_agent: client.userAgent,
          idle_ttl_sec: Math.floor(getIdleTtlMs() / 1000),
          max_concurrent_turns: getMaxConcurrentTurns(),
          models: data.map((m) => ({
            id: m.id ?? m.model,
            display_name: m.displayName ?? m.id,
            is_default: Boolean(m.isDefault),
            default_effort: m.defaultReasoningEffort ?? null,
          })),
        };
      })
      .catch((err) => ({
        running: false,
        error: err instanceof Error ? err.message : String(err),
      }));

    const [ver, appInfo, magpieInfo, defaultInfo] = await Promise.all([
      getCodexCliVersion(forceRefresh),
      appServerModelsPromise,
      discoverMagpieModels({ forceRefresh }),
      discoverDefaultGatewayModels(effectiveDefaultUrl, { forceRefresh }),
    ]);
    codexVersion = ver;
    appServerInfo = appInfo;
    gateways = {
      default: {
        base_url: effectiveDefaultUrl,
        ...defaultInfo,
      },
      magpie: {
        base_url: MAGPIE_BASE_URL,
        ...magpieInfo,
      },
    };
  }

  const now = Date.now();
  const activeTurns = [...latestTurnByThread.values()]
    .filter((t) => t.status === 'inProgress')
    .map((t) => {
      const elapsedMs = Math.max(0, now - t.startedAt);
      return {
        session_id: t.threadId,
        turn_id: t.turnId,
        tool: t.tool,
        cwd: t.cwd,
        gateway: t.gateway,
        model: t.model,
        reasoning_effort: t.reasoningEffort ?? null,
        started_at: t.createdAt,
        elapsed_sec: Number((elapsedMs / 1000).toFixed(1)),
        elapsed_ms: elapsedMs,
        recent_events: recentEventSummary(t, 5),
      };
    });

  const status = {
    backend: 'codex-app-server',
    server_version: SERVER_VERSION,
    detail,
    daemon: {
      mode: daemonRuntimeInfo.mode,
      pid: daemonRuntimeInfo.pid,
      socket: daemonRuntimeInfo.socket,
      connected_clients: connectedClients.size,
    },
    codex_bin: CODEX_BIN,
    codex_version: codexVersion,
    default_config: configSummary,
    app_server: appServerInfo,
    active_turns: activeTurns,
    keys: {
      provider_key_present: Boolean(readProviderApiKey(configSummary)),
      magpie_key_present: Boolean(readMagpieApiKey()),
    },
    gateways,
  };
  return {
    content: [
      {
        type: 'text',
        text: redactText(JSON.stringify(status, null, 2)),
      },
    ],
  };
}

// ─── Dynamic MCP Tool Definitions ─────────────────────────────────────

export function buildTools() {
  const cfg = parseDefaultCodexConfig();
  const defaultModel = cfg?.model || 'default';
  const defaultEffort = cfg?.model_reasoning_effort || 'medium';
  return [
    {
      name: 'codex_exec',
      description: `Run a coding, debugging, refactoring, or research task via persistent native OpenAI \`codex app-server\` (zero cold-start, dynamic cwd across repos/worktrees, native harness/AGENTS.md/remote_compaction; default model=${defaultModel}, effort=${defaultEffort}). Supports sync wait (default \`on_timeout: "detach"\`) or \`background: true\` / MCP Tasks. Returns \`session_id\` for multi-turn \`codex_resume\`.`,
      execution: { taskSupport: 'optional' },
      inputSchema: {
        type: 'object',
        properties: {
          prompt: {
            type: 'string',
            description: 'Self-contained instructions for Codex.',
          },
          cwd: {
            type: 'string',
            description:
              'Absolute path to the target project or git worktree directory (dynamically loaded per thread; defaults to current directory).',
          },
          model: {
            type: 'string',
            description: `Optional model override (live default from ~/.codex/config.toml: "${defaultModel}"; call \`codex_status(detail="models")\` to discover available models).`,
          },
          reasoning_effort: {
            type: 'string',
            enum: ['low', 'medium', 'high', 'xhigh'],
            description: `Optional reasoning effort override (live default: "${defaultEffort}").`,
          },
          sandbox: {
            type: 'string',
            enum: ['read-only', 'workspace-write', 'danger-full-access'],
            description:
              'Sandbox policy for shell commands (default: "workspace-write"; use "read-only" for audits/analysis).',
          },
          gateway: {
            type: 'string',
            enum: ['default', 'magpie'],
            description:
              'Gateway backend: "default" uses ~/.codex/config.toml provider; "magpie" routes through local Magpie gateway with dynamic model catalog.',
          },
          background: {
            type: 'boolean',
            description:
              'When true, starts asynchronously. Returns a native MCP Task handle when supported by the client, or falls back to session_id + codex_control(poll).',
          },
          webhook_url: {
            type: 'string',
            description:
              'Optional HTTP(S) callback URL notified on turn completion (loopback allowed by default; other hosts require CODEX_MCP_WEBHOOK_ALLOW_HOSTS).',
          },
          images: {
            type: 'array',
            items: { type: 'string' },
            description: 'Optional local image file paths to attach.',
          },
          disable_nested_mcp: {
            type: 'boolean',
            description:
              'Opt-in: disable ~/.codex/config.toml nested MCP servers (default false = zero config injection).',
          },
          timeout_sec: {
            type: 'number',
            description: `Synchronous wait timeout in seconds (default ${DEFAULT_TIMEOUT_SEC}, max ${MAX_TIMEOUT_SEC}; ignored when background=true).`,
          },
          on_timeout: {
            type: 'string',
            enum: ['detach', 'interrupt'],
            description:
              'Behavior if synchronous timeout_sec elapses while turn is still running: "detach" (default, keeps turn running in background) or "interrupt" (sends turn/interrupt).',
          },
          verbose: {
            type: 'boolean',
            description:
              'Include full command history and detailed arrays in the MCP response (default false for compact summaries).',
          },
        },
        required: ['prompt'],
      },
    },
    {
      name: 'codex_resume',
      description:
        'Continue a previous native Codex thread by `session_id` on the persistent `codex app-server` (preserving full thread context and remote compaction). Supports sync (default `on_timeout: "detach"`) or `background: true` / MCP Tasks.',
      execution: { taskSupport: 'optional' },
      inputSchema: {
        type: 'object',
        properties: {
          session_id: {
            type: 'string',
            description:
              'Thread ID returned by a prior codex_exec or codex_review call.',
          },
          prompt: {
            type: 'string',
            description: 'Follow-up instruction for the resumed Codex thread.',
          },
          cwd: {
            type: 'string',
            description:
              'Working directory (should match the original repo/worktree).',
          },
          model: {
            type: 'string',
            description: `Optional model override (live default: "${defaultModel}").`,
          },
          reasoning_effort: {
            type: 'string',
            enum: ['low', 'medium', 'high', 'xhigh'],
          },
          gateway: { type: 'string', enum: ['default', 'magpie'] },
          background: { type: 'boolean' },
          webhook_url: { type: 'string' },
          images: { type: 'array', items: { type: 'string' } },
          disable_nested_mcp: { type: 'boolean' },
          timeout_sec: { type: 'number' },
          on_timeout: {
            type: 'string',
            enum: ['detach', 'interrupt'],
            description:
              'Behavior on sync timeout: "detach" (default) keeps running in background; "interrupt" stops the turn.',
          },
          verbose: { type: 'boolean' },
        },
        required: ['session_id', 'prompt'],
      },
    },
    {
      name: 'codex_review',
      description: `Run a read-only native Codex code review via \`codex app-server\` \`review/start\` (live default model=${defaultModel}) against uncommitted changes, a base branch, a commit SHA, or custom instructions (can combine \`prompt\` with \`base\`, \`commit\`, or \`uncommitted: true\`). Supports sync or \`background: true\` / MCP Tasks.`,
      execution: { taskSupport: 'optional' },
      inputSchema: {
        type: 'object',
        properties: {
          cwd: {
            type: 'string',
            description: 'Absolute path to the Git repository/worktree.',
          },
          uncommitted: {
            type: 'boolean',
            description:
              'Review staged, unstaged, and untracked changes (default when base/commit/prompt are omitted; can combine with prompt).',
          },
          base: {
            type: 'string',
            description:
              'Review diff against this base branch (e.g. "main"; can combine with prompt).',
          },
          commit: {
            type: 'string',
            description:
              'Review changes introduced by this commit SHA (can combine with prompt).',
          },
          title: { type: 'string', description: 'Optional commit/review title.' },
          prompt: {
            type: 'string',
            description:
              'Optional custom review instructions / checklist (combinable with base, commit, or uncommitted: true).',
          },
          model: {
            type: 'string',
            description: `Optional model override (live default: "${defaultModel}").`,
          },
          reasoning_effort: {
            type: 'string',
            enum: ['low', 'medium', 'high', 'xhigh'],
          },
          gateway: { type: 'string', enum: ['default', 'magpie'] },
          background: { type: 'boolean' },
          webhook_url: { type: 'string' },
          disable_nested_mcp: {
            type: 'boolean',
            description:
              'Disable nested MCP servers during read-only review (default true; pass false to enable them).',
          },
          timeout_sec: { type: 'number' },
          on_timeout: {
            type: 'string',
            enum: ['detach', 'interrupt'],
          },
          verbose: { type: 'boolean' },
        },
      },
    },
    {
      name: 'codex_control',
      description:
        'Use `poll` for compact progress or results (supports single `session_id` or batch `session_ids` with `wait_mode: "any" | "all"`, disk recovery with orphan detection, and incremental `since_cursor`; recommend `wait_sec: 180`), `steer` to guide a running turn, `interrupt` to stop it, or `compact` to compress the thread. Sending `notifications/cancelled` for a poll with `wait_sec` ends only the wait (`poll_cancelled: true`).',
      inputSchema: {
        type: 'object',
        properties: {
          action: {
            type: 'string',
            enum: ['poll', 'steer', 'interrupt', 'compact'],
            description: 'Lifecycle action to perform.',
          },
          session_id: {
            type: 'string',
            description:
              'Thread ID returned by codex_exec / codex_review (required unless action="poll" with session_ids).',
          },
          session_ids: {
            type: 'array',
            items: { type: 'string' },
            minItems: 1,
            maxItems: MAX_BATCH_POLL_SESSIONS,
            description:
              'Batch poll 1–16 session IDs in a single call when action="poll".',
          },
          wait_mode: {
            type: 'string',
            enum: ['any', 'all'],
            description:
              'Batch poll wait mode when session_ids and wait_sec are provided: "any" (default, returns as soon as any session finishes or is already terminal) or "all".',
          },
          turn_id: {
            type: 'string',
            description: 'Optional explicit active turn ID for steer/interrupt.',
          },
          prompt: {
            type: 'string',
            description: 'Steering instruction (required when action="steer").',
          },
          wait_sec: {
            type: 'number',
            description:
              'Long-poll wait in seconds (1–300; recommend 180) when action="poll" and turn(s) are still inProgress.',
          },
          since_cursor: {
            type: 'number',
            description:
              'Optional `events_cursor` from a previous poll; returns only newer events (`seq > since_cursor`).',
          },
          verbose: {
            type: 'boolean',
            description:
              'Include full command history and file_changes arrays during poll/completion (default false).',
          },
          images: { type: 'array', items: { type: 'string' } },
          gateway: { type: 'string', enum: ['default', 'magpie'] },
        },
        required: ['action'],
      },
    },
    {
      name: 'codex_status',
      description:
        'Inspect Codex CLI version, daemon/app-server state, config defaults, active_turns recovery list, and (with detail="models"|"full") model catalogs. Defaults to lightweight detail="summary" without cold-spawning app-server.',
      inputSchema: {
        type: 'object',
        properties: {
          detail: {
            type: 'string',
            enum: ['summary', 'models', 'full'],
            description:
              'Detail level: "summary" (default, fast, no cold-spawn), "models" or "full" (includes gateway and app-server model lists).',
          },
          force_refresh: {
            type: 'boolean',
            description:
              'Bypass the TTL catalog cache and force a fresh fetch from gateways (implies full detail).',
          },
        },
      },
    },
  ];
}

function startConfigFileWatcher() {
  if (configWatcher) return;
  const dir = path.dirname(CODEX_CONFIG_FILE);
  const base = path.basename(CODEX_CONFIG_FILE);
  lastNotifiedConfigFingerprint = getConfigFingerprint();
  try {
    configWatcher = fs.watch(dir, (_ev, filename) => {
      if (filename && filename.toString() !== base) return;
      const next = getConfigFingerprint();
      if (next !== lastNotifiedConfigFingerprint) {
        lastNotifiedConfigFingerprint = next;
        const msg = {
          jsonrpc: '2.0',
          method: 'notifications/tools/list_changed',
        };
        for (const client of connectedClients) {
          client.send(msg);
        }
      }
    });
    configWatcher.on('error', () => {});
    configWatcher.unref?.();
  } catch {
    // non-fatal if ~/.codex does not exist yet
  }
}

// ─── Per-Client Multiplexed MCP Connection ────────────────────────────

export function createMcpConnection({
  send,
  onClose,
  defaultCwd = process.cwd(),
} = {}) {
  const clientId = nextClientSeq++;
  let closed = false;
  /** @type {Map<string | number, AbortController>} */
  const pendingRequestCancels = new Map();

  const safeSend = (msg) => {
    if (closed || typeof send !== 'function') return;
    try {
      send(msg);
    } catch {
      // client transport already closed
    }
  };

  const sendResult = (id, result) => {
    safeSend({ jsonrpc: '2.0', id, result });
  };

  const sendError = (id, code, message) => {
    safeSend({ jsonrpc: '2.0', id, error: { code, message } });
  };

  const clientCtx = {
    id: clientId,
    defaultCwd: defaultCwd ? path.resolve(String(defaultCwd)) : process.cwd(),
    clientNegotiatedTasksExtension: false,
    pendingRequestCancels,
    send: safeSend,
    emitProgress(progressToken, progress, message) {
      safeSend({
        jsonrpc: '2.0',
        method: 'notifications/progress',
        params: { progressToken, progress, message },
      });
    },
    close() {
      if (closed) return;
      closed = true;
      connectedClients.delete(clientCtx);
      for (const controller of pendingRequestCancels.values()) {
        try {
          controller.abort();
        } catch {
          // ignore
        }
      }
      pendingRequestCancels.clear();
      try {
        onClose?.();
      } catch {
        // ignore
      }
    },
    isClosed() {
      return closed;
    },
    async handleMessage(req) {
      if (closed || !req || typeof req !== 'object') return;
      const { id, method, params } = req;
      if (id === undefined || id === null) {
        if (method === 'codex-mcp/clientHello') {
          if (typeof params?.cwd === 'string' && params.cwd.trim()) {
            clientCtx.defaultCwd = path.resolve(params.cwd.trim());
          }
          return;
        }
        if (method === 'notifications/cancelled') {
          const requestId = params?.requestId;
          const controller = pendingRequestCancels.get(requestId);
          if (controller) {
            pendingRequestCancels.delete(requestId);
            controller.abort();
          }
        }
        return;
      }

      try {
        switch (method) {
          case 'initialize': {
            const clientVersion =
              typeof params?.protocolVersion === 'string'
                ? params.protocolVersion
                : '2024-11-05';
            clientCtx.clientNegotiatedTasksExtension =
              params?.capabilities?.extensions?.[MCP_TASK_EXTENSION_ID] !==
              undefined;
            startConfigFileWatcher();
            sendResult(id, {
              protocolVersion: clientVersion,
              capabilities: {
                tools: { listChanged: true },
                tasks: {
                  list: {},
                  cancel: {},
                  requests: {
                    tools: {
                      call: {},
                    },
                  },
                },
                extensions: {
                  [MCP_TASK_EXTENSION_ID]: {},
                },
              },
              serverInfo: { name: SERVER_NAME, version: SERVER_VERSION },
            });
            return;
          }
          case 'ping':
            sendResult(id, {});
            return;
          case 'tools/list':
            sendResult(id, { tools: buildTools() });
            return;
          case 'tasks/get':
            sendResult(id, handleTasksGet(params));
            return;
          case 'tasks/list':
            sendResult(id, handleTasksList());
            return;
          case 'tasks/result': {
            const controller = new AbortController();
            pendingRequestCancels.set(id, controller);
            try {
              const result = await handleTasksResult(params, {
                signal: controller.signal,
              });
              if (!controller.signal.aborted && result !== null) {
                sendResult(id, result);
              }
            } finally {
              if (pendingRequestCancels.get(id) === controller) {
                pendingRequestCancels.delete(id);
              }
            }
            return;
          }
          case 'tasks/cancel':
            sendResult(id, await handleTasksCancel(params));
            return;
          case 'tools/call': {
            const name = params?.name;
            const args = params?.arguments ?? {};
            const meta = params?._meta ?? {};
            const taskAugmentation = params?.task ?? null;
            if (name === 'codex_exec') {
              sendResult(
                id,
                await handleCodexExec(args, meta, clientCtx, taskAugmentation),
              );
            } else if (name === 'codex_resume') {
              sendResult(
                id,
                await handleCodexResume(args, meta, clientCtx, taskAugmentation),
              );
            } else if (name === 'codex_review') {
              sendResult(
                id,
                await handleCodexReview(args, meta, clientCtx, taskAugmentation),
              );
            } else if (name === 'codex_control') {
              const controller =
                typeof args.action === 'string' &&
                args.action.trim() === 'poll' &&
                Number(args.wait_sec) > 0
                  ? new AbortController()
                  : null;
              if (controller) pendingRequestCancels.set(id, controller);
              try {
                const result = await handleCodexControl(args, {
                  signal: controller?.signal,
                  clientCtx,
                });
                sendResult(id, result);
              } finally {
                if (
                  controller &&
                  pendingRequestCancels.get(id) === controller
                ) {
                  pendingRequestCancels.delete(id);
                }
              }
            } else if (name === 'codex_status') {
              sendResult(id, await handleCodexStatus(args));
            } else {
              sendError(id, -32601, `Unknown tool: ${String(name)}`);
            }
            return;
          }
          default:
            sendError(id, -32601, `Method not found: ${String(method)}`);
        }
      } catch (err) {
        const message = redactText(
          err instanceof Error ? err.message : String(err),
        );
        if (method === 'tools/call') {
          sendResult(id, {
            content: [
              {
                type: 'text',
                text: JSON.stringify({ ok: false, error: message }),
              },
            ],
            isError: true,
          });
        } else {
          const code = err instanceof JsonRpcError ? err.code : -32603;
          sendError(id, code, message);
        }
      }
    },
  };

  connectedClients.add(clientCtx);
  return clientCtx;
}

export function startCodexMcpServer({
  initialLines = [],
  existingRl = null,
} = {}) {
  setDaemonRuntimeInfo({
    mode: 'standalone',
    pid: process.pid,
    socket: null,
  });

  const conn = createMcpConnection({
    send: (msg) => {
      process.stdout.write(`${JSON.stringify(msg)}\n`);
    },
  });

  const dispatchLine = (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let parsed;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      return;
    }
    void conn.handleMessage(parsed);
  };

  const rl =
    existingRl ||
    readline.createInterface({
      input: process.stdin,
      crlfDelay: Infinity,
    });

  rl.on('line', dispatchLine);

  for (const line of initialLines) {
    dispatchLine(line);
  }

  let cleanedUp = false;
  const cleanup = () => {
    if (cleanedUp) return;
    cleanedUp = true;
    conn.close();
    shutdownServer('mcp_server_shutdown');
    process.exit(0);
  };
  process.stdout.on('error', cleanup);
  process.on('SIGTERM', cleanup);
  process.on('SIGINT', cleanup);
  rl.on('error', cleanup);
  rl.on('close', cleanup);
}

// Re-export for programmatic consumers/tests
export { appServerClients, countActiveTurns };
