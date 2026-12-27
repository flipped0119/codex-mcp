/**
 * codex-mcp v2.2: Zero-dependency MCP stdio server backed by persistent native
 * OpenAI `codex app-server` (JSON-RPC 2.0 over stdio://).
 *
 * Capabilities:
 * - Native MCP Tasks Extension (`io.modelcontextprotocol/tasks`, 2026-07-28 / SEP-2663)
 * - Dynamic working directory loading across repos/worktrees on one warm app-server
 * - Dynamic model catalog & ~/.codex/config.toml mtime hot-reloading (+ list_changed)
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
  gatewayByThread,
  getAppServerClient,
  isThreadLoaded,
  latestTurnByThread,
  markThreadLoaded,
  pushRecentEvent,
  recentEventSummary,
  setProgressEmitter,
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
  readDiskLatest,
  resolveAndValidateWebhookUrl,
} from './persistence.mjs';
import { closeAllZstdRelays } from './zstd-relay.mjs';

const MCP_TASK_EXTENSION_ID = 'io.modelcontextprotocol/tasks';
const MCP_TASK_TTL_MS = 30 * 60 * 1000;
const MCP_TASK_POLL_INTERVAL_MS = 2000;

/** @type {Map<string, { taskId: string, createdAt: string, lastUpdatedAt: string, rec: any }>} */
const mcpTasksById = new Map();
/** @type {Map<string | number, AbortController>} */
const pendingRequestCancels = new Map();
let clientNegotiatedTasksExtension = false;
let configWatcher = null;
let lastNotifiedConfigFingerprint = null;

function sendMessage(msg) {
  process.stdout.write(`${JSON.stringify(msg)}\n`);
}

function sendResult(id, result) {
  sendMessage({ jsonrpc: '2.0', id, result });
}

function sendError(id, code, message) {
  sendMessage({ jsonrpc: '2.0', id, error: { code, message } });
}

setProgressEmitter((progressToken, progress, message) => {
  sendMessage({
    jsonrpc: '2.0',
    method: 'notifications/progress',
    params: { progressToken, progress, message },
  });
});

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
    content: [{ type: 'text', text: JSON.stringify(payload, null, 2) }],
    isError: !payload.ok,
  };
}

function assertConcurrencyCapacity() {
  const max = getMaxConcurrentTurns();
  const active = countActiveTurns();
  if (active >= max) {
    throw new Error(
      `Too many concurrent Codex turns (${active}/${max}); wait for one to finish or interrupt an active turn via codex_control`,
    );
  }
}

// ─── MCP Tasks Extension (io.modelcontextprotocol/tasks, 2026-07-28) ──

function clientSupportsMcpTasks(meta) {
  const perReq =
    meta?.['io.modelcontextprotocol/clientCapabilities']?.extensions?.[
      MCP_TASK_EXTENSION_ID
    ];
  return perReq !== undefined || clientNegotiatedTasksExtension;
}

function mapTurnStatusToMcpTaskStatus(turnStatus) {
  if (turnStatus === 'inProgress') return 'working';
  if (turnStatus === 'interrupted') return 'cancelled';
  if (turnStatus === 'failed') return 'failed';
  return 'completed';
}

function createMcpTaskHandle(rec) {
  const taskId = crypto.randomBytes(18).toString('base64url');
  rec.taskId = taskId;
  const entry = {
    taskId,
    createdAt: rec.createdAt,
    lastUpdatedAt: rec.lastUpdatedAt,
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
  return {
    resultType: 'task',
    taskId,
    status: 'working',
    createdAt: entry.createdAt,
    lastUpdatedAt: entry.lastUpdatedAt,
    ttlMs: MCP_TASK_TTL_MS,
    pollIntervalMs: MCP_TASK_POLL_INTERVAL_MS,
    statusMessage: `Codex ${rec.model || 'default'} running (session_id=${rec.threadId})`,
  };
}

function formatBackgroundStartResult(rec, meta) {
  if (clientSupportsMcpTasks(meta)) {
    return createMcpTaskHandle(rec);
  }
  return formatTurnPayload(rec, { isBackgroundStart: true });
}

function syncTaskUpdated(rec, iso) {
  if (rec.taskId && mcpTasksById.has(rec.taskId)) {
    mcpTasksById.get(rec.taskId).lastUpdatedAt = iso;
  }
}

function handleTasksGet(params) {
  const taskId = typeof params?.taskId === 'string' ? params.taskId.trim() : '';
  const entry = taskId ? mcpTasksById.get(taskId) : null;
  if (!entry) {
    throw new Error(`Unknown MCP taskId: ${taskId}`);
  }
  const { rec } = entry;
  const status = mapTurnStatusToMcpTaskStatus(rec.status);
  const lastEv = rec.recentEvents.at(-1)?.event;
  const base = {
    taskId: entry.taskId,
    status,
    createdAt: entry.createdAt,
    lastUpdatedAt: rec.lastUpdatedAt,
    ttlMs: MCP_TASK_TTL_MS,
    pollIntervalMs: MCP_TASK_POLL_INTERVAL_MS,
    statusMessage:
      status === 'working'
        ? lastEv
          ? `Codex working: ${redactText(lastEv).slice(0, 160)}`
          : `Codex ${rec.model || 'default'} working (session_id=${rec.threadId})`
        : `Codex ${status} (${rec.durationMs ?? 0}ms, session_id=${rec.threadId})`,
  };
  if (status === 'working') return base;
  return { ...base, result: formatTurnPayload(rec) };
}

async function handleTasksCancel(params) {
  const taskId = typeof params?.taskId === 'string' ? params.taskId.trim() : '';
  const entry = taskId ? mcpTasksById.get(taskId) : null;
  if (!entry) return {};
  const { rec } = entry;
  if (rec.status === 'inProgress') {
    try {
      const client = await getAppServerClient(rec.gateway);
      await client.request('turn/interrupt', {
        threadId: rec.threadId,
        turnId: rec.turnId,
      });
    } catch {
      // cooperative cancel: best-effort
    }
  }
  return {};
}

async function waitForTurnOrTimeout(client, rec, timeoutMs) {
  let timer;
  const result = await Promise.race([
    rec.donePromise.then(() => ({ timedOut: false })),
    new Promise((resolve) => {
      timer = setTimeout(() => resolve({ timedOut: true }), timeoutMs);
      timer.unref();
    }),
  ]);
  clearTimeout(timer);
  if (result.timedOut && rec.status === 'inProgress') {
    await client
      .request('turn/interrupt', {
        threadId: rec.threadId,
        turnId: rec.turnId,
      })
      .catch(() => {});
  }
  return result.timedOut;
}

// ─── Tool Handlers ────────────────────────────────────────────────────

async function handleCodexExec(params, meta) {
  const prompt = typeof params?.prompt === 'string' ? params.prompt.trim() : '';
  if (!prompt) {
    throw new Error('`prompt` is required and must be a non-empty string');
  }
  assertConcurrencyCapacity();
  const cwd = validateDirectory(params.cwd);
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
  const background = params.background === true;
  const webhookUrl = resolveAndValidateWebhookUrl(params.webhook_url);
  const timeoutMs = clampTimeoutMs(params.timeout_sec);

  const client = await getAppServerClient(gateway, {
    disableNestedMcp: params.disable_nested_mcp === true,
  });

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
  markThreadLoaded(gateway, threadId);

  const turnRes = await client.request('turn/start', {
    threadId,
    input: buildUserInput(prompt, params.images, cwd),
    cwd,
    approvalPolicy: 'never',
    ...(model ? { model } : {}),
    ...(effort ? { effort } : {}),
  });
  const turnId = turnRes?.turn?.id;
  if (!turnId) {
    throw new Error('codex app-server turn/start did not return turn.id');
  }

  const rec = createTurnRecord({
    threadId,
    turnId,
    gateway,
    model: model || threadRes.model || null,
    reasoningEffort: effort || threadRes.reasoningEffort || null,
    cwd,
    progressToken: background ? null : meta?.progressToken,
    webhookUrl,
    onTaskUpdated: syncTaskUpdated,
  });
  client.registerTurn(rec);

  if (background) return formatBackgroundStartResult(rec, meta);
  const timedOut = await waitForTurnOrTimeout(client, rec, timeoutMs);
  return formatTurnPayload(rec, { timedOut });
}

async function handleCodexResume(params, meta) {
  const threadId =
    typeof params?.session_id === 'string' ? params.session_id.trim() : '';
  const prompt = typeof params?.prompt === 'string' ? params.prompt.trim() : '';
  if (!threadId) {
    throw new Error('`session_id` (from a prior codex_exec call) is required');
  }
  if (!prompt) {
    throw new Error('`prompt` is required and must be a non-empty string');
  }
  assertConcurrencyCapacity();
  const cwd = validateDirectory(params.cwd);
  const gateway =
    params.gateway === 'magpie'
      ? 'magpie'
      : params.gateway === 'default'
        ? 'default'
        : gatewayByThread.get(threadId) || 'default';
  const model =
    typeof params.model === 'string' && params.model.trim()
      ? params.model.trim()
      : null;
  const effort =
    typeof params.reasoning_effort === 'string' &&
    ['low', 'medium', 'high', 'xhigh'].includes(params.reasoning_effort.trim())
      ? params.reasoning_effort.trim()
      : null;
  const background = params.background === true;
  const webhookUrl = resolveAndValidateWebhookUrl(params.webhook_url);
  const timeoutMs = clampTimeoutMs(params.timeout_sec);

  const client = await getAppServerClient(gateway, {
    disableNestedMcp: params.disable_nested_mcp === true,
  });

  let resumedModel = null;
  let resumedEffort = null;
  if (!isThreadLoaded(gateway, threadId)) {
    const resumeRes = await client.request('thread/resume', {
      threadId,
      cwd,
      approvalPolicy: 'never',
      excludeTurns: true,
      ...(model ? { model } : {}),
    });
    resumedModel = resumeRes?.model ?? null;
    resumedEffort = resumeRes?.reasoningEffort ?? null;
    markThreadLoaded(gateway, threadId);
  } else {
    const prev = latestTurnByThread.get(threadId);
    resumedModel = prev?.model ?? null;
    resumedEffort = prev?.reasoningEffort ?? null;
  }

  const turnRes = await client.request('turn/start', {
    threadId,
    input: buildUserInput(prompt, params.images, cwd),
    cwd,
    approvalPolicy: 'never',
    ...(model ? { model } : {}),
    ...(effort ? { effort } : {}),
  });
  const turnId = turnRes?.turn?.id;
  if (!turnId) {
    throw new Error('codex app-server turn/start did not return turn.id');
  }

  const rec = createTurnRecord({
    threadId,
    turnId,
    gateway,
    model: model || resumedModel,
    reasoningEffort: effort || resumedEffort,
    cwd,
    progressToken: background ? null : meta?.progressToken,
    webhookUrl,
    onTaskUpdated: syncTaskUpdated,
  });
  client.registerTurn(rec);

  if (background) return formatBackgroundStartResult(rec, meta);
  const timedOut = await waitForTurnOrTimeout(client, rec, timeoutMs);
  return formatTurnPayload(rec, { timedOut });
}

async function handleCodexReview(params, meta) {
  assertConcurrencyCapacity();
  const cwd = validateDirectory(params?.cwd);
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
  const background = params?.background === true;
  const webhookUrl = resolveAndValidateWebhookUrl(params?.webhook_url);
  const timeoutMs = clampTimeoutMs(params?.timeout_sec);

  const base = typeof params?.base === 'string' ? params.base.trim() : '';
  const commit = typeof params?.commit === 'string' ? params.commit.trim() : '';
  const title = typeof params?.title === 'string' ? params.title.trim() : '';
  const prompt = typeof params?.prompt === 'string' ? params.prompt.trim() : '';

  let target;
  if (commit) {
    target = { type: 'commit', sha: commit, title: title || null };
  } else if (base) {
    target = { type: 'baseBranch', branch: base };
  } else if (prompt) {
    target = { type: 'custom', instructions: prompt };
  } else {
    target = { type: 'uncommittedChanges' };
  }

  const client = await getAppServerClient(gateway, {
    disableNestedMcp: params?.disable_nested_mcp === true,
  });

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
  markThreadLoaded(gateway, threadId);

  const reviewRes = await client.request('review/start', {
    threadId,
    target,
    delivery: 'inline',
  });
  const reviewThreadId = reviewRes?.reviewThreadId || threadId;
  const turnId = reviewRes?.turn?.id;
  if (!turnId) {
    throw new Error('codex app-server review/start did not return turn.id');
  }

  const rec = createTurnRecord({
    threadId: reviewThreadId,
    turnId,
    gateway,
    model: model || threadRes.model || null,
    reasoningEffort: effort || threadRes.reasoningEffort || null,
    cwd,
    progressToken: background ? null : meta?.progressToken,
    webhookUrl,
    onTaskUpdated: syncTaskUpdated,
  });
  client.registerTurn(rec);

  if (background) return formatBackgroundStartResult(rec, meta);
  const timedOut = await waitForTurnOrTimeout(client, rec, timeoutMs);
  return formatTurnPayload(rec, { timedOut });
}

async function handleCodexControl(params, { signal } = {}) {
  const action = typeof params?.action === 'string' ? params.action.trim() : '';
  const threadId =
    typeof params?.session_id === 'string' ? params.session_id.trim() : '';
  if (!threadId) {
    throw new Error('`session_id` is required');
  }

  const rec = latestTurnByThread.get(threadId) || null;
  const gateway =
    params.gateway === 'magpie'
      ? 'magpie'
      : params.gateway === 'default'
        ? 'default'
        : rec?.gateway || gatewayByThread.get(threadId) || 'default';

  if (action === 'poll') {
    if (!rec) {
      const fromDisk = readDiskLatest(threadId);
      if (fromDisk) {
        return {
          content: [
            {
              type: 'text',
              text: JSON.stringify(
                { ...fromDisk, restored_from_disk: true },
                null,
                2,
              ),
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
        signal?.removeEventListener('abort', onAbort);
      }
    }
    return formatTurnPayload(rec, {
      pollCancelled: signal?.aborted,
      isBackgroundStart: rec.status === 'inProgress',
    });
  }

  const client = await getAppServerClient(gateway);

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
      input: buildUserInput(prompt, params.images, rec?.cwd || process.cwd()),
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
    if (!isThreadLoaded(gateway, threadId)) {
      await client.request('thread/resume', {
        threadId,
        approvalPolicy: 'never',
        excludeTurns: true,
      });
      markThreadLoaded(gateway, threadId);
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

function getCodexCliVersion() {
  return new Promise((resolve) => {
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
  });
}

async function handleCodexStatus(params = {}) {
  const forceRefresh = params?.force_refresh === true;
  const configSummary = parseDefaultCodexConfig();
  const effectiveDefaultUrl =
    process.env.CODEX_MCP_UPSTREAM_URL?.trim() ||
    configSummary?.base_url ||
    null;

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

  const [codexVersion, appServerInfo, magpieInfo, defaultInfo] =
    await Promise.all([
      getCodexCliVersion(),
      appServerModelsPromise,
      discoverMagpieModels({ forceRefresh }),
      discoverDefaultGatewayModels(effectiveDefaultUrl, { forceRefresh }),
    ]);

  const now = Date.now();
  const activeTurns = [...latestTurnByThread.values()]
    .filter((t) => t.status === 'inProgress')
    .map((t) => {
      const elapsedMs = Math.max(0, now - t.startedAt);
      return {
        session_id: t.threadId,
        turn_id: t.turnId,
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
    codex_bin: CODEX_BIN,
    codex_version: codexVersion,
    default_config: configSummary,
    app_server: appServerInfo,
    active_turns: activeTurns,
    keys: {
      provider_key_present: Boolean(readProviderApiKey(configSummary)),
      magpie_key_present: Boolean(readMagpieApiKey()),
    },
    gateways: {
      default: {
        base_url: effectiveDefaultUrl,
        ...defaultInfo,
      },
      magpie: {
        base_url: MAGPIE_BASE_URL,
        ...magpieInfo,
      },
    },
  };
  return {
    content: [{ type: 'text', text: JSON.stringify(status, null, 2) }],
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
      description: `Run a coding, debugging, refactoring, or research task via persistent native OpenAI \`codex app-server\` (zero cold-start, dynamic cwd across repos/worktrees, native harness/AGENTS.md/remote_compaction; default model=${defaultModel}, effort=${defaultEffort}). Supports sync wait or \`background: true\` (native MCP Tasks 2026-07-28 when supported, else codex_control poll). Returns \`session_id\` for multi-turn \`codex_resume\`.`,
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
            description: `Optional model override (live default from ~/.codex/config.toml: "${defaultModel}"; call \`codex_status\` to discover available models).`,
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
              'When true, starts asynchronously. Returns a native MCP Task handle (io.modelcontextprotocol/tasks) when supported by the client so hosts like Claude Code auto-track and wake up on completion, or falls back to session_id + codex_control(poll).',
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
        },
        required: ['prompt'],
      },
    },
    {
      name: 'codex_resume',
      description:
        'Continue a previous native Codex thread by `session_id` on the persistent `codex app-server` (preserving full thread context and remote compaction). Supports sync or `background: true`.',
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
        },
        required: ['session_id', 'prompt'],
      },
    },
    {
      name: 'codex_review',
      description: `Run a read-only native Codex code review via \`codex app-server\` \`review/start\` (live default model=${defaultModel}) against uncommitted changes, a base branch, a commit SHA, or custom instructions. Supports sync or \`background: true\`.`,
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
              'Review staged, unstaged, and untracked changes (default when base/commit/prompt are omitted).',
          },
          base: {
            type: 'string',
            description: 'Review diff against this base branch (e.g. "main").',
          },
          commit: {
            type: 'string',
            description: 'Review changes introduced by this commit SHA.',
          },
          title: { type: 'string', description: 'Optional commit/review title.' },
          prompt: {
            type: 'string',
            description: 'Optional custom review instructions / checklist.',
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
          disable_nested_mcp: { type: 'boolean' },
          timeout_sec: { type: 'number' },
        },
      },
    },
    {
      name: 'codex_control',
      description:
        'Use `poll` for progress or results (including disk recovery), `steer` to guide a running turn, `interrupt` to stop it, or `compact` to compress the thread. Sending `notifications/cancelled` for a poll with `wait_sec` ends only the wait (`poll_cancelled: true`). The turn keeps running for `steer` or another `poll`.',
      inputSchema: {
        type: 'object',
        properties: {
          action: {
            type: 'string',
            enum: ['poll', 'steer', 'interrupt', 'compact'],
            description: 'Lifecycle action to perform on `session_id`.',
          },
          session_id: {
            type: 'string',
            description: 'Thread ID returned by codex_exec / codex_review.',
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
              'Optional long-poll wait in seconds (1–300) when action="poll" and turn is still inProgress.',
          },
          images: { type: 'array', items: { type: 'string' } },
          gateway: { type: 'string', enum: ['default', 'magpie'] },
        },
        required: ['action', 'session_id'],
      },
    },
    {
      name: 'codex_status',
      description:
        'Inspect Codex CLI version, app-server state, config defaults and model catalogs. Recover ongoing turns after interruptions or context compaction via `active_turns` (session_id, turn_id, cwd, gateway, model, reasoning_effort, started_at, elapsed_sec, recent_events).',
      inputSchema: {
        type: 'object',
        properties: {
          force_refresh: {
            type: 'boolean',
            description:
              'Bypass the TTL catalog cache and force a fresh fetch from gateways.',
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
        sendMessage({
          jsonrpc: '2.0',
          method: 'notifications/tools/list_changed',
        });
      }
    });
    configWatcher.on('error', () => {});
    configWatcher.unref?.();
  } catch {
    // non-fatal if ~/.codex does not exist yet
  }
}

async function handleRequest(req) {
  const { id, method, params } = req;
  if (id === undefined || id === null) {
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
        clientNegotiatedTasksExtension =
          params?.capabilities?.extensions?.[MCP_TASK_EXTENSION_ID] !==
          undefined;
        startConfigFileWatcher();
        sendResult(id, {
          protocolVersion: clientVersion,
          capabilities: {
            tools: { listChanged: true },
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
      case 'tasks/cancel':
        sendResult(id, await handleTasksCancel(params));
        return;
      case 'tools/call': {
        const name = params?.name;
        const args = params?.arguments ?? {};
        const meta = params?._meta ?? {};
        if (name === 'codex_exec') {
          sendResult(id, await handleCodexExec(args, meta));
        } else if (name === 'codex_resume') {
          sendResult(id, await handleCodexResume(args, meta));
        } else if (name === 'codex_review') {
          sendResult(id, await handleCodexReview(args, meta));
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
            });
            sendResult(id, result);
          } finally {
            if (controller && pendingRequestCancels.get(id) === controller) {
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
    const message = redactText(err instanceof Error ? err.message : String(err));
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
      sendError(id, -32603, message);
    }
  }
}

export function startCodexMcpServer() {
  const rl = readline.createInterface({
    input: process.stdin,
    crlfDelay: Infinity,
  });

  rl.on('line', (line) => {
    const trimmed = line.trim();
    if (!trimmed) return;
    let parsed;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      return;
    }
    void handleRequest(parsed);
  });

  const cleanup = () => {
    if (configWatcher) {
      try {
        configWatcher.close();
      } catch {
        // ignore
      }
      configWatcher = null;
    }
    closeAllAppServers();
    closeAllZstdRelays();
    process.exit(0);
  };
  process.on('SIGTERM', cleanup);
  process.on('SIGINT', cleanup);
  rl.on('close', cleanup);
}

// Re-export for programmatic consumers/tests
export { appServerClients };
