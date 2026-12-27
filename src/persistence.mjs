/**
 * Async serialized disk event persistence + SSRF-safe HMAC-SHA256 webhook
 * delivery for codex-mcp.
 *
 * Non-blocking: disk appends and atomic latest snapshots are queued onto
 * `fs.promises` per session so high-frequency stream events never block the
 * JSON-RPC event loop.
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

import {
  collectSecretsToRedact,
  isLoopbackHostname,
  readWebhookSecret,
  redactText,
  STATE_RUNS_DIR,
} from './config.mjs';

const SAFE_SESSION_ID_RE = /^[A-Za-z0-9._-]{1,128}$/;
const EVENT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;

let stateDirInitialized = false;
let tmpSeq = 0;
const writeQueues = new Map();

function getStateRunsDir() {
  return process.env.CODEX_MCP_STATE_DIR?.trim() || STATE_RUNS_DIR;
}

function ensureStateRunsDir() {
  const dir = getStateRunsDir();
  if (stateDirInitialized && fs.existsSync(dir)) return dir;
  try {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    stateDirInitialized = true;
    // Non-blocking background retention sweep for files older than 7 days.
    void fs.promises
      .readdir(dir)
      .then(async (entries) => {
        const cutoff = Date.now() - EVENT_RETENTION_MS;
        for (const entry of entries) {
          const full = path.join(dir, entry);
          try {
            const st = await fs.promises.stat(full);
            if (st.isFile() && st.mtimeMs < cutoff) {
              await fs.promises.unlink(full);
            }
          } catch {
            // ignore
          }
        }
      })
      .catch(() => {});
  } catch {
    // non-fatal
  }
  return dir;
}

export function statePathsForSession(sessionId) {
  if (!SAFE_SESSION_ID_RE.test(String(sessionId || ''))) return null;
  const dir = getStateRunsDir();
  return {
    ndjson: path.join(dir, `${sessionId}.ndjson`),
    latest: path.join(dir, `${sessionId}.latest.json`),
  };
}

function enqueueSessionWrite(sessionId, task) {
  const prev = writeQueues.get(sessionId) || Promise.resolve();
  const next = prev
    .then(task)
    .catch(() => {})
    .finally(() => {
      if (writeQueues.get(sessionId) === next) {
        writeQueues.delete(sessionId);
      }
    });
  writeQueues.set(sessionId, next);
  return next;
}

export function appendDiskEvent(sessionId, eventObj) {
  const paths = statePathsForSession(sessionId);
  if (!paths) return Promise.resolve();
  const secrets = collectSecretsToRedact();
  const line = redactText(
    JSON.stringify({ ts: new Date().toISOString(), ...eventObj }),
    secrets,
  );
  return enqueueSessionWrite(sessionId, async () => {
    ensureStateRunsDir();
    await fs.promises.appendFile(paths.ndjson, `${line}\n`, { mode: 0o600 });
  });
}

export function isProcessAlive(pid) {
  const n = Number(pid);
  if (!Number.isInteger(n) || n <= 0) return false;
  try {
    process.kill(n, 0);
    return true;
  } catch (err) {
    return err?.code === 'EPERM';
  }
}

export function writeDiskLatest(sessionId, payloadObj) {
  const paths = statePathsForSession(sessionId);
  if (!paths) return Promise.resolve();
  const secrets = collectSecretsToRedact();
  const body = redactText(JSON.stringify(payloadObj, null, 2), secrets);
  return enqueueSessionWrite(sessionId, async () => {
    ensureStateRunsDir();
    const tmp = `${paths.latest}.${process.pid}.${Date.now()}.${++tmpSeq}.tmp`;
    try {
      await fs.promises.writeFile(tmp, `${body}\n`, { mode: 0o600 });
      await fs.promises.rename(tmp, paths.latest);
    } catch (err) {
      try {
        await fs.promises.unlink(tmp);
      } catch {
        // ignore
      }
      throw err;
    }
  });
}

export function writeDiskLatestSync(sessionId, payloadObj) {
  const paths = statePathsForSession(sessionId);
  if (!paths) return;
  const secrets = collectSecretsToRedact();
  const body = redactText(JSON.stringify(payloadObj, null, 2), secrets);
  let tmp = null;
  try {
    ensureStateRunsDir();
    tmp = `${paths.latest}.${process.pid}.${Date.now()}.${++tmpSeq}.tmp`;
    fs.writeFileSync(tmp, `${body}\n`, { mode: 0o600 });
    fs.renameSync(tmp, paths.latest);
  } catch {
    if (tmp) {
      try {
        fs.unlinkSync(tmp);
      } catch {
        // ignore
      }
    }
  }
}

export function hasPendingWrite(sessionId) {
  return writeQueues.has(sessionId);
}

export function readDiskLatest(sessionId) {
  const paths = statePathsForSession(sessionId);
  if (!paths) return null;
  try {
    return JSON.parse(fs.readFileSync(paths.latest, 'utf8'));
  } catch {
    return null;
  }
}

export async function flushSessionPersistence(sessionId) {
  const pending = writeQueues.get(sessionId);
  if (pending) await pending;
}

function allowedWebhookHosts() {
  const hosts = new Set();
  const raw = process.env.CODEX_MCP_WEBHOOK_ALLOW_HOSTS || '';
  for (const item of raw.split(',')) {
    const trimmed = item.trim().toLowerCase();
    if (trimmed) hosts.add(trimmed);
  }
  const defaultUrl = process.env.CODEX_MCP_DEFAULT_WEBHOOK_URL?.trim();
  if (defaultUrl) {
    try {
      hosts.add(new URL(defaultUrl).hostname.toLowerCase());
    } catch {
      // ignore invalid default
    }
  }
  return hosts;
}

export function resolveAndValidateWebhookUrl(rawUrl) {
  const candidate =
    typeof rawUrl === 'string' && rawUrl.trim()
      ? rawUrl.trim()
      : process.env.CODEX_MCP_DEFAULT_WEBHOOK_URL?.trim() || null;
  if (!candidate) return null;
  let parsed;
  try {
    parsed = new URL(candidate);
  } catch {
    throw new Error(`Invalid webhook_url: ${candidate}`);
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error('webhook_url must use http:// or https://');
  }
  const host = parsed.hostname.toLowerCase();
  const allowed = allowedWebhookHosts();
  if (!isLoopbackHostname(host) && !allowed.has(host)) {
    throw new Error(
      `webhook_url host "${host}" is not allowed (allow loopback or set CODEX_MCP_WEBHOOK_ALLOW_HOSTS)`,
    );
  }
  return parsed.toString();
}

export async function deliverWebhookCallback(rec, payloadObj) {
  if (!rec.webhookUrl) return null;
  const secrets = collectSecretsToRedact();
  const body = redactText(
    JSON.stringify({
      event: `turn.${rec.status}`,
      sent_at: new Date().toISOString(),
      ...payloadObj,
    }),
    secrets,
  );
  const headers = {
    'Content-Type': 'application/json',
    'X-Codex-Event': `turn.${rec.status}`,
    'X-Codex-Session-Id': rec.threadId,
    'X-Codex-Turn-Id': rec.turnId,
  };
  const secret = readWebhookSecret();
  if (secret) {
    const sig = crypto.createHmac('sha256', secret).update(body).digest('hex');
    headers['X-Codex-Signature-256'] = `sha256=${sig}`;
  }

  let lastResult = null;
  for (let attempt = 1; attempt <= 2; attempt += 1) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 10_000);
    try {
      const res = await fetch(rec.webhookUrl, {
        method: 'POST',
        headers,
        body,
        signal: controller.signal,
      });
      clearTimeout(timer);
      lastResult = { ok: res.ok, status: res.status, attempts: attempt };
      if (res.ok || res.status < 500) break;
    } catch (err) {
      clearTimeout(timer);
      lastResult = {
        ok: false,
        error: err instanceof Error ? err.message : String(err),
        attempts: attempt,
      };
    }
    if (attempt < 2) {
      await new Promise((r) => setTimeout(r, 800));
    }
  }
  rec.webhookDelivery = lastResult;
  void appendDiskEvent(rec.threadId, {
    type: 'webhook_delivery',
    turn_id: rec.turnId,
    delivery: lastResult,
  });
  return lastResult;
}
