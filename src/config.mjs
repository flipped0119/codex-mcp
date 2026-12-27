/**
 * Dynamic mtime-cached configuration, credential resolution, NO_PROXY
 * derivation, and secret redaction for codex-mcp.
 *
 * Zero hardcoded private IPs, paths, or provider names: everything is derived
 * dynamically from ~/.codex/config.toml and explicit environment variables.
 */
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export const SERVER_NAME = 'codex-mcp';
export const SERVER_VERSION = '2.3.0';
export const DEFAULT_TIMEOUT_SEC = 300;
export const MAX_TIMEOUT_SEC = 1800;
export const MAX_OUTPUT_CHARS = 60_000;
export const MAX_EVENTS_SUMMARY = 40;
export const MAX_RECENT_EVENTS = 25;
export const MAX_TRACKED_TURNS = 100;

export const CODEX_CONFIG_FILE =
  process.env.CODEX_MCP_CONFIG_FILE?.trim() ||
  path.join(os.homedir(), '.codex', 'config.toml');

export const MAGPIE_SETTINGS_FILE =
  process.env.CODEX_MCP_MAGPIE_SETTINGS?.trim() ||
  path.join(os.homedir(), '.config', 'magpie', 'settings.json');

export const MAGPIE_BASE_URL = (
  process.env.CODEX_MCP_MAGPIE_URL?.trim() || 'http://127.0.0.1:3425/v1'
).replace(/\/+$/, '');

export const STATE_RUNS_DIR =
  process.env.CODEX_MCP_STATE_DIR?.trim() ||
  path.join(os.homedir(), '.local', 'state', 'codex-mcp', 'runs');

export function resolveCodexBin(env = process.env) {
  const explicit = env.CODEX_MCP_BIN?.trim();
  if (explicit) return explicit;
  const candidates = [
    path.join(
      os.homedir(),
      '.local',
      'share',
      'fnm',
      'aliases',
      'default',
      'bin',
      'codex',
    ),
    '/opt/homebrew/bin/codex',
    '/usr/local/bin/codex',
    'codex',
  ];
  for (const candidate of candidates) {
    if (candidate === 'codex') return candidate;
    try {
      fs.accessSync(candidate, fs.constants.X_OK);
      if (fs.statSync(candidate).isFile()) return candidate;
    } catch {
      // try next
    }
  }
  return 'codex';
}

export const CODEX_BIN = resolveCodexBin();

// ─── mtime-cached file reader (avoids redundant sync reads on hot paths) ──

const fileCache = new Map();

function readCachedFile(filePath, parser = (s) => s) {
  if (!filePath) return null;
  let st;
  try {
    st = fs.statSync(filePath);
  } catch {
    fileCache.delete(filePath);
    return null;
  }
  const prev = fileCache.get(filePath);
  if (prev && prev.mtimeMs === st.mtimeMs && prev.size === st.size) {
    return prev.value;
  }
  try {
    const raw = fs.readFileSync(filePath, 'utf8');
    const value = parser(raw);
    fileCache.set(filePath, { mtimeMs: st.mtimeMs, size: st.size, value });
    return value;
  } catch {
    fileCache.delete(filePath);
    return null;
  }
}

export function clearConfigCaches() {
  fileCache.clear();
}

export function readTrimmedFile(filePath) {
  return readCachedFile(filePath, (raw) => {
    const t = raw.trim();
    return t.length > 0 ? t : null;
  });
}

function parseCodexTomlText(raw) {
  const pick = (re, text = raw) => re.exec(text)?.[1] ?? null;
  const modelProvider = pick(/^\s*model_provider\s*=\s*"([^"]+)"/m);
  const model = pick(/^\s*model\s*=\s*"([^"]+)"/m);
  const modelReasoningEffort = pick(
    /^\s*model_reasoning_effort\s*=\s*"([^"]+)"/m,
  );
  let baseUrl = null;
  let envKey = null;
  let wireApi = null;
  let remoteCompaction = null;
  if (modelProvider) {
    const escaped = modelProvider.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const sectionRe = new RegExp(
      `\\[model_providers\\.${escaped}\\]([\\s\\S]*?)(?=\\n\\[(?!model_providers\\.${escaped}\\.)|$)`,
    );
    const section = sectionRe.exec(raw)?.[1] ?? raw;
    baseUrl = pick(/^\s*base_url\s*=\s*"([^"]+)"/m, section);
    envKey = pick(/^\s*env_key\s*=\s*"([^"]+)"/m, section);
    wireApi = pick(/^\s*wire_api\s*=\s*"([^"]+)"/m, section);
    remoteCompaction = pick(/^\s*remote_compaction\s*=\s*"([^"]+)"/m, section);
  } else {
    baseUrl = pick(/^\s*base_url\s*=\s*"([^"]+)"/m);
    envKey = pick(/^\s*env_key\s*=\s*"([^"]+)"/m);
    wireApi = pick(/^\s*wire_api\s*=\s*"([^"]+)"/m);
    remoteCompaction = pick(/^\s*remote_compaction\s*=\s*"([^"]+)"/m);
  }
  return {
    model_provider: modelProvider,
    model,
    model_reasoning_effort: modelReasoningEffort,
    base_url: baseUrl,
    env_key: envKey,
    wire_api: wireApi,
    remote_compaction: remoteCompaction,
  };
}

/**
 * Dynamically read `~/.codex/config.toml` with mtime+size caching.
 * Changes to config.toml take effect immediately on the next call without
 * restarting the MCP server.
 */
export function parseDefaultCodexConfig(configFile = CODEX_CONFIG_FILE) {
  return readCachedFile(configFile, parseCodexTomlText);
}

export function getConfigFingerprint(configFile = CODEX_CONFIG_FILE) {
  try {
    const st = fs.statSync(configFile);
    return `${st.mtimeMs}:${st.size}`;
  } catch {
    return 'missing';
  }
}

export function readProviderApiKey(cfg = parseDefaultCodexConfig()) {
  const keyFile =
    process.env.CODEX_MCP_API_KEY_FILE?.trim() ||
    process.env.CODEX_MCP_CG_KEY_FILE?.trim() ||
    null;
  if (keyFile) {
    const fromFile = readTrimmedFile(keyFile);
    if (fromFile) return fromFile;
  }
  const envKeyName = cfg?.env_key?.trim();
  if (envKeyName && process.env[envKeyName]?.trim()) {
    return process.env[envKeyName].trim();
  }
  if (process.env.OPENAI_API_KEY?.trim()) {
    return process.env.OPENAI_API_KEY.trim();
  }
  return null;
}

export function readMagpieApiKey() {
  const fromEnv = process.env.MAGPIE_API_KEY?.trim();
  if (fromEnv) return fromEnv;
  return readCachedFile(MAGPIE_SETTINGS_FILE, (raw) => {
    try {
      const parsed = JSON.parse(raw);
      return typeof parsed?.lanKey === 'string' && parsed.lanKey.trim()
        ? parsed.lanKey.trim()
        : null;
    } catch {
      return null;
    }
  });
}

export function readWebhookSecret() {
  const file = process.env.CODEX_MCP_WEBHOOK_SECRET_FILE?.trim();
  if (file) return readTrimmedFile(file);
  return process.env.CODEX_MCP_WEBHOOK_SECRET?.trim() || null;
}

export function collectSecretsToRedact() {
  const secrets = [];
  const cfg = parseDefaultCodexConfig();
  const providerKey = readProviderApiKey(cfg);
  if (providerKey && providerKey.length >= 8) secrets.push(providerKey);
  const magpieKey = readMagpieApiKey();
  if (magpieKey && magpieKey.length >= 8) secrets.push(magpieKey);
  const webhookSecret = readWebhookSecret();
  if (webhookSecret && webhookSecret.length >= 8) secrets.push(webhookSecret);
  return secrets;
}

export function redactText(text, secrets = collectSecretsToRedact()) {
  if (!text) return '';
  let out = String(text);
  for (const secret of secrets) {
    if (secret && out.includes(secret)) {
      out = out.split(secret).join('[REDACTED]');
    }
  }
  return out;
}

export function truncateText(text, maxChars = MAX_OUTPUT_CHARS) {
  if (text.length <= maxChars) return text;
  const omitted = text.length - maxChars;
  return `${text.slice(0, maxChars)}\n\n...[truncated ${omitted} chars]`;
}

export function tomlString(value) {
  return JSON.stringify(String(value));
}

export function isLoopbackHostname(hostname) {
  const h = String(hostname || '').toLowerCase();
  return h === '127.0.0.1' || h === 'localhost' || h === '::1' || h === '[::1]';
}

function isLocalOrPrivateHost(hostname) {
  const h = String(hostname || '').toLowerCase();
  if (isLoopbackHostname(h)) return true;
  if (/^10\.\d+\.\d+\.\d+$/.test(h)) return true;
  if (/^192\.168\.\d+\.\d+$/.test(h)) return true;
  if (/^172\.(1[6-9]|2\d|3[0-1])\.\d+\.\d+$/.test(h)) return true;
  if (h.endsWith('.local')) return true;
  return false;
}

function extractHostname(rawUrl) {
  if (!rawUrl) return null;
  try {
    return new URL(rawUrl).hostname.toLowerCase();
  } catch {
    return null;
  }
}

export function validateDirectory(rawCwd, defaultCwd = process.cwd()) {
  const base = defaultCwd ? path.resolve(String(defaultCwd)) : process.cwd();
  const target = rawCwd ? path.resolve(base, String(rawCwd)) : base;
  let st;
  try {
    st = fs.statSync(target);
  } catch {
    throw new Error(`Working directory does not exist: ${target}`);
  }
  if (!st.isDirectory()) {
    throw new Error(`Working directory is not a directory: ${target}`);
  }
  return target;
}

export function clampTimeoutMs(rawSec) {
  const parsed = Number(rawSec);
  const sec =
    Number.isFinite(parsed) && parsed > 0
      ? Math.min(MAX_TIMEOUT_SEC, Math.max(10, Math.trunc(parsed)))
      : DEFAULT_TIMEOUT_SEC;
  return sec * 1000;
}

export function getIdleTtlMs() {
  const raw = process.env.CODEX_MCP_IDLE_TTL_SEC?.trim();
  if (raw === '0') return 0;
  const parsed = Number(raw);
  if (Number.isFinite(parsed) && parsed >= 30) {
    return Math.trunc(parsed) * 1000;
  }
  return 30 * 60 * 1000; // default 30 minutes idle auto-reclaim
}

export function getDaemonIdleTtlMs() {
  const raw = process.env.CODEX_MCP_DAEMON_IDLE_TTL_SEC?.trim();
  if (raw === '0') return 0;
  const parsed = Number(raw);
  if (Number.isFinite(parsed) && parsed >= 1) {
    return Math.trunc(parsed) * 1000;
  }
  return 3600 * 1000; // default 60 minutes daemon idle auto-exit
}

export function getMaxConcurrentTurns() {
  const parsed = Number(process.env.CODEX_MCP_MAX_CONCURRENT_TURNS);
  return Number.isFinite(parsed) && parsed >= 1 && parsed <= 64
    ? Math.trunc(parsed)
    : 8;
}

export function getCatalogTtlMs() {
  const parsed = Number(process.env.CODEX_MCP_CATALOG_TTL_SEC);
  return Number.isFinite(parsed) && parsed >= 10 && parsed <= 86400
    ? Math.trunc(parsed) * 1000
    : 5 * 60 * 1000; // default 5 minutes
}

export function buildChildEnv(gateway) {
  const env = { ...process.env };
  for (const key of Object.keys(env)) {
    if (
      key.startsWith('HAPPYCLAW_') ||
      key === 'CLAUDECODE' ||
      key === 'XPC_FLAGS'
    ) {
      delete env[key];
    }
  }
  const localBin = path.join(os.homedir(), '.local', 'bin');
  const extraDirs = [path.dirname(process.execPath), path.dirname(CODEX_BIN)];
  if (fs.existsSync(localBin)) {
    extraDirs.push(localBin);
  }
  const currentPath = env.PATH || '/usr/bin:/bin';
  env.PATH = [
    ...new Set([
      ...extraDirs,
      ...currentPath.split(path.delimiter).filter(Boolean),
    ]),
  ].join(path.delimiter);

  const cfg = parseDefaultCodexConfig();
  const noProxyEntries = new Set(
    (env.NO_PROXY || env.no_proxy || '')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean),
  );
  for (const host of ['127.0.0.1', 'localhost', '::1']) {
    noProxyEntries.add(host);
  }
  // Dynamically add any local/private hostnames from configured gateway URLs
  // so LAN gateways never bounce through an external HTTP proxy.
  for (const url of [
    cfg?.base_url,
    process.env.CODEX_MCP_UPSTREAM_URL,
    MAGPIE_BASE_URL,
  ]) {
    const host = extractHostname(url);
    if (host && isLocalOrPrivateHost(host)) {
      noProxyEntries.add(host);
    }
  }
  const noProxyValue = [...noProxyEntries].join(',');
  env.NO_PROXY = noProxyValue;
  env.no_proxy = noProxyValue;

  if (gateway === 'magpie') {
    const magpieKey = readMagpieApiKey();
    if (!magpieKey) {
      throw new Error(
        `Magpie gateway selected, but no key found in MAGPIE_API_KEY or ${MAGPIE_SETTINGS_FILE} (lanKey)`,
      );
    }
    env.MAGPIE_API_KEY = magpieKey;
  } else {
    const providerKey = readProviderApiKey(cfg);
    if (providerKey) {
      const targetEnvKey = cfg?.env_key?.trim() || 'OPENAI_API_KEY';
      env[targetEnvKey] = providerKey;
    }
  }
  return env;
}
