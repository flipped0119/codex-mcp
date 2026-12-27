/**
 * Dynamic model catalog loader with TTL caching and hash-based change detection:
 * - Default gateway `/models` discovery (filtered for Codex/Responses models)
 * - Magpie `/v1/codex/models` discovery + cached `model_catalog_json` file
 *   generation for Codex app-server
 */
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

import {
  getCatalogTtlMs,
  MAGPIE_BASE_URL,
  parseDefaultCodexConfig,
  readMagpieApiKey,
  readProviderApiKey,
} from './config.mjs';

const defaultCatalogCache = { key: null, expiresAt: 0, value: null };
const magpieCatalogCache = {
  expiresAt: 0,
  value: null,
  rawJson: null,
  hash: null,
};

async function fetchJsonWithTimeout(url, headers = {}, timeoutMs = 4000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, { headers, signal: controller.signal });
    const text = await res.text();
    let json = null;
    try {
      json = JSON.parse(text);
    } catch {
      json = null;
    }
    return { reachable: true, status: res.status, text, json };
  } catch (err) {
    return {
      reachable: false,
      error: err instanceof Error ? err.message : String(err),
      text: '',
      json: null,
    };
  } finally {
    clearTimeout(timer);
  }
}

export function isCodexTextModelId(id) {
  if (typeof id !== 'string' || !id) return false;
  if (/image|video|tts|whisper|embed|moderation|audio/i.test(id)) return false;
  return /^(gpt|codex|o[1-9])/i.test(id);
}

export async function discoverDefaultGatewayModels(
  baseUrl,
  { forceRefresh = false } = {},
) {
  if (!baseUrl) {
    return { reachable: false, error: 'no upstream base_url configured' };
  }
  const normalized = baseUrl.replace(/\/+$/, '');
  const now = Date.now();
  if (
    !forceRefresh &&
    defaultCatalogCache.key === normalized &&
    defaultCatalogCache.value &&
    now < defaultCatalogCache.expiresAt
  ) {
    return { ...defaultCatalogCache.value, cached: true };
  }

  const cfg = parseDefaultCodexConfig();
  const key = readProviderApiKey(cfg);
  const headers = key ? { Authorization: `Bearer ${key}` } : {};
  const res = await fetchJsonWithTimeout(`${normalized}/models`, headers);
  if (!res.reachable) {
    return { reachable: false, error: res.error };
  }
  const rawList = Array.isArray(res.json?.data) ? res.json.data : [];
  const allIds = rawList
    .map((m) => (typeof m?.id === 'string' ? m.id : null))
    .filter(Boolean);
  const value = {
    reachable: true,
    status: res.status,
    total_models: allIds.length,
    codex_models: allIds.filter(isCodexTextModelId).sort(),
  };
  defaultCatalogCache.key = normalized;
  defaultCatalogCache.value = value;
  defaultCatalogCache.expiresAt = now + getCatalogTtlMs();
  return value;
}

export async function discoverMagpieModels({ forceRefresh = false } = {}) {
  const now = Date.now();
  if (
    !forceRefresh &&
    magpieCatalogCache.value &&
    now < magpieCatalogCache.expiresAt
  ) {
    return {
      ...magpieCatalogCache.value,
      catalog_hash: magpieCatalogCache.hash,
      cached: true,
    };
  }

  const key = readMagpieApiKey();
  const headers = key ? { Authorization: `Bearer ${key}` } : {};
  const res = await fetchJsonWithTimeout(
    `${MAGPIE_BASE_URL}/codex/models`,
    headers,
  );
  if (!res.reachable) {
    return { reachable: false, error: res.error };
  }
  const rawModels = Array.isArray(res.json?.models) ? res.json.models : [];
  const models = rawModels
    .filter(
      (m) =>
        typeof m?.slug === 'string' && !/image|video|nano-banana/i.test(m.slug),
    )
    .map((m) => ({
      slug: m.slug,
      display_name: m.display_name || m.slug,
      default_reasoning_level: m.default_reasoning_level ?? null,
      supported_reasoning_levels: Array.isArray(m.supported_reasoning_levels)
        ? m.supported_reasoning_levels
            .map((r) => (typeof r === 'string' ? r : r?.effort ?? null))
            .filter(Boolean)
        : [],
    }));
  const hash =
    rawModels.length > 0
      ? crypto.createHash('sha256').update(res.text).digest('hex').slice(0, 16)
      : null;
  const value = {
    reachable: true,
    status: res.status,
    total_models: rawModels.length,
    models,
  };
  magpieCatalogCache.value = value;
  magpieCatalogCache.rawJson = rawModels.length > 0 ? res.text : null;
  magpieCatalogCache.hash = hash;
  magpieCatalogCache.expiresAt = now + getCatalogTtlMs();
  return { ...value, catalog_hash: hash };
}

/**
 * Materialize the latest Magpie Codex catalog to a 0600 JSON file for
 * `codex app-server`'s `model_catalog_json`, reusing the TTL cache and
 * returning the content hash so callers detect catalog updates cleanly.
 */
export async function ensureMagpieCatalogFile(
  tmpDir,
  { forceRefresh = false } = {},
) {
  await discoverMagpieModels({ forceRefresh });
  if (!magpieCatalogCache.rawJson) {
    return { path: null, hash: null };
  }
  const catalogPath = path.join(tmpDir, 'magpie-codex-models.json');
  const tmpFile = `${catalogPath}.tmp`;
  fs.writeFileSync(tmpFile, magpieCatalogCache.rawJson, { mode: 0o600 });
  fs.renameSync(tmpFile, catalogPath);
  return { path: catalogPath, hash: magpieCatalogCache.hash };
}

export function clearCatalogCaches() {
  defaultCatalogCache.key = null;
  defaultCatalogCache.expiresAt = 0;
  defaultCatalogCache.value = null;
  magpieCatalogCache.expiresAt = 0;
  magpieCatalogCache.value = null;
  magpieCatalogCache.rawJson = null;
  magpieCatalogCache.hash = null;
}
