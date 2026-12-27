/**
 * Pooled, non-blocking loopback HTTP-to-upstream zstd request-body relay.
 *
 * Performance optimizations:
 * - Persistent keep-alive http.Agent / https.Agent pools (60s keep-alive,
 *   16 max sockets) eliminate per-turn TCP + TLS handshakes.
 * - Async `zlib.zstdCompress` offloads compression of large JSON payloads to
 *   libuv worker threads so the MCP stdio event loop stays responsive.
 * - Streams upstream SSE / chunked responses directly with zero buffering.
 */
import http from 'node:http';
import https from 'node:https';
import { promisify } from 'node:util';
import zlib from 'node:zlib';

const zstdCompressAsync =
  typeof zlib.zstdCompress === 'function'
    ? promisify(zlib.zstdCompress)
    : null;

const ZSTD_MIN_BYTES = 4096;
const ZSTD_LEVEL = 3;

const relaysByOrigin = new Map();

async function maybeCompressBody(rawBody, method, headers) {
  if (
    !zstdCompressAsync ||
    !rawBody ||
    rawBody.length < ZSTD_MIN_BYTES ||
    headers['content-encoding'] ||
    (method !== 'POST' && method !== 'PUT')
  ) {
    return rawBody;
  }
  const compressed = await zstdCompressAsync(rawBody, {
    params: { [zlib.constants.ZSTD_c_compressionLevel]: ZSTD_LEVEL },
  });
  headers['content-encoding'] = 'zstd';
  return compressed;
}

export async function ensureZstdRelayForBaseUrl(upstreamBaseUrl) {
  if (!zstdCompressAsync) return null;
  let parsed;
  try {
    parsed = new URL(upstreamBaseUrl);
  } catch {
    return null;
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return null;

  const originKey = parsed.origin;
  const basePath = parsed.pathname.replace(/\/+$/, '');
  const existing = relaysByOrigin.get(originKey);
  if (existing) {
    return `http://127.0.0.1:${existing.port}${basePath}`;
  }

  const isHttps = parsed.protocol === 'https:';
  const transport = isHttps ? https : http;
  const agent = new transport.Agent({
    keepAlive: true,
    keepAliveMsecs: 60_000,
    maxSockets: 16,
    maxFreeSockets: 4,
  });

  const server = http.createServer((req, res) => {
    const chunks = [];
    let aborted = false;
    req.on('data', (c) => chunks.push(c));
    req.on('aborted', () => {
      aborted = true;
    });
    req.on('end', () => {
      if (aborted) return;
      void (async () => {
        try {
          const rawBody = chunks.length > 0 ? Buffer.concat(chunks) : null;
          const headers = { ...req.headers };
          headers.host = parsed.host;
          delete headers['content-length'];
          delete headers['transfer-encoding'];
          delete headers['connection'];

          const method = (req.method || 'GET').toUpperCase();
          const sendBody = await maybeCompressBody(rawBody, method, headers);
          if (sendBody) {
            headers['content-length'] = String(sendBody.length);
          }

          const upstreamReq = transport.request(
            {
              protocol: parsed.protocol,
              hostname: parsed.hostname,
              port: parsed.port || (isHttps ? 443 : 80),
              method,
              path: req.url || '/',
              headers,
              agent,
            },
            (upstreamRes) => {
              res.writeHead(upstreamRes.statusCode || 502, upstreamRes.headers);
              upstreamRes.pipe(res);
            },
          );
          upstreamReq.on('error', (err) => {
            if (!res.headersSent) {
              res.writeHead(502, { 'content-type': 'application/json' });
              res.end(
                JSON.stringify({
                  error: `codex-mcp relay error: ${err.message}`,
                }),
              );
            } else {
              res.destroy();
            }
          });
          res.on('close', () => {
            if (!res.writableEnded) upstreamReq.destroy();
          });
          if (sendBody) upstreamReq.write(sendBody);
          upstreamReq.end();
        } catch (err) {
          if (!res.headersSent) {
            res.writeHead(500, { 'content-type': 'application/json' });
            res.end(
              JSON.stringify({
                error: `codex-mcp relay compression error: ${err instanceof Error ? err.message : String(err)}`,
              }),
            );
          }
        }
      })();
    });
  });

  server.keepAliveTimeout = 65_000;
  server.headersTimeout = 66_000;

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => resolve());
  });
  server.unref();
  const addr = server.address();
  const port = typeof addr === 'object' && addr ? addr.port : 0;
  relaysByOrigin.set(originKey, { server, agent, port });
  return `http://127.0.0.1:${port}${basePath}`;
}

export function closeAllZstdRelays() {
  for (const { server, agent } of relaysByOrigin.values()) {
    try {
      agent.destroy();
    } catch {
      // ignore
    }
    try {
      server.close();
    } catch {
      // ignore
    }
  }
  relaysByOrigin.clear();
}
