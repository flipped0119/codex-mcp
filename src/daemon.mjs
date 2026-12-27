/**
 * Shared local Unix-socket daemon (`codex-mcpd`) and transparent stdio proxy
 * for codex-mcp.
 *
 * Allows multiple concurrent MCP clients (e.g. parallel agent workers) with
 * identical configuration profiles to multiplex onto a single warm
 * `codex app-server` instance while keeping per-client request IDs, cancel
 * scopes, and progress notifications strictly isolated.
 */
import { spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';

import { countActiveTurns } from './app-server.mjs';
import {
  CODEX_CONFIG_FILE,
  getDaemonIdleTtlMs,
  parseDefaultCodexConfig,
  resolveCodexBin,
  SERVER_VERSION,
  STATE_RUNS_DIR,
} from './config.mjs';
import { isProcessAlive } from './persistence.mjs';
import {
  createMcpConnection,
  getConnectedClientCount,
  setDaemonRuntimeInfo,
  shutdownServer,
  startCodexMcpServer,
} from './server.mjs';

const MAX_SUN_PATH_BYTES = 96;
const LOCK_STALE_MS = 10_000;
const DEFAULT_CONNECT_TIMEOUT_MS = 5000;

const DEFAULT_DAEMON_SCRIPT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  'bin',
  'codex-mcpd.mjs',
);

function shortSecretHash(value) {
  const trimmed = typeof value === 'string' ? value.trim() : '';
  if (!trimmed) return '';
  return crypto.createHash('sha256').update(trimmed).digest('hex').slice(0, 12);
}

export function shouldUseDaemonMode(argv = process.argv, env = process.env) {
  if (process.platform === 'win32') return false;
  if (env.CODEX_MCP_DAEMON === '0' || env.CODEX_MCP_DAEMON === 'false') {
    return false;
  }
  if (env.CODEX_MCP_STANDALONE === '1' || env.CODEX_MCP_STANDALONE === 'true') {
    return false;
  }
  if (Array.isArray(argv) && argv.includes('--standalone')) {
    return false;
  }
  return true;
}

export function computeDaemonProfileHash(env = process.env) {
  const codexBin = resolveCodexBin(env);
  const configFile =
    env.CODEX_MCP_CONFIG_FILE?.trim() || CODEX_CONFIG_FILE;
  const stateRunsDir =
    env.CODEX_MCP_STATE_DIR?.trim() || STATE_RUNS_DIR;
  const cfg = parseDefaultCodexConfig(configFile);
  const providerEnvKeyName = cfg?.env_key?.trim() || '';
  const providerInlineKey = providerEnvKeyName
    ? env[providerEnvKeyName]
    : '';

  const fingerprint = JSON.stringify({
    v: SERVER_VERSION,
    codexBin,
    configFile,
    stateRunsDir,
    upstreamUrl: env.CODEX_MCP_UPSTREAM_URL?.trim() || '',
    apiKeyFile:
      env.CODEX_MCP_API_KEY_FILE?.trim() ||
      env.CODEX_MCP_CG_KEY_FILE?.trim() ||
      '',
    disableZstdRelay: env.CODEX_MCP_DISABLE_ZSTD_RELAY?.trim() || '',
    magpieUrl: env.CODEX_MCP_MAGPIE_URL?.trim() || '',
    magpieSettings: env.CODEX_MCP_MAGPIE_SETTINGS?.trim() || '',
    maxConcurrentTurns: env.CODEX_MCP_MAX_CONCURRENT_TURNS?.trim() || '',
    webhookAllowHosts: env.CODEX_MCP_WEBHOOK_ALLOW_HOSTS?.trim() || '',
    webhookSecretFile: env.CODEX_MCP_WEBHOOK_SECRET_FILE?.trim() || '',
    webhookSecretHash: shortSecretHash(env.CODEX_MCP_WEBHOOK_SECRET),
    defaultWebhookUrl: env.CODEX_MCP_DEFAULT_WEBHOOK_URL?.trim() || '',
    idleTtlSec: env.CODEX_MCP_IDLE_TTL_SEC?.trim() || '',
    daemonIdleTtlSec: env.CODEX_MCP_DAEMON_IDLE_TTL_SEC?.trim() || '',
    openaiKeyHash: shortSecretHash(env.OPENAI_API_KEY),
    providerEnvKeyName,
    providerKeyHash: shortSecretHash(providerInlineKey),
    magpieKeyHash: shortSecretHash(env.MAGPIE_API_KEY),
  });

  return crypto
    .createHash('sha256')
    .update(fingerprint)
    .digest('hex')
    .slice(0, 12);
}

function isSharedTmpDir(dirPath) {
  const resolved = path.resolve(dirPath);
  const candidates = new Set(['/tmp', '/var/tmp', path.resolve(os.tmpdir())]);
  for (const p of ['/tmp', '/var/tmp', os.tmpdir()]) {
    try {
      candidates.add(fs.realpathSync(p));
    } catch {
      // ignore
    }
  }
  return candidates.has(resolved);
}

export function resolveDaemonSocketPath(env = process.env) {
  const hash = computeDaemonProfileHash(env);
  const stateRunsDir = env.CODEX_MCP_STATE_DIR?.trim() || STATE_RUNS_DIR;
  const uid =
    typeof process.getuid === 'function' ? String(process.getuid()) : 'u';
  let baseDir =
    env.CODEX_MCP_DAEMON_DIR?.trim() || path.dirname(stateRunsDir);
  if (isSharedTmpDir(baseDir)) {
    baseDir = path.join(baseDir, `cmcp-${uid}`);
  }
  const candidate = path.join(baseDir, `daemon-${hash}.sock`);
  if (Buffer.byteLength(candidate, 'utf8') <= MAX_SUN_PATH_BYTES) {
    return candidate;
  }
  const tmpFallback = path.join(os.tmpdir(), `cmcp-${uid}`, `d-${hash}.sock`);
  if (Buffer.byteLength(tmpFallback, 'utf8') <= MAX_SUN_PATH_BYTES) {
    return tmpFallback;
  }
  return path.join('/tmp', `cmcp-${uid}`, `d-${hash}.sock`);
}

export function ensurePrivateDir(dirPath) {
  const resolved = path.resolve(dirPath);
  if (isSharedTmpDir(resolved)) {
    throw new Error(
      `Refusing to use shared temporary directory directly for daemon sockets: ${resolved}`,
    );
  }
  try {
    const pre = fs.lstatSync(resolved);
    if (pre.isSymbolicLink()) {
      throw new Error(`Refusing symlink daemon directory: ${resolved}`);
    }
    if (!pre.isDirectory()) {
      throw new Error(`Daemon socket path is not a directory: ${resolved}`);
    }
  } catch (err) {
    if (err?.code !== 'ENOENT') {
      throw err;
    }
    fs.mkdirSync(resolved, { recursive: true, mode: 0o700 });
  }

  let st = fs.lstatSync(resolved);
  if (st.isSymbolicLink() || !st.isDirectory()) {
    throw new Error(`Unsafe daemon directory: ${resolved}`);
  }
  const myUid =
    typeof process.getuid === 'function' ? process.getuid() : null;
  if (myUid !== null && st.uid !== myUid) {
    throw new Error(
      `Daemon directory ${resolved} is owned by uid ${st.uid}, expected ${myUid}`,
    );
  }
  if ((st.mode & 0o077) !== 0) {
    fs.chmodSync(resolved, 0o700);
    st = fs.lstatSync(resolved);
  }
  if (st.isSymbolicLink() || !st.isDirectory()) {
    throw new Error(`Unsafe daemon directory after chmod: ${resolved}`);
  }
  if (myUid !== null && st.uid !== myUid) {
    throw new Error(
      `Daemon directory ${resolved} ownership changed unexpectedly`,
    );
  }
  if ((st.mode & 0o077) !== 0) {
    throw new Error(
      `Daemon directory ${resolved} permissions are too permissive (${(st.mode & 0o777).toString(8)})`,
    );
  }
}

function sleep(ms) {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

function tryConnectSocket(socketPath, timeoutMs = 1500) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const sock = net.createConnection(socketPath);
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      sock.destroy();
      const err = new Error(`Timed out connecting to daemon socket ${socketPath}`);
      err.code = 'ETIMEDOUT';
      reject(err);
    }, timeoutMs);
    timer.unref?.();

    const onConnect = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.removeListener('error', onError);
      resolve(sock);
    };
    const onError = (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.removeListener('connect', onConnect);
      sock.destroy();
      reject(err);
    };
    sock.once('connect', onConnect);
    sock.once('error', onError);
  });
}

function isLockStale(lockPath) {
  try {
    const raw = fs.readFileSync(lockPath, 'utf8');
    const parsed = JSON.parse(raw);
    const pid = Number(parsed?.pid);
    const ts = Number(parsed?.ts);
    if (Number.isInteger(pid) && pid > 0 && !isProcessAlive(pid)) {
      return true;
    }
    if (Number.isFinite(ts) && Date.now() - ts > LOCK_STALE_MS) {
      return true;
    }
    return false;
  } catch {
    try {
      const st = fs.statSync(lockPath);
      return Date.now() - st.mtimeMs > LOCK_STALE_MS;
    } catch {
      return true;
    }
  }
}

function writeExclusiveLockFile(targetPath, payload) {
  const fd = fs.openSync(targetPath, 'wx', 0o600);
  try {
    fs.writeFileSync(fd, JSON.stringify(payload), 'utf8');
  } finally {
    fs.closeSync(fd);
  }
}

export function tryAcquireLock(lockPath) {
  const token = crypto.randomBytes(16).toString('hex');
  try {
    writeExclusiveLockFile(lockPath, {
      pid: process.pid,
      ts: Date.now(),
      token,
    });
    return token;
  } catch (err) {
    if (err?.code !== 'EEXIST') return null;
  }

  if (!isLockStale(lockPath)) return null;

  // Serialize stale lock reclamation via a separate atomic reclaim mutex so two
  // contenders cannot unlink each other's newly acquired lock.
  const reclaimPath = `${lockPath}.reclaim`;
  const reclaimToken = crypto.randomBytes(12).toString('hex');
  let acquiredReclaim = false;
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      writeExclusiveLockFile(reclaimPath, {
        pid: process.pid,
        ts: Date.now(),
        token: reclaimToken,
      });
      acquiredReclaim = true;
      break;
    } catch (err) {
      if (err?.code === 'EEXIST' && attempt === 0 && isLockStale(reclaimPath)) {
        const staleReclaim = `${reclaimPath}.stale.${process.pid}.${crypto.randomBytes(6).toString('hex')}`;
        try {
          fs.renameSync(reclaimPath, staleReclaim);
          fs.unlinkSync(staleReclaim);
        } catch {
          // another contender already cleaned it
        }
        continue;
      }
      return null;
    }
  }
  if (!acquiredReclaim) return null;

  try {
    // Re-check staleness inside the reclaim critical section.
    if (!isLockStale(lockPath)) {
      return null;
    }
    const stalePath = `${lockPath}.stale.${process.pid}.${crypto.randomBytes(6).toString('hex')}`;
    try {
      fs.renameSync(lockPath, stalePath);
    } catch {
      return null;
    }
    try {
      fs.unlinkSync(stalePath);
    } catch {
      // ignore
    }
    try {
      writeExclusiveLockFile(lockPath, {
        pid: process.pid,
        ts: Date.now(),
        token,
      });
      return token;
    } catch {
      return null;
    }
  } finally {
    releaseLock(reclaimPath, reclaimToken);
  }
}

export function releaseLock(lockPath, token) {
  try {
    if (token) {
      const raw = fs.readFileSync(lockPath, 'utf8');
      const parsed = JSON.parse(raw);
      if (parsed?.token !== token || Number(parsed?.pid) !== process.pid) {
        return;
      }
    }
    fs.unlinkSync(lockPath);
  } catch {
    // ignore
  }
}

export async function connectOrSpawnDaemon({
  socketPath = resolveDaemonSocketPath(),
  daemonScriptPath = DEFAULT_DAEMON_SCRIPT,
  connectTimeoutMs = DEFAULT_CONNECT_TIMEOUT_MS,
  env = process.env,
} = {}) {
  ensurePrivateDir(path.dirname(socketPath));

  // Fast path: daemon already running.
  try {
    return await tryConnectSocket(socketPath, 1500);
  } catch (err) {
    if (err?.code !== 'ENOENT' && err?.code !== 'ECONNREFUSED') {
      throw err;
    }
  }

  const lockPath = `${socketPath}.lock`;
  const deadline = Date.now() + connectTimeoutMs;
  let backoffMs = 35;

  while (Date.now() < deadline) {
    const lockToken = tryAcquireLock(lockPath);
    if (lockToken) {
      try {
        // Re-check in case another client finished spawning right before lock.
        try {
          return await tryConnectSocket(socketPath, 1000);
        } catch (err) {
          if (err?.code !== 'ENOENT' && err?.code !== 'ECONNREFUSED') {
            throw err;
          }
        }

        // Remove dead socket file before spawning a fresh daemon.
        try {
          const st = fs.lstatSync(socketPath);
          if (st.isSocket()) {
            fs.unlinkSync(socketPath);
          }
        } catch {
          // ignore
        }

        const child = spawn(
          process.execPath,
          [daemonScriptPath, '--socket', socketPath],
          {
            detached: true,
            stdio: 'ignore',
            env,
          },
        );
        let spawnError = null;
        let childExited = false;
        child.on('error', (err) => {
          spawnError = err;
        });
        child.on('exit', () => {
          childExited = true;
        });
        child.unref();

        let waitMs = 30;
        while (Date.now() < deadline) {
          if (spawnError) throw spawnError;
          await sleep(waitMs);
          try {
            return await tryConnectSocket(socketPath, 1000);
          } catch (err) {
            if (err?.code !== 'ENOENT' && err?.code !== 'ECONNREFUSED') {
              throw err;
            }
          }
          if (childExited) {
            throw new Error(`codex-mcpd exited before listening on ${socketPath}`);
          }
          waitMs = Math.min(150, Math.round(waitMs * 1.4));
        }
        throw new Error(`Timed out waiting for codex-mcpd at ${socketPath}`);
      } finally {
        releaseLock(lockPath, lockToken);
      }
    }

    // Another process holds the spawn lock; wait briefly and try connecting.
    await sleep(backoffMs);
    backoffMs = Math.min(150, Math.round(backoffMs * 1.4));
    try {
      return await tryConnectSocket(socketPath, 1000);
    } catch (err) {
      if (err?.code !== 'ENOENT' && err?.code !== 'ECONNREFUSED') {
        throw err;
      }
    }
  }

  throw new Error(`Timed out connecting to codex-mcpd at ${socketPath}`);
}

export async function runDaemonProxy({
  socketPath = resolveDaemonSocketPath(),
  daemonScriptPath = DEFAULT_DAEMON_SCRIPT,
} = {}) {
  let sock;
  try {
    sock = await connectOrSpawnDaemon({ socketPath, daemonScriptPath });
  } catch {
    // Graceful fallback: never break the caller if daemon spawn/connect fails.
    startCodexMcpServer();
    return;
  }

  const stdinRl = readline.createInterface({
    input: process.stdin,
    crlfDelay: Infinity,
  });

  let activeSock = null;
  let activeSockRl = null;
  let receivedAnyResponse = false;
  let retried = false;
  let stdinClosed = false;
  let fellBackToStandalone = false;
  let exiting = false;
  let bufferedBytes = 0;
  const bufferedInitialLines = [];
  const MAX_BUFFERED_INITIAL_LINES = 16;
  const MAX_BUFFERED_INITIAL_BYTES = 256 * 1024;

  const sendClientHello = (targetSock) => {
    if (!targetSock.destroyed && targetSock.writable) {
      targetSock.write(
        `${JSON.stringify({
          jsonrpc: '2.0',
          method: 'codex-mcp/clientHello',
          params: { cwd: process.cwd() },
        })}\n`,
      );
    }
  };

  const exitAfterStdoutDrain = (code = 0) => {
    process.exitCode = code;
    if (!process.stdout.destroyed && process.stdout.writableLength > 0) {
      const forceTimer = setTimeout(() => process.exit(code), 500);
      forceTimer.unref?.();
      process.stdout.once('drain', () => {
        clearTimeout(forceTimer);
        process.exit(code);
      });
    } else {
      process.exit(code);
    }
  };

  const finish = (code = 0) => {
    if (exiting || fellBackToStandalone) return;
    exiting = true;
    try {
      stdinRl.close();
    } catch {
      // ignore
    }
    try {
      activeSockRl?.close();
    } catch {
      // ignore
    }
    try {
      activeSock?.destroy();
    } catch {
      // ignore
    }
    exitAfterStdoutDrain(code);
  };

  const handleDisconnect = async (disconnectedSock) => {
    if (exiting || fellBackToStandalone || activeSock !== disconnectedSock) {
      return;
    }
    try {
      activeSockRl?.close();
    } catch {
      // ignore
    }
    try {
      disconnectedSock.destroy();
    } catch {
      // ignore
    }

    const fallbackToStandalone = () => {
      if (exiting || fellBackToStandalone) return;
      fellBackToStandalone = true;
      activeSock = null;
      activeSockRl = null;
      stdinRl.removeAllListeners('line');
      stdinRl.removeAllListeners('close');
      stdinRl.removeAllListeners('error');
      startCodexMcpServer({
        initialLines: bufferedInitialLines.slice(),
        existingRl: stdinRl,
      });
    };

    // If the daemon closed before answering our initial handshake (e.g. idle
    // timeout race on startup), retry connecting once, then fall back to standalone.
    if (!receivedAnyResponse && !stdinClosed) {
      if (!retried) {
        retried = true;
        activeSock = null;
        activeSockRl = null;
        await sleep(30);
        if (exiting || stdinClosed || fellBackToStandalone) {
          finish(0);
          return;
        }
        try {
          const nextSock = await connectOrSpawnDaemon({
            socketPath,
            daemonScriptPath,
          });
          if (exiting || stdinClosed || fellBackToStandalone) {
            nextSock.destroy();
            finish(0);
            return;
          }
          attachSocket(nextSock, true);
          return;
        } catch {
          fallbackToStandalone();
          return;
        }
      }
      fallbackToStandalone();
      return;
    }

    finish(0);
  };

  const attachSocket = (targetSock, replayBuffered = false) => {
    activeSock = targetSock;
    const sockRl = readline.createInterface({
      input: targetSock,
      crlfDelay: Infinity,
    });
    activeSockRl = sockRl;

    const onDisconnect = () => {
      void handleDisconnect(targetSock);
    };
    sockRl.on('error', onDisconnect);
    sockRl.on('close', onDisconnect);
    targetSock.on('error', onDisconnect);

    sockRl.on('line', (line) => {
      if (activeSock !== targetSock) return;
      if (!line.trim()) return;
      receivedAnyResponse = true;
      bufferedInitialLines.length = 0;
      bufferedBytes = 0;
      if (!process.stdout.destroyed && process.stdout.writable) {
        process.stdout.write(`${line}\n`);
      }
    });

    sendClientHello(targetSock);
    if (replayBuffered) {
      for (const line of bufferedInitialLines) {
        if (!targetSock.destroyed && targetSock.writable) {
          targetSock.write(`${line}\n`);
        }
      }
    }
  };

  attachSocket(sock, false);
  stdinRl.on('error', () => finish(0));

  stdinRl.on('line', (line) => {
    if (!line.trim()) return;
    if (
      !receivedAnyResponse &&
      bufferedInitialLines.length < MAX_BUFFERED_INITIAL_LINES &&
      bufferedBytes + line.length <= MAX_BUFFERED_INITIAL_BYTES
    ) {
      bufferedInitialLines.push(line);
      bufferedBytes += line.length;
    }
    if (activeSock && !activeSock.destroyed && activeSock.writable) {
      activeSock.write(`${line}\n`);
    }
  });

  stdinRl.on('close', () => {
    stdinClosed = true;
    if (activeSock && !activeSock.destroyed) {
      try {
        activeSock.end();
      } catch {
        // ignore
      }
    }
    const exitTimer = setTimeout(() => finish(0), 500);
    exitTimer.unref?.();
  });

  process.stdout.on('error', () => finish(0));
  process.on('SIGTERM', () => finish(0));
  process.on('SIGINT', () => finish(0));
}

export async function startCodexMcpDaemon({
  socketPath = resolveDaemonSocketPath(),
} = {}) {
  ensurePrivateDir(path.dirname(socketPath));

  // Probe before unlinking: if a live daemon already owns socketPath, exit cleanly
  // without touching its socket.
  try {
    const liveSock = await tryConnectSocket(socketPath, 500);
    liveSock.destroy();
    process.exit(0);
    return null;
  } catch (err) {
    if (err?.code === 'ECONNREFUSED') {
      try {
        const st = fs.lstatSync(socketPath);
        if (st.isSocket()) {
          fs.unlinkSync(socketPath);
        }
      } catch {
        // ignore
      }
    } else if (err?.code !== 'ENOENT') {
      // Unexpected error (e.g. EACCES/ETIMEDOUT): do not blindly unlink
      process.exit(1);
      return null;
    }
  }

  setDaemonRuntimeInfo({
    mode: 'daemon',
    pid: process.pid,
    socket: socketPath,
  });

  const openSockets = new Set();
  let idleTimer = null;
  let idleSince = null;
  let idleClosing = false;
  let shuttingDown = false;
  let listenSucceeded = false;
  let boundIno = null;

  const scheduleIdleCheck = () => {
    if (shuttingDown) return;
    if (idleTimer) {
      clearTimeout(idleTimer);
      idleTimer = null;
    }
    const ttlMs = getDaemonIdleTtlMs();
    if (!ttlMs) return;

    const clients = getConnectedClientCount();
    const activeTurns = countActiveTurns();
    if (idleClosing) {
      if (clients === 0 && openSockets.size === 0 && activeTurns === 0) {
        shutdown('daemon_idle_timeout');
        return;
      }
      const pollMs = Math.max(100, Math.min(ttlMs, 2000));
      idleTimer = setTimeout(() => {
        idleTimer = null;
        scheduleIdleCheck();
      }, pollMs);
      idleTimer.unref?.();
      return;
    }

    if (clients > 0 || activeTurns > 0) {
      idleSince = null;
      if (clients === 0 && activeTurns > 0) {
        // Re-check periodically until active background turns finish.
        const pollMs = Math.max(200, Math.min(ttlMs, 5000));
        idleTimer = setTimeout(() => {
          idleTimer = null;
          scheduleIdleCheck();
        }, pollMs);
        idleTimer.unref?.();
      }
      return;
    }

    if (idleSince === null) {
      idleSince = Date.now();
    }
    const elapsed = Date.now() - idleSince;
    if (elapsed >= ttlMs) {
      beginIdleShutdown();
      return;
    }
    const remaining = Math.max(50, ttlMs - elapsed);
    idleTimer = setTimeout(() => {
      idleTimer = null;
      scheduleIdleCheck();
    }, remaining);
    idleTimer.unref?.();
  };

  const beginIdleShutdown = () => {
    if (shuttingDown || idleClosing) return;
    // Defer one poll tick so any connection already accepted in the kernel
    // backlog gets delivered to 'connection' before we close the listener.
    const checkTimer = setTimeout(() => {
      if (shuttingDown || idleClosing) return;
      server.getConnections((err, count) => {
        if (shuttingDown || idleClosing) return;
        const activeConns = !err && Number.isFinite(count) ? count : 0;
        if (
          activeConns > 0 ||
          openSockets.size > 0 ||
          getConnectedClientCount() > 0 ||
          countActiveTurns() > 0
        ) {
          idleSince = null;
          scheduleIdleCheck();
          return;
        }
        idleClosing = true;
        try {
          server.close(() => {
            if (shuttingDown) return;
            if (
              openSockets.size === 0 &&
              getConnectedClientCount() === 0 &&
              countActiveTurns() === 0
            ) {
              shutdown('daemon_idle_timeout');
            } else {
              scheduleIdleCheck();
            }
          });
        } catch {
          shutdown('daemon_idle_timeout');
        }
      });
    }, 25);
    checkTimer.unref?.();
  };

  const server = net.createServer((socket) => {
    openSockets.add(socket);
    idleSince = null;
    if (idleTimer) {
      clearTimeout(idleTimer);
      idleTimer = null;
    }

    const conn = createMcpConnection({
      send: (msg) => {
        if (!socket.destroyed && socket.writable) {
          socket.write(`${JSON.stringify(msg)}\n`);
        }
      },
      onClose: () => {
        openSockets.delete(socket);
        scheduleIdleCheck();
      },
    });

    const rl = readline.createInterface({
      input: socket,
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
      void conn.handleMessage(parsed);
    });

    const cleanupSocket = () => {
      try {
        rl.close();
      } catch {
        // ignore
      }
      conn.close();
    };
    rl.on('close', cleanupSocket);
    rl.on('error', cleanupSocket);
    socket.on('close', cleanupSocket);
    socket.on('error', cleanupSocket);
  });

  const shutdown = (reason = 'mcp_server_shutdown') => {
    if (shuttingDown) return;
    shuttingDown = true;
    if (idleTimer) {
      clearTimeout(idleTimer);
      idleTimer = null;
    }
    shutdownServer(reason);
    for (const sock of openSockets) {
      try {
        sock.destroy();
      } catch {
        // ignore
      }
    }
    openSockets.clear();
    try {
      server.close();
    } catch {
      // ignore
    }
    if (listenSucceeded && boundIno !== null) {
      try {
        const st = fs.lstatSync(socketPath);
        if (st.ino === boundIno) {
          fs.unlinkSync(socketPath);
        }
      } catch {
        // ignore
      }
    }
    process.exit(0);
  };

  let umaskRestored = false;
  const prevUmask = process.umask(0o077);
  const restoreUmask = () => {
    if (umaskRestored) return;
    umaskRestored = true;
    process.umask(prevUmask);
  };

  server.on('error', () => {
    restoreUmask();
    shutdown('daemon_socket_error');
  });

  try {
    server.listen(socketPath, () => {
      restoreUmask();
      try {
        fs.chmodSync(socketPath, 0o600);
        boundIno = fs.lstatSync(socketPath).ino;
        listenSucceeded = true;
      } catch {
        shutdown('daemon_socket_error');
        return;
      }
      scheduleIdleCheck();
    });
  } catch {
    restoreUmask();
    shutdown('daemon_socket_error');
  }

  process.on('SIGTERM', () => shutdown('mcp_server_shutdown'));
  process.on('SIGINT', () => shutdown('mcp_server_shutdown'));

  return { server, socketPath, shutdown };
}
