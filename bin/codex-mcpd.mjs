#!/usr/bin/env node
import {
  resolveDaemonSocketPath,
  startCodexMcpDaemon,
} from '../src/daemon.mjs';

function parseSocketArg(argv) {
  const idx = argv.indexOf('--socket');
  if (idx !== -1 && typeof argv[idx + 1] === 'string' && argv[idx + 1].trim()) {
    return argv[idx + 1].trim();
  }
  return resolveDaemonSocketPath();
}

startCodexMcpDaemon({ socketPath: parseSocketArg(process.argv.slice(2)) }).catch(
  () => {
    process.exit(1);
  },
);
