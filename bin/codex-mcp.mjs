#!/usr/bin/env node
import { runDaemonProxy, shouldUseDaemonMode } from '../src/daemon.mjs';
import { startCodexMcpServer } from '../src/server.mjs';

if (shouldUseDaemonMode(process.argv, process.env)) {
  void runDaemonProxy();
} else {
  startCodexMcpServer();
}
