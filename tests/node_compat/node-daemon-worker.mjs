#!/usr/bin/env node
// Imported only in a child whose HOME/XDG/TMPDIR have already been isolated.
import assert from 'node:assert/strict';
import path from 'node:path';
import { mkdir, appendFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';

let instance;
try {
  const [cliRoot, root] = process.argv.slice(2);
  assert(path.isAbsolute(root) && process.env.HOME === path.join(root, 'home'));
  const module = path.join(cliRoot, 'node_modules/@getpaseo/server/dist/server/server/test-utils/paseo-daemon.js');
  const { createTestPaseoDaemon } = await import(pathToFileURL(module).href);
  const { createTestAgentClients } = await import(pathToFileURL(path.join(cliRoot, 'node_modules/@getpaseo/server/dist/server/server/test-utils/fake-agent-client.js')).href);
  let releaseHold;
  const agentClients = createTestAgentClients({
    onStartTurn: (prompt) => { void appendFile(path.join(root, 'node-peer.jsonl'), `${JSON.stringify({ kind: 'prompt', text: prompt })}\n`, { mode: 0o600 }); },
    beforeTurnComplete: prompt => prompt === 'compat-hold' ? new Promise(resolve => { releaseHold = resolve; }) : Promise.resolve(),
    onInterrupt: () => { releaseHold?.(); releaseHold = null; },
  });
  await mkdir(path.join(root, 'static'), { recursive: true });
  instance = await createTestPaseoDaemon({
    paseoHomeRoot: path.join(root, 'node'), staticDir: path.join(root, 'static'), cleanup: false,
    listen: '127.0.0.1', listenPort: 0, relayEnabled: false, hostnames: [],
    mcpEnabled: false, pluginsEnabled: false, daemonStatusRpcCapability: true, agentClients,
    providerCatalogRefreshTimeoutMs: 1000,
  });
  assert(instance.port !== 6767 && instance.port > 0);
  console.log(JSON.stringify({ event: 'listening', address: `127.0.0.1:${instance.port}` }));
  await new Promise(resolve => { process.once('SIGTERM', resolve); process.once('SIGINT', resolve); });
  await instance.close();
  process.exit(0);
} catch {
  await instance?.close();
  // Never echo upstream errors, configuration, credentials or frames.
  process.stderr.write('Isolated upstream Node daemon failed\n');
  process.exit(1);
}
