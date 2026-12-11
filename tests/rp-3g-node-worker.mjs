#!/usr/bin/env node
// Only a child with an explicit isolated HOME may load the read-only reference.
import assert from 'node:assert/strict';
import path from 'node:path';
import { mkdir, readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
let instance;
try {
  const [cliRoot, root] = process.argv.slice(2);
  assert(path.isAbsolute(root) && process.env.HOME === path.join(root, 'home'));
  const serverRoot = path.join(cliRoot, 'node_modules/@getpaseo/server/dist/server/server');
  const { createTestPaseoDaemon } = await import(pathToFileURL(path.join(serverRoot, 'test-utils/paseo-daemon.js')));
  const { createTestAgentClients } = await import(pathToFileURL(path.join(serverRoot, 'test-utils/fake-agent-client.js')));
  const config = JSON.parse(await readFile(path.join(root, 'paseo/config.json'), 'utf8'));
  await mkdir(path.join(root, 'static'), { recursive: true });
  instance = await createTestPaseoDaemon({
    paseoHomeRoot: path.join(root, 'node'), staticDir: path.join(root, 'static'), cleanup: false,
    listen: '127.0.0.1', listenPort: 0, relayEnabled: false, hostnames: [],
    mcpEnabled: false, pluginsEnabled: false, auth: config.daemon.auth,
    agentClients: createTestAgentClients(), providerCatalogRefreshTimeoutMs: 1000,
  });
  assert(instance.port > 0 && instance.port !== 6767);
  console.log(JSON.stringify({ event: 'listening', address: `127.0.0.1:${instance.port}` }));
  await new Promise(resolve => { process.once('SIGTERM', resolve); process.once('SIGINT', resolve); });
  await instance.close();
} catch {
  await instance?.close();
  process.stderr.write('rp-3g isolated Node worker failed\n');
  process.exitCode = 1;
}
