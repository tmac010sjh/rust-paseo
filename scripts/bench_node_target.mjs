#!/usr/bin/env node
// Isolated Node v0.18.2 daemon worker for the W4.2 benchmark.
// It only binds a caller-owned temporary loopback port and never touches the
// production Paseo home or daemon.
import assert from 'node:assert/strict';
import { lstat, mkdir, readFile, realpath } from 'node:fs/promises';
import { isAbsolute, join, relative } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createInterface } from 'node:readline';

const argument = process.argv.indexOf('--root');
const root = argument >= 0 ? process.argv[argument + 1] : undefined;
if (!root || !isAbsolute(root) || root !== await realpath(root)
    || !/^paseo-node-probe-[^/]+$/.test(relative('/tmp', root))
    || !(await lstat(join(root, '.bench-owned'))).isFile()
    || await readFile(join(root, '.bench-owned'), 'utf8') !== 'adapter probe only\n') {
  throw new Error('invalid_benchmark_root');
}
const upstream = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli';
const pkg = JSON.parse(await readFile(join(upstream, 'package.json'), 'utf8'));
assert.equal(pkg.version, '0.18.2');
const serverRoot = join(upstream, 'node_modules/@getpaseo/server');
const { createTestPaseoDaemon } = await import(
  pathToFileURL(join(serverRoot, 'dist/server/server/test-utils/paseo-daemon.js'))
);
const paseoHomeRoot = join(root, 'node-home');
const staticDir = join(root, 'node-static');
await mkdir(staticDir, { recursive: true });
let agentClients;
if (process.env.W42_PROVIDER_PEER) {
  // The benchmark supplies a real Pi JSONL process, never the in-memory fake
  // client used by the old contract probe. Both daemons execute this same file.
  const peer = process.env.W42_PROVIDER_PEER;
  assert.equal(peer, join(root, 'pi-bench-peer'));
  assert.ok((await lstat(peer)).isFile());
  const { createRequire } = await import('node:module');
  const require = createRequire(join(serverRoot, 'package.json'));
  const logger = require('pino')({ level: 'silent' });
  const { PiRpcAgentClient } = await import(pathToFileURL(
    join(serverRoot, 'dist/server/server/agent/providers/pi/agent.js')));
  const { PiCliRuntime } = await import(pathToFileURL(
    join(serverRoot, 'dist/server/server/agent/providers/pi/cli-runtime.js')));
  agentClients = { pi: new PiRpcAgentClient({
    logger,
    runtime: new PiCliRuntime({ command: [peer], logger, requestTimeoutMs: 5000 }),
    lookupLatestRelease: async () => '0.0.0',
  }) };
}
const instance = await createTestPaseoDaemon({
  ...(agentClients ? { agentClients } : {}),
  paseoHomeRoot,
  staticDir,
  cleanup: false,
  listen: '127.0.0.1',
  listenPort: 0,
  relayEnabled: false,
  hostnames: [],
  mcpEnabled: false,
  pluginsEnabled: false,
  daemonStatusRpcCapability: false,
  providerCatalogRefreshTimeoutMs: 1000,
});
assert.notEqual(instance.port, 6767);
const endpoint = `ws://127.0.0.1:${instance.port}/ws`;
console.log(JSON.stringify({ event: 'listening', endpoint, home: instance.paseoHome }));
// Upstream reserves timeline append RPCs for in-process plugin sessions. Seed
// exactly three deterministic rows through its test manager, never impersonate a
// plugin over external WS. This injection path is NOT a performance comparison.
const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
let lastSequence = 0;
let ownedAgent;
const commands = (async () => {
  for await (const line of input) {
    try {
      assert.ok(line.length < 256);
      const request = JSON.parse(line);
      assert.match(request.agentId, /^[0-9a-f-]{36}$/);
      assert.equal(request.seq, lastSequence + 1);
      assert.ok(request.seq <= 3);
      assert.ok(!ownedAgent || ownedAgent === request.agentId);
      ownedAgent = request.agentId;
      const result = await instance.daemon.agentManager.appendTimelineItem(ownedAgent, {
        type: 'plugin', id: `bench-stream-${request.seq}`, pluginId: 'bench-probe',
        kind: 'bench-delta', version: 1, data: { seq: request.seq, payload: 'x'.repeat(128) },
      });
      lastSequence = request.seq;
      console.log(JSON.stringify({ event: 'appended', seq: result.seq }));
    } catch {
      console.log(JSON.stringify({ event: 'append_failed' }));
      break;
    }
  }
})();
await new Promise((resolve) => {
  process.once('SIGTERM', resolve);
  process.once('SIGINT', resolve);
  commands.then(resolve);
});
input.close();
await instance.close();
process.exit(0);
