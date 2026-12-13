// Optional offline check. The harness supplies a fresh authenticated
// daemon and a single temporary service executable. Never start a Node daemon.
import assert from 'node:assert/strict';
import { readFile, rename } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { createConnection } from 'node:net';
import { once } from 'node:events';

const base = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
for (const pkg of ['server', 'client', 'protocol']) {
  assert.equal(JSON.parse(await readFile(`${base}/${pkg}/package.json`, 'utf8')).version, '0.21.0');
}
const { createHostClient } = await import(`${base}/client/dist/node/index.js`);
const protocol = await import(`${base}/protocol/dist/messages.js`);
const server = `${base}/server/dist/server/server`;
const { TunnelManager } = await import(`${server}/tunnels/manager.js`);
const { buildServiceTunnelExposureId } = await import(`${server}/tunnels/service-tunnels.js`);
const { createWorkspaceScriptsService } =
  await import(`${server}/session/workspace-scripts/workspace-scripts-service.js`);
const { WorkspaceScriptRuntimeStore } = await import(`${server}/workspace-script-runtime-store.js`);
const permissions = await import(`${server}/authorization/operation-permissions.js`);
const endpoint = process.argv[2];
assert.match(endpoint, /^127\.0\.0\.1:\d+$/);
assert.notEqual(endpoint, '127.0.0.1:6767');
const workspaceId = process.argv[3];
const enabled = process.argv[4] === 'enabled';
const watchdog = setTimeout(() => process.exit(2), 25000);
const scriptName = 'web';
const input = {workspaceId, scriptName};
const open = {...input, providerId: 'loopback'};
const sdk = createHostClient(endpoint, {
  clientId: 'rp-3l-offline', clientType: 'cli', localCredential: () => 'A'.repeat(43),
  reconnect: {enabled: false}, livenessHeartbeat: false, connectTimeoutMs: 4000,
  logger: {debug() {}, info() {}, warn() {}, error() {}},
});
let step = 'connect';
try {
  await sdk.connect();
  if (!enabled) {
    step = 'feature-gate';
    assert.equal(sdk.getLastServerInfoMessage().features.workspaceScriptTunnels, undefined);
    await assert.rejects(sdk.openWorkspaceScriptTunnel(open),
      error => error.code === 'unsupported_capability');
  } else {
    await checkEnabled();
  }
  console.log('v0.21.0-sdk-and-manager-ok');
} catch {
  console.log(`failed-${step}`);
  process.exitCode = 1;
} finally {
  await sdk.close();
  clearTimeout(watchdog);
}

async function checkEnabled() {
  assert.equal(sdk.getLastServerInfoMessage().features.workspaceScriptTunnels, true);
  step = 'permissions';
  for (const op of ['open', 'close']) {
    const type = `workspace.script.tunnel.${op}`;
    assert.equal(permissions.requiredPermissionForInbound(`${type}.request`), 'tunnel.manage');
    assert.equal(permissions.requiredPermissionForOutbound({type: `${type}.response`}), 'tunnel.manage');
  }
  const manager = new TunnelManager();
  const runtime = new WorkspaceScriptRuntimeStore();
  const service = createWorkspaceScriptsService({
    scriptRuntimeStore: runtime, tunnelManager: manager, terminalManager: {},
    workspaceRegistry: {get: id => id === workspaceId ? {workspaceId, cwd: process.cwd()} : null},
    workspaceRuntimeStore: new Map(), publishStatusUpdate() {}, logger: {warn() {}},
  });
  step = 'open-stopped';
  const stopped = await sdk.openWorkspaceScriptTunnel(open, 'before');
  await assert.rejects(service.openTunnel(open), error => error.message === stopped.error);
  assert.equal(stopped.script, null);
  step = 'missing-config';
  const before = await sdk.closeWorkspaceScriptTunnel(input);
  assert.deepEqual(before.script, await service.closeTunnel(input));
  await rename('paseo.json', 'saved.json');
  try {
    const removed = await sdk.closeWorkspaceScriptTunnel(input);
    assert.equal(removed.script, null);
    await assert.rejects(service.closeTunnel(input), error => error.message === removed.error);
    assert.deepEqual((await sdk.listWorkspaceScripts(workspaceId)).scripts, await service.list(workspaceId));
  } finally {
    await rename('saved.json', 'paseo.json');
  }
  step = 'start';
  const started = await sdk.startWorkspaceScriptWithStatus(workspaceId, scriptName);
  assert.equal(started.script.lifecycle, 'running');
  assert.equal(started.script.tunnel, null);
  const port = started.script.port;
  for (let i = 0; i < 150; ++i) {
    if (await readFile('ready', 'utf8').catch(() => '') === String(port)) break;
    await delay(20);
  }
  assert.equal(await readFile('ready', 'utf8'), String(port));
  step = 'upstream-service-error';
  // Match worktree-bootstrap.js. Orphan projection uses exitCode verbatim.
  runtime.set({...input, type: 'service', lifecycle: 'running', port, terminalId: started.script.terminalId, exitCode: null});
  assert.deepEqual(await service.list(workspaceId), [started.script]);
  const missing = {...input, providerId: 'missing'};
  const unknown = await sdk.openWorkspaceScriptTunnel(missing);
  await assert.rejects(service.openTunnel(missing),
    error => error.code === 'provider_not_found' && error.message === unknown.error);
  // Use the actual Rust exposure as the provider behind the official manager.
  // Only the official service projects the Node script fields and legacy URLs.
  let ready, closed;
  const states = [];
  manager.subscribe(event => {
    if (event.type === 'exposure.changed') states.push(event.exposure.state);
  });
  manager.registerProvider({
    id: 'loopback',
    open(id, target, sink) {
      assert.equal(target.host, '127.0.0.1');
      assert.equal(target.port, port);
      assert.equal(id, buildServiceTunnelExposureId(workspaceId, scriptName));
      sdk.openWorkspaceScriptTunnel(open, 'opened').then(response => {
        ready = response;
        const {url, stability} = response.script.tunnel;
        sink.onEvent({type: 'ready', url, stability});
      }).catch(() => sink.onClosed('SDK open failed'));
      return {async close() { closed = await sdk.closeWorkspaceScriptTunnel(input); }};
    },
  });
  step = 'ready';
  const projected = await service.openTunnel(open);
  assert.deepEqual(ready.script, projected);
  protocol.WorkspaceScriptTunnelOpenResponseMessageSchema.parse({type: 'workspace.script.tunnel.open.response', payload: ready});
  assert.equal(ready.requestId, 'opened');
  assert.equal(ready.error, null);
  const tunnel = ready.script.tunnel;
  assert.equal(tunnel.exposureId, buildServiceTunnelExposureId(workspaceId, scriptName));
  assert.equal(tunnel.state, 'ready');
  assert.deepEqual((await sdk.listWorkspaceScripts(workspaceId)).scripts, [ready.script]);
  const duplicate = await sdk.openWorkspaceScriptTunnel(open);
  await assert.rejects(service.openTunnel(open),
    error => error.code === 'exposure_duplicate' && error.message === duplicate.error);
  step = 'data';
  const url = new URL(tunnel.url);
  assert.equal(url.hostname, '127.0.0.1');
  assert.notEqual(url.port, '6767');
  const peer = createConnection({host: url.hostname, port: Number(url.port)});
  try {
    await once(peer, 'connect');
    peer.write('sdk');
    assert.equal((await once(peer, 'data'))[0].toString(), 'echo-sdk');
  } finally {
    peer.destroy();
  }
  step = 'orphan-running';
  await rename('paseo.json', 'saved.json');
  assert.deepEqual((await sdk.listWorkspaceScripts(workspaceId)).scripts, await service.list(workspaceId));
  step = 'close';
  for (let i = 0; i < 2; ++i) {
    const projection = await service.closeTunnel(input);
    if (i > 0) closed = await sdk.closeWorkspaceScriptTunnel(input);
    assert.deepEqual(closed.script, projection);
    protocol.WorkspaceScriptTunnelCloseResponseMessageSchema.parse({type: 'workspace.script.tunnel.close.response', payload: closed});
    assert.equal(closed.error, null);
    assert.deepEqual(closed.script, started.script);
  }
  assert.deepEqual(states, ['connecting', 'ready', 'closed']);
  assert.deepEqual(manager.listExposures(), []);
  await rename('saved.json', 'paseo.json');
  step = 'stop';
  assert.equal((await sdk.stopWorkspaceScript(workspaceId, scriptName)).script.lifecycle, 'stopped');
}
