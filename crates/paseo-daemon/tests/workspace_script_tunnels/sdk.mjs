// Optional offline check. The harness supplies a fresh authenticated
// daemon and a single temporary service executable. Never start a Node daemon.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { createConnection } from 'node:net';
import { once } from 'node:events';

const base = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
for (const pkg of ['server', 'client', 'protocol']) {
  assert.equal(JSON.parse(await readFile(`${base}/${pkg}/package.json`, 'utf8')).version, '0.21.0');
}
const { createHostClient } = await import(`${base}/client/dist/node/index.js`);
const protocol = await import(`${base}/protocol/dist/messages.js`);
const { TunnelManager } = await import(`${base}/server/dist/server/server/tunnels/manager.js`);
const { openServiceTunnel, closeServiceTunnel, buildServiceTunnelExposureId } =
  await import(`${base}/server/dist/server/server/tunnels/service-tunnels.js`);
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
  step = 'open-stopped';
  const stopped = await sdk.openWorkspaceScriptTunnel(open, 'before');
  assert.equal(stopped.error, "Service 'web' is not running");
  assert.equal(stopped.script, null);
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
  const manager = new TunnelManager();
  const missing = {...input, providerId: 'missing'};
  const unknown = await sdk.openWorkspaceScriptTunnel(missing);
  await assert.rejects(openServiceTunnel(manager, {...missing, port, projectName: 'sample'}),
    error => error.code === 'provider_not_found' && error.message === unknown.error);
  assert.equal(await closeServiceTunnel(manager, workspaceId, scriptName), false);
  step = 'ready';
  const ready = await sdk.openWorkspaceScriptTunnel(open, 'opened');
  protocol.WorkspaceScriptTunnelOpenResponseMessageSchema.parse({type: 'workspace.script.tunnel.open.response', payload: ready});
  assert.equal(ready.requestId, 'opened');
  assert.equal(ready.error, null);
  const tunnel = ready.script.tunnel;
  assert.equal(tunnel.exposureId, buildServiceTunnelExposureId(workspaceId, scriptName));
  assert.equal(tunnel.state, 'ready');
  assert.deepEqual((await sdk.listWorkspaceScripts(workspaceId)).scripts, [ready.script]);
  const duplicate = await sdk.openWorkspaceScriptTunnel(open);
  assert.equal(duplicate.error, `Tunnel exposure "${tunnel.exposureId}" is already active`);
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
  step = 'close';
  for (let i = 0; i < 2; ++i) {
    const closed = await sdk.closeWorkspaceScriptTunnel(input);
    protocol.WorkspaceScriptTunnelCloseResponseMessageSchema.parse({type: 'workspace.script.tunnel.close.response', payload: closed});
    assert.equal(closed.error, null);
    assert.deepEqual(closed.script, started.script);
  }
  step = 'stop';
  assert.equal((await sdk.stopWorkspaceScript(workspaceId, scriptName)).script.lifecycle, 'stopped');
}
