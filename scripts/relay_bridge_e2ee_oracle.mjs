#!/usr/bin/env node
// W3.2 independent v0.18.2 Node crypto + strict SDK over a real loopback relay.
import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { fixture, JsonPeer, WebSocket, closed, connect, sdk, admission, quiet, deadline, root } from './relay_bridge_harness.mjs';

const outputIndex = process.argv.indexOf('--output');
const output = outputIndex >= 0 ? process.argv[outputIndex + 1] : 'e2ee-oracle-result.json';
assert(output && /^[a-z0-9-]+\.json$/.test(output), 'output must be a fixture basename');
const start = performance.now();
const cases = [];
function accepted(peer) {
  assert.equal(peer.initial.type, 'session');
  assert.equal(peer.initial.message.payload.status, 'server_info');
}
async function project(peer) {
  assert.equal((await peer.rpc({ type: 'project.list.request' })).type, 'project.list.response');
}
async function modeCase(legacyMode) {
  const f = await fixture({ protectedOnly: !legacyMode, legacyConfig: legacyMode });
  let client;
  let stage = 'initial local and remote hello';
  try {
    const local = await JsonPeer.open(f, { local: true });
    const healthy = await JsonPeer.open(f, { legacyMode });
    accepted(local); accepted(healthy);
    await project(healthy);
    stage = 'parallel remotes';
    const others = await Promise.all(Array.from({ length: 4 }, () => JsonPeer.open(f, { legacyMode })));
    for (const peer of others) accepted(peer);
    await Promise.all(others.map(project));
    await f.mock.pong();
    stage = 'credential rejection';
    for (const [token, reason] of [[null, 'password_required'], ['B'.repeat(43), 'incorrect_password']]) {
      const bad = await JsonPeer.open(f, { legacyMode, token });
      assert.equal(bad.initial.type, 'hello.rejected');
      assert.equal(bad.initial.reason, reason);
      await closed(bad.ws);
      await project(healthy);
      await f.mock.pong();
    }
    stage = 'timeline creation and live subscription';
    const id = randomUUID();
    const created = await local.rpc({ type: 'agent.create.request', agentId: id, config: { provider: 'pi', cwd: f.home } });
    assert.equal(created.type, 'agent.create.response');
    const sub = await healthy.rpc({ type: 'agent.timeline.set_subscription.request', agentIds: [id] });
    const append = n => local.rpc({ type: 'agent.timeline.append.request', agentId: id,
      item: { type: 'plugin', id: `row-${n}`, kind: 'node-relay-oracle', version: 1, data: { n } } });
    await append(1);
    const live = await healthy.messages.take(m => m.message?.payload?.seq === 1);
    assert.equal(live.message.payload.subscriptionId, sub.payload.subscriptionId);
    const cursor = { epoch: live.message.payload.epoch, seq: 1 };
    stage = 'control reconnect';
    await f.mock.reconnect();
    await append(2);
    stage = 'timeline catch-up';
    const restored = await JsonPeer.open(f, { legacyMode });
    accepted(restored);
    const restoredSub = await restored.rpc({ type: 'agent.timeline.set_subscription.request', agentIds: [id], cursors: { [id]: cursor } });
    assert.equal(restoredSub.payload.timelines[id], 'behind');
    const page = await restored.rpc({ type: 'fetch_agent_timeline_request', agentId: id, projection: 'canonical', cursor });
    assert.equal(page.payload.entries[0].seqStart, 2);
    await append(3);
    const resumed = await restored.messages.take(m => m.message?.payload?.seq === 3);
    assert.equal(resumed.message.payload.subscriptionId, restoredSub.payload.subscriptionId);
    await f.mock.pong();
    stage = 'strict SDK';
    if (!legacyMode) {
      // The actual strict SDK owns URL routing, protected handshake, hello,
      // request correlation and response validation. No private SDK overrides.
      let mode;
      client = new sdk.DaemonClient({
        url: f.mock.url(), clientId: 'strict-node-sdk', clientType: 'cli',
        localCredential: () => f.token, webSocketFactory: url => new WebSocket(url),
        e2ee: { enabled: true, daemonPublicKeyB64: f.publicKey, minimumMode: 'protected', onSecurityMode: value => { mode = value; } },
        logger: quiet, reconnect: { enabled: false }, connectTimeoutMs: 5000,
      });
      await deadline(client.connect(), 'strict SDK connect');
      assert.equal(mode, 'protected');
      const projects = await deadline(client.listProjects('sdk-projects'), 'strict SDK project list');
      assert.equal(projects.requestId, 'sdk-projects');
      assert(Array.isArray(projects.projects));
      await client.close(); client = null;
      cases.push('strict v0.18.2 SDK protected relay hello + project.list');
    }
    stage = 'SIGTERM';
    const oldGeneration = restored.ws;
    await f.stop();
    assert.equal(oldGeneration.readyState, WebSocket.CLOSED);
    await closed(local.ws);
    assert(f.mock.wireFrames > 20);
    cases.push(`${legacyMode ? 'legacy (enabled fallback)' : 'protected'}: configured identity, 5 concurrent remotes, auth rejection, control heartbeat, reconnect, timeline catch-up/live restore, SIGTERM`);
  } catch (error) {
    throw new Error(`${legacyMode ? 'legacy' : 'protected'} ${stage}: ${error.message}`, { cause: error });
  } finally {
    await client?.close();
    await f.cleanup();
  }
}
async function downgradeCase() {
  const f = await fixture();
  try {
    const healthy = await JsonPeer.open(f);
    const raw = await connect(f.mock.url());
    const gone = closed(raw);
    // A real Node legacy hello offered to a protected-only daemon.
    const { legacy, crypto } = await import('./relay_bridge_harness.mjs');
    const transport = { send: data => raw.send(data), close: () => raw.close() };
    raw.on('message', (data, binary) => transport.onmessage?.({ data: binary ? data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) : data.toString(), isBinary: binary }));
    raw.on('close', () => transport.onclose?.(1006, 'fixture closed'));
    const channel = await legacy.createClientChannel(transport, f.publicKey, {});
    await gone;
    channel.close();
    const bad = await connect(f.mock.url());
    const badGone = closed(bad);
    bad.send(JSON.stringify({ type: 'e2ee_hello', key: crypto.exportPublicKey(crypto.generateKeyPair().publicKey), protected: null }));
    await badGone;
    await project(healthy); await f.mock.pong();
    await f.stop();
    cases.push('Node legacy downgrade and malformed protected hello refused without harming healthy session');
  } finally { await f.cleanup(); }
}
async function disabledCase() {
  const f = await fixture({ relay: false });
  try {
    const local = await JsonPeer.open(f, { local: true });
    accepted(local); await project(local); await f.stop(); await closed(local.ws);
    cases.push('disabled relay: no E2EE keypair created; public server-id, local dispatch and SIGTERM work');
  } finally { await f.cleanup(); }
}
try {
  await modeCase(false);
  await modeCase(true);
  await downgradeCase();
  await disabledCase();
  // Strict localCredential remains the deliberate default. The explicit Node
  // policy, no-credential SDK and password matrix have their own wire oracle.
  const nodeNoCredential = await admission.resolveSessionAdmission({});
  assert(nodeNoCredential.admission && !nodeNoCredential.rejection);
  const result = {
    passed: true, package_version: '0.18.2', network: 'ephemeral loopback only; no production endpoint',
    executable: 'formal paseo-daemon --home <private-temp> --listen 127.0.0.1:0 --worker-threads 4',
    reproduction: 'PASEO_RELAY_DAEMON=<task-target>/release/paseo-daemon node scripts/relay_bridge_e2ee_oracle.mjs',
    cases, elapsed_ms: +(performance.now() - start).toFixed(3),
    auth_policy: { default: 'strict localCredential; missing/wrong credentials rejected', node_compatible: 'explicit daemon.auth.mode=nodeCompatible; shared local/relay policy', admission_oracle: 'scripts/relay_bridge_admission_oracle.mjs', official_ui: 'not exercised' },
    tls_scope: 'Node oracle uses loopback WS; trusted TLS + Noise + dispatcher is independently covered by Rust unit test; no trust bypass exposed',
    excluded: ['official UI', 'production relay', 'real model calls', 'full-product mixed-load performance'],
  };
  if (!process.argv.includes('--no-write')) {
    await writeFile(join(root, 'crates/paseo-daemon/fixtures/relay-bridge', output), `${JSON.stringify(result, null, 2)}\n`);
  }
  console.log(JSON.stringify(result, null, 2));
} catch (error) {
  // Do not echo peer records or fixture homes/keys on an assertion failure.
  console.error('relay E2EE oracle failed:', error.stack);
  process.exitCode = 1;
}
