#!/usr/bin/env node
// W3.2 round 14: actual Node resolver/schema/strict SDK vs formal Rust executable.
// Passwords and hashes are synthetic, held in memory and private temp homes only.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { spawn } from 'node:child_process';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { performance } from 'node:perf_hooks';
import { fixture, JsonPeer, WebSocket, closed, sdk, admission, quiet, deadline, root, packages } from './relay_bridge_harness.mjs';

const require = createRequire(join(packages, 'server/package.json'));
const bcrypt = require('bcryptjs');
const current = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/server';
assert.equal(createRequire(join(current, 'package.json'))('./package.json').version, '0.21.0');
const { resolveSessionAdmission } = await import(pathToFileURL(join(current, 'dist/server/server/session-admission-auth.js')));
const { WSHelloMessageSchema } = await import(pathToFileURL(join(packages, 'protocol/dist/messages.js')).href);
const { PersistedConfigSchema } = await import(pathToFileURL(join(packages, 'server/dist/server/server/persisted-config.js')).href);
const password = 'synthetic relay password';
const hash = await bcrypt.hash(password, 4);
const invalidCost = hash.replace('$04$', '$99$');
const start = performance.now();
const wireCases = [];
const sdkCases = [];
const configCases = [];
let stage = 'initialize';
const transports = [
  { name: 'local', local: true },
  { name: 'protected', local: false },
  { name: 'legacy', local: false, legacyMode: true },
];
const base = { type: 'hello', clientId: 'node-oracle', clientType: 'cli', protocolVersion: 1 };
const accepted = peer => {
  assert.equal(peer.initial.type, 'session');
  assert.equal(peer.initial.message.payload.status, 'server_info');
};
async function project(peer) {
  assert.equal((await peer.rpc({ type: 'project.list.request' })).type, 'project.list.response');
}
async function sdkCase(f, name, auth = {}, expected = 'admitted', local = false) {
  stage = `SDK ${name} ${local ? 'local' : 'protected'}`;
  let mode;
  // Same strict SDK used by the official client. No protocolCodec override or
  // localCredential function unless the test explicitly requests that case.
  const client = new sdk.DaemonClient({
    url: local ? `ws://${f.address}/ws` : f.mock.url(), clientId: `strict-admission-${name}`, clientType: 'browser',
    ...auth, webSocketFactory: url => new WebSocket(url),
    ...(local ? {} : { e2ee: { enabled: true, daemonPublicKeyB64: f.publicKey, minimumMode: 'protected', onSecurityMode: value => { mode = value; } } }),
    logger: quiet, reconnect: { enabled: false }, connectTimeoutMs: 5000,
  });
  try {
    if (expected === 'admitted') {
      await deadline(client.connect(), 'SDK admission');
      if (!local) assert.equal(mode, 'protected');
      const projects = await deadline(client.listProjects('sdk-admission-projects'), 'SDK project list');
      assert.equal(projects.requestId, 'sdk-admission-projects');
      assert(Array.isArray(projects.projects));
    } else {
      await assert.rejects(deadline(client.connect(), 'SDK auth rejection'), error => error.reason === expected);
    }
    sdkCases.push({ case: name, transport: local ? 'local' : 'protected', local_credential_supplied: typeof auth.localCredential === 'function', result: expected });
  } finally { await client.close(); }
}
async function nodeMode(name, passwordHash) {
  const authConfig = { mode: 'nodeCompatible', ...(passwordHash === undefined ? {} : { password: passwordHash }) };
  stage = name;
  const f = await fixture({ authConfig, protectedOnly: false });
  f.mock.secrets = [password, hash];
  try {
    // Even the control session must obey the transport boundary. Only a
    // direct credential can keep the intentionally unusable hash case healthy.
    const healthy = await JsonPeer.open(f, passwordHash === invalidCost
      ? { local: true }
      : { token: null, auth: passwordHash ? { kind: 'password', password } : undefined });
    accepted(healthy);
    const inputs = [
      ['no-auth', undefined],
      ['local-correct', { kind: 'localCredential', token: f.token }],
      ['local-wrong', { kind: 'localCredential', token: 'B'.repeat(43) }],
      ['local-empty', { kind: 'localCredential', token: '' }],
      ['password-correct', { kind: 'password', password }],
      ['password-wrong', { kind: 'password', password: 'incorrect synthetic password' }],
      ['password-empty', { kind: 'password', password: '' }],
    ];
    for (const transport of transports) {
      for (const [caseName, credential] of inputs) {
        stage = `${name} ${transport.name} ${caseName}`;
        assert(WSHelloMessageSchema.safeParse({ ...base, ...(credential === undefined ? {} : { auth: credential }) }).success);
        let node;
        let resolverThrew = false;
        try { node = await admission.resolveSessionAdmission({ passwordHash, localCredential: f.token, credential }); }
        catch {
          // Real websocket-server.admitPendingHello catches resolver failures
          // and rejects with incorrect_password; bcryptjs throws for cost 99.
          resolverThrew = true;
          node = { rejection: 'incorrect_password' };
        }
        const legacy = node.rejection ?? 'admitted';
        // v0.21 permits local credentials only on direct connections.
        // Retain the legacy resolver for every other comparison.
        let expected;
        try {
          const result = await resolveSessionAdmission({
            passwordHash, localCredential: f.token, credential, allowLocalCredential: transport.local,
          });
          expected = result.rejection ?? 'admitted';
        } catch (error) {
          if (passwordHash !== invalidCost || credential?.kind !== 'password' || !resolverThrew) throw error;
          expected = 'incorrect_password';
        }
        const remoteLocal = !transport.local && credential?.kind === 'localCredential';
        assert.equal(expected, remoteLocal ? 'incorrect_password' : legacy);
        const peer = await JsonPeer.open(f, { ...transport, token: null, auth: credential });
        if (expected === 'admitted') { accepted(peer); await project(peer); }
        else {
          assert.equal(peer.initial.type, 'hello.rejected');
          assert.equal(peer.initial.reason, expected);
          assert.deepEqual(peer.initial.accepts, passwordHash === undefined ? [] : ['password']);
          await closed(peer.ws);
        }
        await peer.close();
        await project(healthy); await f.mock.pong();
        wireCases.push({ mode: name, transport: transport.name, case: caseName, legacy, node: expected, rust: expected, node_resolver_exception_handled_by_websocket_admission: resolverThrew });
      }
      // The schema check must happen before Node's absent-hash early return.
      for (const [caseName, auth] of [
        ['null-auth', null], ['string-auth', ''], ['unknown-auth', { kind: 'unknown' }],
        ['null-password', { kind: 'password', password: null }], ['null-token', { kind: 'localCredential', token: null }],
      ]) {
        stage = `${name} ${transport.name} ${caseName}`;
        assert(!WSHelloMessageSchema.safeParse({ ...base, auth }).success);
        await assert.rejects(JsonPeer.open(f, { ...transport, auth }), error => error.message === 'loopback peer closed');
        await project(healthy); await f.mock.pong();
        wireCases.push({ mode: name, transport: transport.name, case: caseName, node: 'schema_rejected', rust: 'closed_before_admission' });
      }
      const incompatible = await JsonPeer.open(f, { ...transport, token: null, helloPatch: { protocolVersion: 2 } });
      assert.equal(incompatible.initial.reason, 'incompatible_protocol');
      await incompatible.close();
      wireCases.push({ mode: name, transport: transport.name, case: 'wrong-version-before-admission', result: 'incompatible_protocol' });
    }
    await sdkCase(f, `${name}-no-auth`, {}, passwordHash === undefined ? 'admitted' : 'password_required');
    // The invalid-cost fixture cannot have a successful password comparison
    // to reset the daemon's 5 s backoff. Keep that delay outside the old
    // SDK's 5 s connection deadline. Each negative case still runs once.
    if (passwordHash === invalidCost) await delay(5000);
    await sdkCase(f, `${name}-password`, { password }, passwordHash === invalidCost ? 'incorrect_password' : 'admitted');
    if (passwordHash === invalidCost) await delay(5000);
    await sdkCase(f, `${name}-wrong-password`, { password: 'incorrect synthetic password' }, passwordHash === undefined ? 'admitted' : 'incorrect_password');
    await sdkCase(f, `${name}-local-credential`, { localCredential: () => f.token }, 'incorrect_password');
    await sdkCase(f, `${name}-direct-credential`, { localCredential: () => f.token }, 'admitted', true);
    await sdkCase(f, `${name}-wrong-local-credential`, { localCredential: () => 'B'.repeat(43) }, 'incorrect_password');
    await sdkCase(f, `${name}-empty-password`, { password: '' }, passwordHash === undefined ? 'admitted' : 'password_required');
    await sdkCase(f, `${name}-empty-local-credential`, { localCredential: () => '' }, passwordHash === undefined ? 'admitted' : 'password_required');
    await sdkCase(f, `${name}-local-no-auth`, {}, passwordHash === undefined ? 'admitted' : 'password_required', true);
    // Every control generation must run the same policy again, including a
    // password-required rejection before a newly authenticated healthy session.
    stage = `${name} control reconnect`;
    await f.mock.reconnect();
    await sdkCase(f, `${name}-no-auth-after-control-reconnect`, {}, passwordHash === undefined ? 'admitted' : 'password_required');
    if (passwordHash !== undefined) {
      if (passwordHash === invalidCost) await delay(5000);
      await sdkCase(f, `${name}-authenticated-after-control-reconnect`, { password },
        passwordHash === hash ? 'admitted' : 'incorrect_password');
    } else {
      const peer = await JsonPeer.open(f, { token: null, legacyMode: true });
      accepted(peer); await project(peer); await peer.close();
    }
    await f.mock.pong(); await f.stop();
  } finally { await f.cleanup(); }
}
async function strictDefault() {
  const f = await fixture();
  try {
    const healthy = await JsonPeer.open(f);
    accepted(healthy);
    for (const transport of transports.filter(t => t.name !== 'legacy')) {
      for (const [caseName, auth, reason] of [
        ['no-auth', undefined, 'password_required'],
        ['password', { kind: 'password', password }, 'incorrect_password'],
      ]) {
        stage = `strict default ${transport.name} ${caseName}`;
        const peer = await JsonPeer.open(f, { ...transport, token: null, auth });
        assert.equal(peer.initial.reason, reason);
        assert.deepEqual(peer.initial.accepts, []);
        await peer.close(); await project(healthy);
        wireCases.push({ mode: 'strict-default', transport: transport.name, case: caseName, result: reason });
      }
    }
    await f.stop();
  } finally { await f.cleanup(); }
}
async function invalidConfig() {
  // Node has no "mode" extension. Compare the native daemon.auth.password schema
  // separately from Rust's explicit opt-in so neither weakens invalid config.
  for (const [caseName, value] of [['null', null], ['empty', ''], ['wrong-type', 42], ['bad-format', 'synthetic bad hash']]) {
    stage = `configuration ${caseName}`;
    assert(!PersistedConfigSchema.safeParse({ daemon: { auth: { password: value } } }).success);
    const home = await mkdtemp(join(tmpdir(), 'rp3b-auth-config-'));
    try {
      await writeFile(join(home, 'config.json'), JSON.stringify({ daemon: { relay: { enabled: false }, auth: { mode: 'nodeCompatible', password: value } } }), { mode: 0o600 });
      const binary = process.env.PASEO_RELAY_DAEMON ?? resolve(process.env.CARGO_TARGET_DIR ?? '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3b-daemon-relay-bridge', 'debug/paseo-daemon');
      const child = spawn(binary, ['--home', home, '--listen', '127.0.0.1:0'], { env: { ...process.env, HOME: home, PASEO_HOME: home }, stdio: ['ignore', 'pipe', 'pipe'] });
      let stdout = '', stderr = '';
      child.stdout.on('data', bytes => { stdout += bytes; });
      child.stderr.on('data', bytes => { stderr += bytes; });
      const exited = new Promise((resolve, reject) => { child.once('exit', code => resolve(code)); child.once('error', reject); });
      let code;
      try { code = await deadline(exited, 'invalid config exit'); }
      finally { if (child.exitCode === null) { child.kill('SIGKILL'); await deadline(exited, 'invalid config cleanup'); } }
      assert.equal(code, 1); assert.equal(stdout, '');
      assert.equal(stderr, 'paseo-daemon: session admission initialization failed\n');
      configCases.push({ case: caseName, node: 'config_rejected', rust: 'startup_rejected_redacted' });
    } finally { await rm(home, { recursive: true, force: true }); }
  }
  assert(PersistedConfigSchema.safeParse({ daemon: { auth: { password: invalidCost } } }).success);
}
try {
  await strictDefault();
  await nodeMode('node-no-password', undefined);
  await nodeMode('node-with-password', hash);
  await nodeMode('node-invalid-cost', invalidCost);
  await invalidConfig();
  const result = {
    passed: true, scope: 'W3.2 round14 public admission wire and strict SDK compatibility', prd: 'docs/prd/rp-3b-daemon-relay-bridge.md#17',
    baseline: 'v0.21.0 admission policy, v0.18.2 resolver, protocol, relay and SDK read only',
    command: 'PASEO_RELAY_DAEMON=<task-target>/release/paseo-daemon node scripts/relay_bridge_admission_oracle.mjs',
    opt_in: 'daemon.auth.mode=nodeCompatible; password hash uses Node daemon.auth.password; missing mode remains strict localCredential',
    network: 'Only ephemeral loopback mock/listeners; private disposable homes; no production relay or 6767',
    wire_cases: wireCases, sdk_cases: sdkCases, configuration_cases: configCases,
    elapsed_ms: +(performance.now() - start).toFixed(3),
    isolation: 'After each bad hello, a healthy project.list and control ping/pong still pass (direct control session for invalid cost); middleware sees no credential/RPC plaintext; SIGTERM reclaims sockets',
    compatibility: 'Actual strict browser SDK without password or localCredential connects over protected Noise in explicit no-password mode, lists projects, and reconnects after control loss. Raw real Node legacy channel also passes credential-free hello.',
    excluded: ['official UI browser journey', 'production relay', 'full-product 5-minute Provider/PTY mixed load', 'environment password configuration', 'password rotation while running'],
  };
  if (!process.argv.includes('--no-write')) await writeFile(join(root, 'crates/paseo-daemon/fixtures/relay-bridge/round14-admission-oracle.json'), `${JSON.stringify(result, null, 2)}\n`);
  console.log(JSON.stringify({ passed: true, wire_cases: wireCases.length, sdk_cases: sdkCases.length, config_cases: configCases.length, elapsed_ms: result.elapsed_ms }));
} catch (error) {
  // Assertion diagnostics may include supplied values. Persist only stage/name.
  console.error(`relay admission oracle failed at ${stage} (${error.name})`);
  process.exitCode = 1;
}
