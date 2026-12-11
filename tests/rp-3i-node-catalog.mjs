#!/usr/bin/env node
// PRD: docs/prd/rp-3i-provider-catalog-compat.md. Real SDK + real server adapter,
// synthetic offline discovery only, private homes, direct + loopback Noise relay.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { access, readFile, writeFile, mkdir } from 'node:fs/promises';
import { constants } from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { ROOT, makeSandbox, withinDeadline, assertEndpoint } from './node_compat/harness.mjs';
import { startRustDaemon } from './node_compat/daemon.mjs';
import { connectClient } from './node_compat/oracle.mjs';
import { MockRelay, crypto, quiet } from '../scripts/relay_bridge_harness.mjs';
import { nativeOracle, checkNative } from './rp-3i-native-oracle.mjs';

const native = process.env.RP3I_NATIVE_CATALOG === '1';
const snapshots = process.env.RP3I_SNAPSHOT_CATALOG === '1';
assert(!snapshots || native, 'snapshot gate requires all native discovery fixtures');
const stage = snapshots ? 'final' : native ? 'stage2' : 'stage1';

const target = process.env.CARGO_TARGET_DIR;
assert(target && ['wt-rp-3i-provider-catalog-compat', 'wt-merge-integration-main'].includes(path.basename(target)), 'explicit task/integration target required');
const evidence = path.resolve(process.env.RP3I_EVIDENCE_DIR ?? path.join(ROOT, 'docs/validation'));
assert(evidence.startsWith(`${path.resolve(ROOT)}${path.sep}`));
await mkdir(evidence, { recursive: true });
const packages = [
  ['0.18.2', '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo'],
  ['0.21.0', '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/paseo-0.21.0/node_modules/@getpaseo'],
];
const report = { schema_version: 1, scope: `rp-3i-catalog-${stage}`, status: 'passed', ready_for_production: false,
  prd: 'docs/prd/rp-3i-provider-catalog-compat.md', baseline: 'c7ab283', source_evidence: 'ace0677 (read-only)',
  versions: [], checks: [], uncovered: [...(native ? ['native effort controls and upstream curated Claude manifest'] : ['Claude/Codex model discovery']), ...(snapshots ? ['snapshot compact/reference capabilities', 'provider diagnostics and installation'] : ['snapshot push/refresh/compact/reference capabilities']), 'official page lifecycle (rp-4c)'], performance: null };

async function load(version, root) {
  const require = createRequire(path.join(root, 'client/package.json'));
  for (const pkg of ['client', 'protocol', 'server']) assert.equal(JSON.parse(await readFile(path.join(root, pkg, 'package.json'))).version, version);
  const [client, protocol, ws, daemon] = await Promise.all([
    import(pathToFileURL(require.resolve('@getpaseo/client/node')).href),
    import(pathToFileURL(require.resolve('@getpaseo/protocol/messages')).href),
    import(pathToFileURL(require.resolve('ws')).href),
    import(pathToFileURL(path.join(root, 'client/dist/daemon-client.js')).href),
  ]);
  return { client, protocol, ws: ws.default ?? ws, daemon, root, version };
}
async function oracle(reference, cwd) {
  const { PiRpcAgentClient } = await import(pathToFileURL(path.join(reference.root, 'server/dist/server/server/agent/providers/pi/agent.js')).href);
  const { ProviderCatalogSession } = await import(pathToFileURL(path.join(reference.root, 'server/dist/server/server/session/provider/provider-catalog-session.js')).href);
  let closed = 0;
  const client = new PiRpcAgentClient({ logger: quiet, runtime: { async startSession(options) {
    assert.equal(options.cwd, cwd);
    return {
      async getAvailableModels() { return [{ provider: 'offline', id: 'fixture-project', name: 'Fixture Pi', reasoning: true, thinkingLevelMap: { max: 'max', xhigh: null } }]; },
      async getState() { return { model: { provider: 'offline', id: 'fixture-project' } }; },
      async close() { closed++; },
    };
  } } });
  const catalog = await client.fetchCatalog({ scope: 'cwd', cwd });
  assert.equal(closed, 1);
  assert.deepEqual(catalog.modes, []);
  const controls = await client.listControls({ provider: 'pi', cwd });
  assert.deepEqual(controls, { controls: [], options: {} });
  const messages = [];
  const entry = { provider: 'pi', enabled: true, status: 'ready', ...catalog, fetchedAt: new Date().toISOString() };
  const session = new ProviderCatalogSession({ logger: quiet, host: {
    emit(message) { reference.protocol.WSOutboundMessageSchema.parse({ type: 'session', message }); messages.push(message); },
    isProviderVisibleToClient() { return true; }, supportsCustomModeIcons() { return false; },
    supportsCompactProviderSnapshots() { return false; }, supportsProviderSnapshotReferences() { return false; },
    async listProviderAvailability() { return [{ provider: 'pi', available: true }]; },
    async listDraftControls() { return controls; },
  }, providerSnapshotManager: { async warmUpSnapshotForCwd() {}, getSnapshot() { return { cwd, records: [{ entry, contentHash: 'offline-fixture' }] }; } } });
  await session.handleListProviderModelsRequest({ provider: 'pi', cwd, requestId: 'oracle-models' });
  await session.handleListProviderModesRequest({ provider: 'pi', cwd, requestId: 'oracle-modes' });
  await session.handleListProviderFeaturesRequest({ draftConfig: { provider: 'pi', cwd }, requestId: 'oracle-features' });
  await session.handleListAvailableProvidersRequest({ requestId: 'oracle-available' });
  await session.handleGetProvidersSnapshotRequest({ cwd, requestId: 'oracle-snapshot' });
  await session.handleListProviderModelsRequest({ provider: 'unknown', cwd, requestId: 'oracle-unknown' });
  assert.equal(messages[0].payload.models[0].id, 'offline/fixture-project');
  assert.deepEqual(messages[1].payload.modes, []);
  assert.deepEqual(messages[2].payload.features, []);
  assert.equal(messages[4].payload.entries[0].status, 'ready');
  assert.equal(typeof messages[5].payload.error, 'string');
  return catalog.models[0];
}
async function check(client, cwd, expected) {
  const pairs = await Promise.all(Array.from({ length: 12 }, (_, i) => i % 2 ? client.listProviderModes('pi', { cwd }) : client.listProviderModels('pi', { cwd })));
  assert(pairs.every(payload => payload.error === null));
  const models = pairs[0].models;
  assert.equal(models.length, 1);
  for (const key of ['provider', 'id', 'label', 'isDefault', 'defaultThinkingOptionId']) assert.equal(models[0][key], expected[key], key);
  assert.deepEqual(models[0].thinkingOptions.map(o => o.id), expected.thinkingOptions.map(o => o.id));
  assert.deepEqual(pairs[1].modes, []);
  const features = await client.listProviderFeatures({ provider: 'pi', cwd });
  assert.deepEqual(features.features, []);
  assert.equal(features.error, null);
  const unsupported = await client.listProviderFeatures({ provider: 'claude', cwd });
  assert.equal(typeof unsupported.error, 'string');
  assert.equal(unsupported.features, undefined);
  const available = await client.listAvailableProviders();
  assert(available.providers.some(p => p.provider === 'pi' && p.available));
  assert(available.providers.some(p => p.provider === 'codex' && p.available === native));
  const snapshot = await client.getProvidersSnapshot({ cwd });
  assert(snapshot.entries.every(e => e.status !== 'loading'));
  assert(snapshot.entries.some(e => e.provider === 'pi' && e.status === 'ready' && e.models.length === 1));
  const unknown = await client.listProviderModels('unknown', { cwd });
  assert.equal(typeof unknown.error, 'string');
  assert.equal(unknown.models, undefined);
  assert.equal((await client.fetchAgents()).entries.length, 0);
}

async function checkSnapshots(client, cwd, expected, sandbox) {
  const features = client.getLastServerInfoMessage().features;
  assert.equal(features.providersSnapshot, true);
  assert.equal(features.providersSnapshotCwd, true);
  assert.notEqual(features.providerOptionControls, true);
  assert.notEqual(features.explicitEventSubscriptions, true);
  assert.equal(features.ownedSubscriptions, false);
  const subscription = client.observeEvents(['providers_snapshot_update']);
  const updates = [];
  const unlisten = subscription.subscribe({ snapshot() {}, update(message) { updates.push(message.payload); } });
  try {
    await subscription.ready;
    const other = path.join(sandbox.root, 'second-project');
    await mkdir(other);
    const second = await client.getProvidersSnapshot({ cwd: other });
    assert.equal(second.entries.find(e => e.provider === 'codex').models[0].id, 'fixture-second-project');
    const count = async () => (await readFile(path.join(sandbox.root, 'catalog.jsonl'), 'utf8')).trim().split('\n').map(JSON.parse).filter(r => r.kind === 'spawn').length;
    const before = await count();
    await assert.rejects(client.refreshProvidersSnapshot({ cwd, providers: ['codex', 'unknown'] }));
    assert.equal(await count(), before);
    const controls = await client.listProviderControls({ provider: 'pi', cwd });
    assert.equal(controls.error, null);
    assert.deepEqual(controls.controls, []);
    // SDK may translate controls to legacy features when the server does not
    // advertise providerOptionControls. Both calls use the authenticated boundary.
    await writeFile(path.join(cwd, '.catalog-case-codex'), 'missing-models');
    assert.equal((await client.refreshProvidersSnapshot({ cwd, providers: ['codex'] })).acknowledged, true);
    const failed = await client.getProvidersSnapshot({ cwd });
    assert.equal(failed.entries.find(e => e.provider === 'codex').status, 'error');
    await writeFile(path.join(cwd, '.catalog-case-codex'), 'ok');
    assert.equal((await client.refreshProvidersSnapshot({ cwd, providers: ['codex'] })).acknowledged, true);
    const restored = await client.getProvidersSnapshot({ cwd });
    assert.equal(restored.entries.find(e => e.provider === 'codex').models[0].id, expected.codex.id);
    assert.equal(restored.snapshotHash, undefined);
    assert.equal(restored.compactSnapshot, undefined);
    assert.equal(await count(), before + 2, 'only selected provider/cwd restarts for each refresh');
    const concurrent = await Promise.all(Array.from({ length: 12 }, () => client.refreshProvidersSnapshot({ cwd, providers: ['codex'] })));
    assert(concurrent.every(result => result.acknowledged === true));
    assert.equal(await count(), before + 3, '12 overlapping manual refreshes join one provider probe');
    await client.getProvidersSnapshot({ cwd });
    // A re-fetch roundtrip lets the SDK drain the previously published pushes.
    assert(updates.some(p => p.cwd === cwd && p.entries.find(e => e.provider === 'codex')?.status === 'error'));
    assert(updates.some(p => p.cwd === cwd && p.entries.find(e => e.provider === 'codex')?.status === 'ready'));
    assert(updates.some(p => p.cwd === other));
    assert((await client.getProvidersSnapshot({ cwd: other })).entries.some(e => e.provider === 'codex' && e.models[0].id === 'fixture-second-project'));
    assert.equal((await client.fetchAgents()).entries.length, 0);
  } finally {
    unlisten();
    await subscription.release();
  }
  const releasedCount = updates.length;
  await client.refreshProvidersSnapshot({ cwd, providers: ['codex'] });
  await client.getProvidersSnapshot({ cwd });
  assert.equal(updates.length, releasedCount, 'released SDK listeners must not receive later catalog pushes');
}

async function checkDisconnectedDiscovery(client, daemon, sandbox) {
  const cwd = path.join(sandbox.root, 'cancelled-project');
  await mkdir(cwd);
  await writeFile(path.join(cwd, '.catalog-case-codex'), 'hang');
  const rows = async () => (await readFile(path.join(sandbox.root, 'catalog.jsonl'), 'utf8')).trim().split('\n').map(JSON.parse);
  const pending = client.listProviderModels('codex', { cwd }).then(() => false, () => true);
  const deadline = Date.now() + 5000;
  let childStarted = false;
  while (Date.now() < deadline && !childStarted) {
    childStarted = (await rows()).some(row => row.kind === 'child' && row.role === 'codex');
    if (!childStarted) await delay(10);
  }
  assert(childStarted, 'offline hanging probe must start its descendant');
  await withinDeadline(client.close(), 3000);
  assert.equal(await withinDeadline(pending, 3000), true, 'disconnect rejects the pending SDK query');
  daemon.assertHealthy();
  await withinDeadline(daemon.close(), 5000);
  for (const row of await rows()) {
    for (const pid of row.kind === 'spawn' ? [row.pid] : row.kind === 'child' ? [row.child_pid] : []) {
      assert(Number.isSafeInteger(pid) && pid > 1);
      assert.equal(await access(`/proc/${pid}`).then(() => true, () => false), false, 'daemon shutdown reaps the admitted probe and descendants');
    }
  }
}

try {
  for (const [version, root] of packages) {
    const reference = await load(version, root);
    report.versions.push(version);
    for (const mode of ['direct', 'relay']) {
      const sandbox = await makeSandbox();
      let daemon, client, relay;
      try {
        sandbox.env.PATH = '/usr/bin:/bin';
        // The formal binary has no Antigravity override flag. Fail closed if its
        // default name could resolve to a real executable in this allowlisted PATH.
        for (const directory of sandbox.env.PATH.split(':')) {
          assert.equal(await access(path.join(directory, 'agy'), constants.X_OK).then(() => true, () => false), false, 'default agy must be absent from the isolated PATH');
        }
        sandbox.env.RP3I_FIXTURE_ROOT = sandbox.root;
        const cwd = path.join(sandbox.root, 'project');
        const binary = path.join(sandbox.root, 'pi-catalog');
        await writeFile(binary, await readFile(new URL('./rp-3i-provider-fixture.py', import.meta.url)), { mode: 0o700 });
        const expected = await oracle(reference, cwd);
        let nativeExpected;
        if (native) {
          for (const role of ['claude', 'codex']) await writeFile(path.join(sandbox.root, `${role}-catalog`), await readFile(new URL('./rp-3i-provider-fixture.py', import.meta.url)), { mode: 0o700 });
          nativeExpected = await withinDeadline(nativeOracle(reference, sandbox, cwd), 10000);
        }
        let publicKey;
        if (mode === 'relay') {
          relay = new MockRelay();
          await relay.start();
          assertEndpoint(relay.endpoint);
          const keys = crypto.generateKeyPair();
          publicKey = crypto.exportPublicKey(keys.publicKey);
          await writeFile(path.join(sandbox.env.PASEO_HOME, 'server-id'), 'loopback-oracle\n', { mode: 0o600 });
          await writeFile(path.join(sandbox.env.PASEO_HOME, 'daemon-keypair.json'), JSON.stringify({ v: 2, publicKeyB64: publicKey, secretKeyB64: crypto.exportSecretKey(keys.secretKey) }), { mode: 0o600 });
          await writeFile(path.join(sandbox.env.PASEO_HOME, 'config.json'), JSON.stringify({ daemon: { relay: { enabled: true, endpoint: relay.endpoint, useTls: false, publicEndpoint: relay.endpoint, publicUseTls: false, requireProtectedSecurity: true } } }), { mode: 0o600 });
        } else {
          await writeFile(path.join(sandbox.env.PASEO_HOME, 'config.json'), JSON.stringify({ daemon: { relay: { enabled: false } } }), { mode: 0o600 });
        }
        daemon = await startRustDaemon(path.join(target, 'debug/paseo-daemon'), sandbox, ['--pi-binary', binary, '--claude-binary', path.join(sandbox.root, native ? 'claude-catalog' : 'missing-claude'), '--codex-binary', path.join(sandbox.root, native ? 'codex-catalog' : 'missing-codex')]);
        if (relay) {
          relay.token = daemon.clientOptions.localCredential();
          relay.secrets = ['list_provider_models_request', 'offline/fixture-project'];
          await relay.controls.take();
          let securityMode;
          client = new reference.daemon.DaemonClient({
            url: relay.url(), clientId: `rp3i-${version}`, clientType: 'cli',
            localCredential: daemon.clientOptions.localCredential,
            webSocketFactory: url => new reference.ws.WebSocket(url),
            e2ee: { enabled: true, daemonPublicKeyB64: publicKey, minimumMode: 'protected', onSecurityMode: value => { securityMode = value; } },
            reconnect: { enabled: false }, connectTimeoutMs: 5000, livenessHeartbeat: false, logger: quiet,
          });
          await withinDeadline(client.connect(), 7000);
          assert.equal(securityMode, 'protected');
        } else {
          await assert.rejects(connectClient(reference, daemon.endpoint));
          client = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
        }
        await withinDeadline(check(client, cwd, expected), 15000);
        if (native) await withinDeadline(checkNative(client, cwd, nativeExpected), 15000);
        const rows = (await readFile(path.join(sandbox.root, 'catalog.jsonl'), 'utf8')).trim().split('\n').map(JSON.parse);
        assert.equal(rows.filter(r => r.kind === 'spawn').length, native ? 3 : 1);
        assert(rows.filter(r => r.kind === 'request' && r.role === 'pi').every(r => ['get_state', 'get_available_models'].includes(r.command)));
        if (native) {
          for (const role of ['claude', 'codex']) assert.equal(rows.filter(r => r.kind === 'spawn' && r.role === role).length, 1);
          assert(rows.filter(r => r.kind === 'request' && r.role === 'codex').every(r => ['initialize', 'initialized', 'model/list', 'getUserSavedConfig', 'config/read'].includes(r.command)));
          assert(rows.filter(r => r.kind === 'request' && r.role === 'claude').every(r => r.command === 'initialize'));
        }
        if (snapshots) await withinDeadline(checkSnapshots(client, cwd, nativeExpected, sandbox), 15000);
        report.checks.push({ version, mode, status: 'passed', rpc: ['models', 'modes', 'features', 'available', 'snapshot', ...(snapshots ? ['refresh', 'snapshot_push', 'controls'] : [])], ...(snapshots ? { snapshot_features: true, selected_refresh_processes: 1, same_key_concurrent_refreshes: 12, concurrent_refresh_processes: 1, cwd_isolation: true, legacy_sdk_push_and_release: true, refresh_recovery: true, invalid_refresh_zero_spawn: true } : {}), same_key_requests: 12, pi_processes: 1, real_server_pi_mapping: true, ...(native ? { native_no_prompt_protocols: ['claude', 'codex'], native_same_key_requests_per_provider: 12, native_processes_per_provider: 1, real_server_codex_model_reader: true, real_claude_sdk_initialization: true, fulfilled_modes_only: true } : {}), unknown_provider_error: true, no_agents_created: true, ...(relay ? { security: 'protected', ciphertext_frames: relay.wireFrames } : { unauthenticated_rejected: true }) });
        daemon.assertHealthy();
        if (snapshots) {
          await checkDisconnectedDiscovery(client, daemon, sandbox);
          client = daemon = undefined;
          report.checks.at(-1).disconnect_rejects_pending_sdk_query = true;
          report.checks.at(-1).shutdown_reaps_probe_and_descendants = true;
        }
      } finally {
        await client?.close();
        try { await daemon?.close(); } finally { try { if (relay?.wss) await relay.stop(); } finally { await sandbox.cleanup(); } }
      }
    }
  }
} catch (error) {
  report.status = 'failed';
  // Assertion metadata is useful, but never serialize upstream messages, paths, frames or env.
  report.error = { code: /^[A-Z_]{1,80}$/.test(error.code ?? '') ? error.code : 'CATALOG_COMPAT_FAILED', operator: error.operator ?? null };
}
await writeFile(path.join(evidence, `rp-3i-node-catalog-${stage}.json`), `${JSON.stringify(report, null, 2)}\n`, { mode: 0o600 });
console.log(JSON.stringify(report));
if (report.status !== 'passed') process.exitCode = 1;
