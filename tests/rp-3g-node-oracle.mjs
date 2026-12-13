#!/usr/bin/env node
// Real upstream daemon, SDK and ws differential tests, always offline/isolated.
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { createConnection } from 'node:net';
import { readFile, mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { ROOT, assertEndpoint, loadReference, makeSandbox, runCli, withinDeadline } from './node_compat/harness.mjs';
import { startManagedDaemon } from './node_compat/daemon.mjs';
import { startControlledRust, prepareProject } from './node_compat/integration.mjs';
import { connectClient } from './node_compat/oracle.mjs';

const target = process.env.CARGO_TARGET_DIR;
assert(target && ['wt-rp-3g-hosted-client-compat', 'wt-merge-integration-main'].includes(path.basename(target)), 'explicit task or integration target required');
const outputRoot = path.resolve(process.env.RP3G_EVIDENCE_DIR ?? path.join(ROOT, 'docs/validation'));
assert(outputRoot.startsWith(`${path.resolve(ROOT)}${path.sep}`), 'evidence must stay inside the current worktree');
await mkdir(outputRoot, { recursive: true });
const reference = await loadReference();
const cliRoot = path.dirname(path.dirname(reference.cliEntry));
const require = createRequire(path.join(cliRoot, 'package.json'));
const report = { schema_version: 1, scope: 'rp-3g-readonly-node-oracle', baseline: '0.18.2', status: 'passed',
  ready_for_production: false, results: {}, performance: null };
async function start(kind, sandbox) {
  if (kind === 'rust') return startControlledRust(path.join(target, 'debug/paseo-daemon'), sandbox);
  const daemon = await startManagedDaemon(process.execPath, [path.join(ROOT, 'tests/rp-3g-node-worker.mjs'), cliRoot, sandbox.root], { sandbox, readyTimeoutMs: 30000, shutdownTimeoutMs: 8000 });
  const credential = (await readFile(path.join(sandbox.root, 'node/.paseo/local-credential'), 'utf8')).trim();
  return { ...daemon, clientOptions: { localCredential: () => credential } };
}
async function upgrade(endpoint, headers, requested) {
  assertEndpoint(endpoint);
  return withinDeadline(new Promise((resolve, reject) => {
    const socket = createConnection({ host: '127.0.0.1', port: Number(endpoint.split(':')[1]) });
    let bytes = '';
    socket.on('connect', () => socket.write(`GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n${headers}\r\n`));
    socket.on('data', chunk => {
      bytes += chunk.toString();
      if (!bytes.includes('\r\n\r\n')) return;
      const head = bytes.split('\r\n\r\n')[0];
      const status = Number(head.split(' ')[1]);
      const selected = head.split('\r\n').find(line => /^sec-websocket-protocol:/i.test(line))?.split(':').slice(1).join(':').trim();
      // Only indexes, never the protocol itself, leave this operation.
      resolve({ status, selected_index: selected === undefined ? null : requested.indexOf(selected) });
      socket.destroy();
    });
    socket.on('error', () => { socket.destroy(); reject(new Error('upgrade failed')); });
  }), 5000);
}
async function strictUpgrade(endpoint) {
  assertEndpoint(endpoint);
  return withinDeadline(new Promise(resolve => {
    const ws = new reference.ws.WebSocket(`ws://${endpoint}/ws`, ['paseo.bearer.synthetic'], { handshakeTimeout: 3000 });
    ws.on('open', () => { resolve(true); ws.close(); });
    ws.on('error', () => { resolve(false); ws.terminate(); });
  }), 4000);
}
try {
  for (const kind of ['node', 'rust']) {
    report.results[kind] = {};
    for (const passwordEnabled of [false, true]) {
      const sandbox = await makeSandbox();
      let daemon, client;
      try {
        const password = passwordEnabled ? await require('bcryptjs').hash('synthetic-password', 4) : undefined;
        await writeFile(path.join(sandbox.env.PASEO_HOME, 'config.json'), JSON.stringify({ daemon: { auth: { mode: 'nodeCompatible', ...(password ? { password } : {}) }, relay: { enabled: false } } }), { mode: 0o600 });
        await prepareProject(sandbox);
        daemon = await start(kind, sandbox);
        const cases = [
          ['no-protocol', '', []],
          ['ordinary', 'Sec-WebSocket-Protocol: ordinary\r\n', ['ordinary']],
          ['multi', 'Sec-WebSocket-Protocol: ordinary, paseo.bearer.synthetic, last\r\n', ['ordinary', 'paseo.bearer.synthetic', 'last']],
          ['multiple-headers', 'Sec-WebSocket-Protocol: ordinary\r\nSec-WebSocket-Protocol: paseo.bearer.synthetic\r\n', ['ordinary', 'paseo.bearer.synthetic']],
          ['empty-bearer', 'Sec-WebSocket-Protocol: paseo.bearer.\r\n', ['paseo.bearer.']],
          ['dotted-bearer', 'Sec-WebSocket-Protocol: paseo.bearer.a.b\r\n', ['paseo.bearer.a.b']],
          ['incomplete-bearer', 'Sec-WebSocket-Protocol: paseo.bearer\r\n', ['paseo.bearer']],
        ];
        for (const [i, invalid] of ['', ',ordinary', 'ordinary,', 'ordinary,,last', 'ordinary, ordinary', 'ordinary, bad/value', 'ordinary, bad value', 'ordinary, "quoted"'].entries()) {
          cases.push([`invalid-${i}`, `Sec-WebSocket-Protocol: ${invalid}\r\n`, []]);
        }
        const results = {};
        for (const [id, header, protocols] of cases) results[id] = await upgrade(daemon.endpoint, header, protocols);
        results.strict_open = await strictUpgrade(daemon.endpoint);
        report.results[kind][passwordEnabled ? 'password' : 'open'] = results;
        if (!passwordEnabled) {
          client = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
          const sub = path.join(sandbox.root, 'project/selected');
          await mkdir(sub);
          const added = await client.addProject(sub);
          assert.equal(added.error, null);
          assert.equal(added.project.projectRootPath, sub);
          const repeated = await Promise.all(Array.from({ length: 12 }, () => client.addProject(sub)));
          assert(repeated.every(p => p.project.projectId === added.project.projectId));
          const root = await client.addProject(path.join(sandbox.root, 'project'));
          assert.notEqual(root.project.projectId, added.project.projectId);
          assert.equal((await client.listProjects()).projects.length, 2);
          const cliAdd = await runCli(reference, daemon.endpoint, ['project', 'create', sub], sandbox);
          assert.equal(cliAdd.code, 0);
          const cliList = await runCli(reference, daemon.endpoint, ['project', 'ls'], sandbox);
          assert.equal(cliList.code, 0);
          assert(cliList.data.some(entry => entry.projectId === added.project.projectId && entry.path === sub));
          const ws = await client.createWorkspace({ source: { kind: 'directory', projectId: added.project.projectId, path: sub } });
          assert.equal(ws.error, null);
          assert.equal(ws.workspace.projectId, added.project.projectId);
          const agent = await client.createAgent({ provider: 'claude', cwd: sub, workspaceId: ws.workspace.id, title: 'offline placement' });
          const detail = await client.fetchAgent(agent.id);
          assert.equal(detail.project.projectKey, added.project.projectId);
          const missing = await client.addProject(path.join(sandbox.root, 'absent'));
          assert.equal(missing.project, null);
          assert.equal(missing.errorCode, 'directory_not_found');
          await client.close(); client = null;
          await daemon.close(); daemon = null;
          daemon = await start(kind, sandbox);
          client = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
          assert.equal((await client.addProject(sub)).project.projectId, added.project.projectId);
          const entries = (await client.fetchWorkspaces()).entries;
          assert(entries.some(entry => entry.id === ws.workspace.id && entry.projectId === added.project.projectId));
          report.results[kind].sdk = { repeated_concurrent_adds: 12, distinct_selected_subdirectory: true,
            workspace_foreign_key: true, agent_placement_uses_project_id: true, legacy_node_cli_project_create_and_list: true,
            missing_directory_no_project: true, persisted_reopen: true };
        }
        daemon.assertHealthy();
      } finally {
        await client?.close();
        try { await daemon?.close(); } finally { await sandbox.cleanup(); }
      }
    }
  }
  assert.deepEqual(report.results.rust.open, report.results.node.open);
  assert.deepEqual(report.results.rust.password, report.results.node.password);
  assert.deepEqual(report.results.rust.sdk, report.results.node.sdk);
} catch (error) {
  report.status = 'failed';
  report.error_code = /^[A-Z_]{1,80}$/.test(error.code ?? '') ? error.code : 'NODE_CONTRACT_FAILED';
}
await writeFile(path.join(outputRoot, 'rp-3g-node-oracle-round1.json'), `${JSON.stringify(report, null, 2)}\n`, { mode: 0o600 });
console.log(JSON.stringify(report));
if (report.status !== 'passed') process.exitCode = 1;
