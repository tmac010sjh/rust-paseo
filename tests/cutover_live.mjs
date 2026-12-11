// Real cutover rehearsal worker. All data arguments are inside the Python-owned
// temporary sandbox; this program never accepts an arbitrary daemon home.
import assert from 'node:assert/strict';
import { access, readFile, stat } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { loadReference, isolatedEnv, makeSandbox, withinDeadline, runProcess, runCli } from './node_compat/harness.mjs';
import { startRustDaemon, startManagedDaemon } from './node_compat/daemon.mjs';
import { startNodeDaemon, prepareProject, until } from './node_compat/integration.mjs';
import { connectClient } from './node_compat/oracle.mjs';

const ROOT = fileURLToPath(new URL('../', import.meta.url));
const TARGET = '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack/release/paseo-daemon';
export const GREY_TITLE = 'isolated grey write retained after rollback';
export const GREY_LABELS = { purpose: 'offline-rehearsal', cutover: 'retained-on-rust' };

export async function live(root, binary) {
  assert.equal(binary, TARGET);
  assert.equal(path.dirname(root), '/tmp');
  assert(path.basename(root).startsWith('paseo-cutover-'));
  assert.equal((await stat(root)).mode & 0o777, 0o700);
  assert.equal(await readFile(path.join(root, '.cutover-live'), 'utf8'), 'synthetic-cutover-live-v1\n');
  const reference = await loadReference();
  const corpus = JSON.parse(await readFile(path.join(ROOT, 'tests/fixtures/cutover/synthetic_home.json'), 'utf8'));
  const sandbox = { root, env: isolatedEnv(root) };
  sandbox.env.PASEO_HOME = path.join(root, 'load-home');
  const nodeSandbox = await makeSandbox();
  const checks = [];
  let rust, node, proxy, client;
  const check = async (name, operation) => {
    const start = performance.now();
    const value = await operation();
    checks.push({ name, status: 'passed', elapsed_ms: Math.round((performance.now() - start) * 1000) / 1000 });
    return value;
  };
  const route = async (action, extra = []) => {
    const result = await runProcess('python3', ['-B', path.join(ROOT, 'scripts/cutover_route.py'), action,
      '--root', root, ...extra], { sandbox, timeoutMs: 2500 });
    assert.equal(result.code, 0);
    assert.equal(JSON.parse(result.stdout).status, 'passed');
  };
  const connect = options => connectClient(reference, proxy.endpoint, options);
  async function inspectMigration(c) {
    const projects = (await withinDeadline(c.listProjects(), 10000)).projects;
    assert.deepEqual(projects.map(p => p.projectId), ['project-synthetic']);
    assert.equal(projects[0].projectRootPath, '/synthetic/项目');
    const workspaces = (await withinDeadline(c.fetchWorkspaces(), 10000)).entries;
    assert.deepEqual(workspaces.map(w => w.id), ['workspace-synthetic']);
    assert.equal(workspaces[0].projectId, 'project-synthetic');
    assert.equal(workspaces[0].workspaceDirectory, '/synthetic/项目');
    for (const name of ['agents/synthetic-project/agent-active.json', 'agents/agent-archived.json']) {
      const original = corpus.files[name].value;
      const result = await withinDeadline(c.fetchAgent(original.id), 5000);
      assert.equal(result.agent.id, original.id);
      assert.equal(result.agent.provider, original.provider);
      assert.equal(result.agent.cwd, original.cwd);
      assert.equal(result.agent.workspaceId ?? null, original.workspaceId ?? null);
      assert.equal(result.agent.archivedAt ?? null, original.archivedAt ?? null);
    }
    const active = (await c.fetchAgents()).entries;
    assert.deepEqual(active.map(a => a.agent?.id ?? a.id), ['agent-active']);
  }
  let restoredMs;
  try {
    await prepareProject(sandbox);
    rust = await check('rust-daemon.start-migrated-copy', () => startRustDaemon(binary, sandbox, [
      '--pi-binary', path.join(root, 'unavailable-pi'), '--claude-binary', path.join(root, 'unavailable-claude'),
      '--codex-binary', path.join(root, 'unavailable-codex'),
    ]));
    await prepareProject(nodeSandbox);
    node = await check('node-daemon.start-independent-home', () => startNodeDaemon(reference, nodeSandbox));
    await check('routing.initialize-in-exiting-child', () => route('init', ['--node', node.endpoint, '--rust', rust.endpoint]));
    proxy = await check('proxy.start-route-consumer', () => startManagedDaemon('python3', ['-B',
      path.join(ROOT, 'scripts/cutover_proxy.py'), '--root', root], { sandbox }));
    client = await check('node-through-proxy.auth-and-status', async () => {
      const c = await connect(node.clientOptions);
      assert.equal((await withinDeadline(c.getDaemonStatus({ includeProviders: false, timeout: 2000 }), 2500)).pid, node.pid);
      return c;
    });
    // switch occurs in a separate controller process, which exits before reconnect.
    const oldClient = client;
    await check('routing.switch-exits-and-drains-old-connection', async () => {
      await route('switch');
      await until(async () => oldClient.isConnected, v => v === false, 3000);
      await oldClient.close(); client = null;
    });
    client = await check('rust-through-proxy.auth-and-status', async () => {
      const c = await connect(rust.clientOptions);
      assert.equal((await c.getDaemonStatus({ includeProviders: false, timeout: 2000 })).pid, rust.pid);
      return c;
    });
    await check('migrated-api.all-ids-archives-and-associations', () => inspectMigration(client));
    await check('migrated-cli.original-node-cli-to-rust-direct-endpoint', async () => {
      assert.equal((await runCli(reference, rust.endpoint, ['status'], sandbox)).data.connectedDaemon, 'reachable');
      assert.deepEqual((await runCli(reference, rust.endpoint, ['project', 'ls'], sandbox)).data.map(p => p.projectId), ['project-synthetic']);
      assert.deepEqual((await runCli(reference, rust.endpoint, ['workspace', 'ls'], sandbox)).data.map(w => w.workspaceId), ['workspace-synthetic']);
      for (const id of ['agent-active', 'agent-archived'])
        assert.equal((await runCli(reference, rust.endpoint, ['inspect', id], sandbox)).data.Id, id);
    });
    await check('migrated-cli.rust-cli-to-original-node-daemon', async () => {
      const binaryCli = path.join(path.dirname(binary), 'rust-paseo');
      assert.equal((await runCli(reference, node.endpoint, ['status'], nodeSandbox, binaryCli)).data.connectedDaemon, 'reachable');
      assert.deepEqual((await runCli(reference, node.endpoint, ['project', 'ls'], nodeSandbox, binaryCli)).data, []);
      assert.deepEqual((await runCli(reference, node.endpoint, ['workspace', 'ls'], nodeSandbox, binaryCli)).data, []);
      assert.equal((await runCli(reference, node.endpoint, ['inspect', 'missing-cutover-agent'], nodeSandbox, binaryCli)).code, 1);
    });
    await check('grey-write.real-api-acknowledgement', async () => {
      await withinDeadline(client.updateAgent('agent-active', { name: GREY_TITLE, labels: GREY_LABELS }), 5000);
      const observed = (await client.fetchAgent('agent-active')).agent;
      assert.equal(observed.title, GREY_TITLE);
      assert.deepEqual(observed.labels, GREY_LABELS);
    });
    await check('candidate-fault.stop-only-isolated-rust-process', async () => {
      await rust.close();
      rust = null;
      await until(async () => client.isConnected, v => v === false, 3000);
    });
    await check('rollback.cross-process-to-reauthenticated-status-under-10s', async () => {
      const started = performance.now();
      await route('rollback');
      // include old socket drainage and a brand-new SDK authentication/RPC.
      await until(async () => client.isConnected, v => v === false, 3000);
      await client.close(); client = null;
      client = await connect(node.clientOptions);
      const status = await client.getDaemonStatus({ includeProviders: false, timeout: 2000 });
      assert.equal(status.pid, node.pid);
      restoredMs = performance.now() - started;
      assert(restoredMs < 10000);
    });
    await check('rollback.retry-new-process-preserves-route-and-journal', async () => {
      const files = ['route.json', 'rollback.json'];
      const before = await Promise.all(files.map(f => readFile(path.join(root, 'routing', f))));
      const stats = await Promise.all(files.map(f => stat(path.join(root, 'routing', f), { bigint: true })));
      await route('rollback');
      for (let i = 0; i < files.length; i++) {
        assert.deepEqual(await readFile(path.join(root, 'routing', files[i])), before[i]);
        const after = await stat(path.join(root, 'routing', files[i]), { bigint: true });
        for (const k of ['ino', 'size', 'mtimeNs', 'ctimeNs']) assert.equal(after[k], stats[i][k]);
      }
    });
    await check('grey-write.node-home-independent', async () => {
      assert.deepEqual((await client.fetchAgents()).entries, []);
      assert.deepEqual((await client.listProjects()).projects, []);
    });
    await client.close(); client = null;
    await check('proxy.consumer-restart-reads-persisted-rollback', async () => {
      await proxy.close(); proxy = null;
      proxy = await startManagedDaemon('python3', ['-B', path.join(ROOT, 'scripts/cutover_proxy.py'), '--root', root], { sandbox });
      client = await connect(node.clientOptions);
      assert.equal((await client.getDaemonStatus({ includeProviders: false, timeout: 2000 })).pid, node.pid);
    });
    await client.close(); client = null;
    await check('grey-write.rust-restart-preserves-acknowledged-write', async () => {
      rust = await startRustDaemon(binary, sandbox, ['--pi-binary', path.join(root, 'unavailable-pi'),
        '--claude-binary', path.join(root, 'unavailable-claude'), '--codex-binary', path.join(root, 'unavailable-codex')]);
      client = await connectClient(reference, rust.endpoint, rust.clientOptions);
      await inspectMigration(client);
      const agent = (await client.fetchAgent('agent-active')).agent;
      assert.equal(agent.title, GREY_TITLE);
      assert.deepEqual(agent.labels, GREY_LABELS);
    });
    return { schema_version: 1, status: 'passed', scope: 'isolated_real_daemon_cutover', ready_for_production: false,
      checks, rollback: { elapsed_ms: Math.round(restoredMs * 1000) / 1000, budget_ms: 10000,
        measurement: 'rollback_child_spawn_to_new_sdk_auth_and_successful_node_status', restored: true },
      write_policy: 'retain_rust_home_for_review_no_automatic_merge_into_node', baseline_version: '0.18.2' };
  } finally {
    await client?.close();
    try { await proxy?.close(); }
    finally {
      try { await rust?.close(); }
      finally { try { await node?.close(); } finally { await nodeSandbox.cleanup(); } }
    }
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  let report;
  try { report = await live(process.argv[2], process.argv[3]); }
  catch (e) { report = { status: 'failed', error_code: e.code ?? 'LIVE_ASSERTION_FAILED',
    // Only source line numbers for a reproducible failure, never assertion values.
    source_lines: [...(e.stack ?? '').matchAll(/(?:cutover_live\.mjs|daemon\.mjs|harness\.mjs):(\d+):\d+/g)].map(m => Number(m[1])) };
    process.exitCode = 2; }
  process.stdout.write(`${JSON.stringify(report)}\n`);
}
