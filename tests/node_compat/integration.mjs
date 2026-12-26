import assert from 'node:assert/strict';
import { access, copyFile, chmod, mkdir, readFile, stat, writeFile } from 'node:fs/promises';
import { constants } from 'node:fs';
import path from 'node:path';
import { hostname } from 'node:os';
import {
  BASELINE, ROOT, CompatFailure, assertEndpoint, assertCliArgs, check, compareJson, makeSandbox,
  normalizeCli, runProcess, withinDeadline,
} from './harness.mjs';
import { connectClient } from './oracle.mjs';
import { startManagedDaemon, startRustDaemon } from './daemon.mjs';

// The integration gate must exercise binaries built from its own checked tree.
// Keep the source task fallback for standalone replay; Cargo's explicit target wins.
export const TASK_TARGET = path.resolve(process.env.CARGO_TARGET_DIR
  ?? '/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4a-node-client-compat-e2e');
// Git placement and persistence can outlive the generic 2s Oracle deadline on
// the shared acceptance host. Bound each real resource request without retries;
// timings remain in the report and are not a performance/SLO assertion.
export const RESOURCE_REQUEST_TIMEOUT_MS = 10000;
export const PROMPT = '兼容验收 UTF-8\n$(literal text)';
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

export async function until(operation, predicate, timeoutMs = 5000) {
  const end = performance.now() + timeoutMs;
  do {
    const value = await withinDeadline(operation(), Math.min(timeoutMs, 3000));
    if (predicate(value)) return value;
    await delay(20);
  } while (performance.now() < end);
  throw new CompatFailure('STATE_TIMEOUT', 'Expected isolated daemon state was not observed');
}

export async function prepareProject(sandbox) {
  const result = await runProcess('git', ['init', '--initial-branch=compat'], { sandbox });
  assert.equal(result.code, 0);
}

export async function publishDiscovery(daemon, sandbox) {
  const file = path.join(sandbox.env.PASEO_HOME, 'paseo.pid');
  try {
    const current = JSON.parse(await readFile(file, 'utf8'));
    if (current.pid !== daemon.pid || current.listen !== daemon.endpoint) {
      throw new Error('mismatched test instance');
    }
    // The managed Rust runtime owns this record. Preserve its exact bytes so
    // PID release and execution recovery still verify the published identity.
    return;
  } catch (error) {
    if (error.code !== 'ENOENT') {
      throw new CompatFailure('DAEMON_DISCOVERY_INVALID', 'Test daemon discovery record is invalid');
    }
  }
  // The upstream test fixture may omit discovery. Publish only into a missing
  // file; never replace a lifecycle owner's metadata or race another publisher.
  await writeFile(file, JSON.stringify({
    pid: daemon.pid, listen: daemon.endpoint, startedAt: new Date().toISOString(),
    hostname: hostname(), uid: process.getuid(),
  }), { mode: 0o600, flag: 'wx' });
}

export async function startControlledRust(binary, sandbox, { mcpEndpoint } = {}) {
  const bin = path.join(sandbox.root, 'bin');
  await mkdir(bin, { recursive: true, mode: 0o700 });
  for (const name of ['pi', 'claude']) {
    const target = path.join(bin, `${name}-offline`);
    await copyFile(path.join(ROOT, 'tests/node_compat/controlled-provider.py'), target);
    await chmod(target, 0o700);
  }
  const daemon = await startRustDaemon(binary, sandbox, [
    ...(mcpEndpoint ? ['--mcp-listen', assertEndpoint(mcpEndpoint)] : []),
    '--pi-binary', path.join(bin, 'pi-offline'),
    '--claude-binary', path.join(bin, 'claude-offline'),
    '--codex-binary', path.join(bin, 'unavailable-codex'),
  ]);
  await publishDiscovery(daemon, sandbox);
  return { ...daemon, controlled: true, kind: 'rust' };
}

export async function startNodeDaemon(reference, sandbox) {
  const cliRoot = path.dirname(path.dirname(reference.cliEntry));
  const serverPackage = JSON.parse(await readFile(path.join(cliRoot, 'node_modules/@getpaseo/server/package.json'), 'utf8'));
  if (serverPackage.version !== BASELINE) throw new CompatFailure('BASELINE_MISMATCH', 'Original Node server must match the reference version');
  reference.versions.server = serverPackage.version;
  sandbox.env.PASEO_HOME = path.join(sandbox.root, 'node/.paseo');
  const daemon = await startManagedDaemon(process.execPath, [
    path.join(ROOT, 'tests/node_compat/node-daemon-worker.mjs'), cliRoot, sandbox.root,
  ], { sandbox, readyTimeoutMs: 30000, shutdownTimeoutMs: 5000 });
  try {
    const credentialPath = path.join(sandbox.env.PASEO_HOME, 'local-credential');
    const credential = (await readFile(credentialPath, 'utf8')).trim();
    assert(/^[A-Za-z0-9_-]{43}$/.test(credential));
    assert.equal((await stat(credentialPath)).mode & 0o077, 0);
    await publishDiscovery(daemon, sandbox);
    return { ...daemon, clientOptions: { localCredential: () => credential }, controlled: true, kind: 'node' };
  } catch {
    await daemon.close();
    throw new CompatFailure('NODE_CREDENTIAL_INVALID', 'Could not load isolated Node credential');
  }
}

// Separate capability-gated runner. The general research runner still forbids run.
export async function controlledCli(reference, daemon, sandbox, args, rustCli) {
  assertEndpoint(daemon.endpoint);
  if (!daemon.controlled) throw new CompatFailure('UNCONTROLLED_DAEMON', 'run requires a daemon with offline providers');
  if (args[0] === 'run') {
    // Only fixed offline provider vectors from this suite; no target/provider overrides.
    assert.equal(args.length, 8);
    assert.deepEqual(args.slice(2), ['--provider', 'claude', '--mode', 'bypassPermissions', '--wait-timeout', '5s']);
  } else assertCliArgs(args);
  const command = rustCli ?? process.execPath;
  const prefix = rustCli ? [] : [reference.cliEntry];
  const result = await runProcess(command, [...prefix, ...args, '--host', daemon.endpoint, '--json'], { sandbox, timeoutMs: 15000 });
  if (result.signal !== null || result.code === null) throw new CompatFailure('CLI_SIGNAL', 'Controlled CLI terminated');
  const channel = result.code === 0 ? 'stdout' : 'stderr';
  if (result.code !== 0 && result.stdout.trim()) throw new CompatFailure('CLI_WRONG_CHANNEL', 'CLI failure wrote stdout');
  let data;
  try { data = JSON.parse(result[channel]); }
  catch { throw new CompatFailure('CLI_INVALID_JSON', `Controlled CLI ${args[0]} did not return JSON`); }
  if (result.code !== 0) {
    // Only stable public error codes, never arbitrary child diagnostics.
    const code = data?.error?.code;
    if (typeof code === 'string' && /^[A-Z_]{1,80}$/.test(code)) return { code: result.code, channel, data, errorCode: code };
  }
  return { code: result.code, channel, data };
}

export const runArgs = (prompt = PROMPT) => ['run', prompt, '--provider', 'claude', '--mode', 'bypassPermissions', '--wait-timeout', '5s'];
export async function successfulCli(reference, daemon, sandbox, args, rustCli) {
  const result = await controlledCli(reference, daemon, sandbox, args, rustCli);
  if (result.code !== 0) throw new CompatFailure(result.errorCode ?? 'CLI_FAILED', `Controlled CLI ${args[0]} failed`);
  return result.data;
}

export async function exerciseLiveSdk(reference, report, binary) {
  const sandbox = await makeSandbox();
  let daemon, client, subscription;
  const prefix = 'node-sdk-to-rust';
  try {
    await prepareProject(sandbox);
    daemon = await check(report, `${prefix}.start`, () => startControlledRust(binary, sandbox));
    await check(report, `${prefix}.auth-required`, async () => {
      await assert.rejects(connectClient(reference, daemon.endpoint), error => error.reason === 'password_required');
    });
    await check(report, `${prefix}.auth-incorrect`, async () => {
      const token = daemon.clientOptions.localCredential();
      await assert.rejects(connectClient(reference, daemon.endpoint, { localCredential: () => `${token[0] === 'A' ? 'B' : 'A'}${token.slice(1)}` }),
        error => error.reason === 'incorrect_password');
    });
    client = await check(report, `${prefix}.hello`, () => connectClient(reference, daemon.endpoint, daemon.clientOptions));
    await check(report, `${prefix}.status`, async () => {
      const status = await withinDeadline(client.getDaemonStatus({ includeProviders: false, timeout: 1500 }));
      assert.equal(status.pid, daemon.pid);
      assert.equal(status.listen, daemon.endpoint);
      assert(Number.isFinite(Date.parse(status.startedAt)));
    });
    const project = await check(report, `${prefix}.project`, async () => {
      const result = await withinDeadline(client.addProject(path.join(sandbox.root, 'project')), RESOURCE_REQUEST_TIMEOUT_MS, 'project.create');
      assert.equal(result.error, null);
      assert.deepEqual((await withinDeadline(client.listProjects(), RESOURCE_REQUEST_TIMEOUT_MS, 'project.list')).projects, [result.project]);
      return result.project;
    });
    const workspace = await check(report, `${prefix}.workspace`, async () => {
      const result = await withinDeadline(client.createWorkspace({ source: { kind: 'directory', path: path.join(sandbox.root, 'project') }, title: 'compat SDK' }),
        RESOURCE_REQUEST_TIMEOUT_MS, 'workspace.create');
      assert.equal(result.error, null);
      // Must be directly visible through the real SDK, including without agents.
      assert((await withinDeadline(client.fetchWorkspaces(), RESOURCE_REQUEST_TIMEOUT_MS, 'workspace.list')).entries.some(ws => ws.id === result.workspace.id));
      return result.workspace;
    });
    const events = [];
    const agent = await check(report, `${prefix}.create`, async () => {
      const result = await withinDeadline(client.createAgent({
        provider: 'claude', cwd: path.join(sandbox.root, 'project'), workspaceId: workspace.id,
        title: 'compat SDK', idempotencyKey: 'compat-sdk-create', onEvent: event => events.push(event),
      }), 6000);
      assert.equal(result.provider, 'claude');
      assert.equal(result.workspaceId, workspace.id);
      return result;
    });
    await check(report, `${prefix}.modern-creation-receipt`, async () => {
      assert.equal(client.getLastServerInfoMessage().features.creationLifecycle, true);
      assert(events.length >= 1);
      assert.equal(events.at(-1).phase, 'completed');
      assert.equal(events.at(-1).agent.id, agent.id);
      assert.equal(events.at(-1).idempotencyKey, 'compat-sdk-create');
      assert(events.every((e, i) => i === 0 || e.revision > events[i - 1].revision));
    });
    await check(report, `${prefix}.server-idempotent-create`, async () => {
      const independent = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
      try {
        const replay = await withinDeadline(independent.createAgent({ provider: 'claude', cwd: path.join(sandbox.root, 'project'),
          workspaceId: workspace.id, title: 'compat SDK', idempotencyKey: 'compat-sdk-create' }), 5000);
        assert.equal(replay.id, agent.id);
        assert.equal((await client.fetchAgents()).entries.length, 1);
      } finally { await independent.close(); }
    });
    await check(report, `${prefix}.stream-and-send`, async () => {
      const messages = [];
      subscription = client.subscribeAgentTimeline(agent.id, message => messages.push(message));
      await withinDeadline(subscription.ready, 3000);
      await withinDeadline(client.sendMessage(agent.id, PROMPT), 6000);
      await until(async () => messages, values => values.some(m => m.type === 'agent_stream'));
      const timeline = await until(() => client.fetchAgentTimeline(agent.id, { limit: 100, timeout: 1500 }),
        page => page.entries.some(e => e.item.type === 'assistant_message' && e.item.text === `compat-reply:${PROMPT}`));
      assert(timeline.entries.some(e => e.item.type === 'user_message' && e.item.text === PROMPT));
      assert(messages.some(m => m.type === 'agent_stream'));
    });
    await check(report, `${prefix}.cancel-running`, async () => {
      await withinDeadline(client.sendMessage(agent.id, 'compat-hold'), 5000);
      await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'running');
      await withinDeadline(client.cancelAgent(agent.id), 5000);
      await until(() => client.fetchAgent(agent.id), r => r.agent.status === 'idle');
    });
    const archived = await check(report, `${prefix}.archive`, async () => {
      const response = await withinDeadline(client.archiveAgent(agent.id));
      assert(Number.isFinite(Date.parse(response.archivedAt)));
      assert.equal((await client.fetchAgent(agent.id)).agent.archivedAt, response.archivedAt);
      assert.equal((await client.fetchAgents()).entries.length, 0);
      return response;
    });
    await check(report, `${prefix}.restart-persistence`, async () => {
      const serverId = client.getLastServerInfoMessage().serverId;
      subscription?.(); subscription = null;
      await client.close(); client = null;
      await daemon.close(); daemon = null;
      daemon = await startControlledRust(binary, sandbox);
      client = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
      assert.equal(client.getLastServerInfoMessage().serverId, serverId);
      assert.equal((await client.fetchAgent(agent.id)).agent.archivedAt, archived.archivedAt);
      const timeline = await client.fetchAgentTimeline(agent.id, { limit: 100, timeout: 1500 });
      assert(timeline.entries.some(e => e.item.text === PROMPT));
      assert.equal((await client.listProjects()).projects[0].projectId, project.projectId);
    });
    await check(report, `${prefix}.cleanup-directory`, async () => {
      await client.archiveWorkspace(workspace.id);
      assert.equal((await client.fetchWorkspaces()).entries.length, 0);
      await client.removeProject(project.projectId);
      assert.equal((await client.listProjects()).projects.length, 0);
    });
    daemon.assertHealthy();
  } finally {
    subscription?.();
    await client?.close();
    try { await daemon?.close(); } finally { await sandbox.cleanup(); }
  }
}

export async function exerciseLiveCli(reference, report, binaries, kind) {
  const sandbox = await makeSandbox();
  let daemon, observer;
  const rustCli = kind === 'node' ? binaries.cli : undefined;
  const prefix = kind === 'node' ? 'rust-cli-to-node' : 'node-cli-to-rust';
  const initialPrompt = kind === 'node' ? 'Respond with exactly: reverse-compat-中文' : PROMPT;
  const secondPrompt = kind === 'node' ? 'Respond with exactly: reverse-second-中文' : 'compat second message';
  try {
    await prepareProject(sandbox);
    daemon = await check(report, `${prefix}.start`, () => kind === 'node' ? startNodeDaemon(reference, sandbox) : startControlledRust(binaries.daemon, sandbox));
    observer = await connectClient(reference, daemon.endpoint, daemon.clientOptions);
    const cli = args => successfulCli(reference, daemon, sandbox, args, rustCli);
    const diff = async args => {
      const actual = await controlledCli(reference, daemon, sandbox, args, rustCli);
      assert.equal(actual.code, args.includes('missing-compat-agent') ? 1 : 0);
      if (rustCli) {
        const original = await controlledCli(reference, daemon, sandbox, args);
        compareJson(normalizeCli(actual), normalizeCli(original));
      }
      return actual.data;
    };
    await check(report, `${prefix}.status`, async () => {
      const status = await withinDeadline(observer.getDaemonStatus({ includeProviders: false, timeout: 1500 }));
      assert.equal(status.pid, daemon.pid);
      assert(Number.isFinite(Date.parse(status.startedAt)));
      assert.equal((await diff(['status'])).connectedDaemon, 'reachable');
    });
    const project = await check(report, `${prefix}.project-create-list`, async () => {
      const project = await cli(['project', 'create', path.join(sandbox.root, 'project')]);
      assert((await diff(['project', 'ls'])).some(p => p.projectId === project.projectId));
      return project;
    });
    const agent = await check(report, `${prefix}.run-offline-provider`, async () => {
      const created = await cli(runArgs(initialPrompt));
      assert.equal(created.status, 'completed');
      assert.equal(created.provider, 'claude');
      assert.equal(typeof created.agentId, 'string');
      return created;
    });
    await check(report, `${prefix}.inspect-list-workspace`, async () => {
      assert.equal((await diff(['inspect', agent.agentId])).Id, agent.agentId);
      assert((await diff(['ls', '--all', '--global'])).some(a => a.id === agent.agentId));
      assert((await diff(['workspace', 'ls'])).length >= 1);
    });
    await check(report, `${prefix}.logs-send-side-effects`, async () => {
      const logs = (await diff(['logs', agent.agentId, '--tail', '100'])).items;
      if (kind === 'node') {
        // Upstream's fake provider history has assistant rows for initialPrompt.
        // Assert exact prompt delivery at its documented hook plus exact reply.
        const delivered = (await readFile(path.join(sandbox.root, 'node-peer.jsonl'), 'utf8')).trim().split('\n').map(JSON.parse);
        assert(delivered.some(e => e.text === initialPrompt));
        assert(logs.some(item => item.type === 'assistant_message' && item.text === 'reverse-compat-中文'));
      } else assert(logs.some(item => item.type === 'user_message' && item.text === initialPrompt));
      assert(logs.some(item => item.type === 'assistant_message'));
      const sent = await cli(['send', agent.agentId, secondPrompt, '--no-wait']);
      assert(['sent', 'queued'].includes(sent.status));
      await until(() => observer.fetchAgent(agent.agentId), r => r.agent.status === 'idle');
      const after = (await diff(['logs', agent.agentId, '--tail', '100'])).items;
      assert(after.some(item => item.type === 'user_message' && item.text === secondPrompt));
      assert(after.length > logs.length);
    });
    await check(report, `${prefix}.stop`, async () => {
      await cli(['send', agent.agentId, 'compat-hold', '--no-wait']);
      await until(() => observer.fetchAgent(agent.agentId), r => r.agent.status === 'running');
      const stopped = await cli(['stop', agent.agentId]);
      assert.equal(stopped.stoppedCount, 1);
      assert.equal((await observer.fetchAgent(agent.agentId)).agent.status, 'idle');
    });
    await check(report, `${prefix}.archive-missing`, async () => {
      assert.equal((await cli(['archive', agent.agentId])).status, 'archived');
      assert((await diff(['inspect', agent.agentId])).ArchivedAt);
      assert.equal((await diff(['ls', '--global'])).length, 0);
      await diff(['inspect', 'missing-compat-agent']);
    });
    await check(report, `${prefix}.workspace-project-delete`, async () => {
      const workspaces = await diff(['workspace', 'ls']);
      for (const workspace of workspaces) assert.equal((await cli(['workspace', 'archive', workspace.workspaceId])).status, 'archived');
      assert.equal((await cli(['workspace', 'ls'])).length, 0);
      await cli(['project', 'delete', project.projectId]);
      assert.equal((await diff(['project', 'ls'])).length, 0);
    });
    daemon.assertHealthy();
  } finally {
    await observer?.close();
    try { await daemon?.close(); } finally { await sandbox.cleanup(); }
  }
}

export async function resolveBinaries(profile = 'debug') {
  assert(['debug', 'release'].includes(profile));
  const binaries = { daemon: path.join(TASK_TARGET, profile, 'paseo-daemon'), cli: path.join(TASK_TARGET, profile, 'rust-paseo') };
  for (const binary of Object.values(binaries)) {
    try { await access(binary, constants.X_OK); }
    catch { throw new CompatFailure('MISSING_RUST_BINARY', 'Build task-target paseo-daemon and paseo-cli before integration'); }
  }
  return binaries;
}
