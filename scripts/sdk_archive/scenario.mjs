// Run only in verify.mjs's private SDK process. Never emit raw frames or error text.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { fixture } from './git.mjs';
import { directory } from './directory.mjs';
import { observe } from './observer.mjs';

const sdk = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const root = process.cwd(), home = join(root, 'daemon');
const types = {
  archiveWorkspace: 'archive_workspace_request', listArchivedWorkspaces: 'workspace.archive.list.request',
  inspectWorkspaceRecovery: 'workspace.recovery.inspect.request', restoreWorkspace: 'workspace.recovery.restore.request',
};
const report = { sdk: '0.21.0', generations: [], checkpoints: [], firstDifference: null,
  successes: Object.fromEntries(Object.keys(types).map(k => [k, 0])), unsupported: {},
  restoredIdentityVerified: false, compatible: false, verification_complete: false };
let phase = 'setup', operation = 'sdk', serial = 0, serverId, current, DaemonRpcError;
const unsupported = Symbol('unsupported');

function label(value) {
  if (value === undefined) return 'missing';
  if (value === null || typeof value === 'boolean' || typeof value === 'number') return value;
  if (typeof value !== 'string') return typeof value;
  if (['ERR_ASSERTION', 'ENOTDIR', 'ENOENT', 'DAEMON_CONNECTION_LOST', 'INVALID_REQUEST', 'NOT_FOUND',
    'invalid_response', 'DaemonRpcError', 'INTERNAL_ERROR', 'Error', 'TypeError',
    'worktree', 'git', 'connected', 'disposed', 'recoverable', 'unarchive', 'remove', 'upsert',
    'unsupported', 'UNSUPPORTED_REQUEST', 'A', 'B', 'orchid', 'tundra', 'Cobalt', 'Maple', ''].includes(value)) return value;
  return '#' + createHash('sha256').update(value).digest('hex').slice(0, 12);
}
class Difference extends Error {
  constructor(field, expected, actual) {
    super();
    this.detail = { phase, operation, field, expected, actual };
  }
}
function equal(field, expected, actual) {
  if (actual !== expected) throw new Difference(field, label(expected), label(actual));
}
function fields(prefix, expected, actual) {
  for (const [key, value] of Object.entries(expected)) equal(`${prefix}.${key}`, value, actual?.[key]);
}
async function bounded(name, run) {
  operation = name;
  let timer;
  try {
    return await Promise.race([run(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Difference('deadline', 'within 5s', 'timeout')), 5000);
    })]);
  } finally { clearTimeout(timer); }
}

async function request(peer, method, invoke, filter) {
  const id = `rp9p-${++serial}`;
  current.requests++;
  let value;
  try { value = await bounded([peer.name, method, filter].filter(Boolean).join('.'), () => invoke(id)); }
  catch (error) {
    if (!types[method] || !(error instanceof DaemonRpcError) || error.requestId !== id ||
        error.requestType !== types[method] || error.code !== 'UNSUPPORTED_REQUEST') throw error;
    equal('previousSuccesses', 0, report.successes[method]);
    report.firstDifference ??= { phase, operation, field: 'rpc', requestId: id, requestType: types[method],
      expected: types[method].replace(/request$/, 'response'), actual: error.code };
    report.unsupported[method] = (report.unsupported[method] ?? 0) + 1;
    return unsupported;
  }
  equal('previousUnsupported', 0, report.unsupported[method] ?? 0);
  if (['createWorkspace', 'archiveWorkspace', 'fetchWorkspaces'].includes(method)) equal('requestId', id, value.requestId);
  return value;
}

async function run() {
  assert.ok(process.send && /^\/tmp\/rp-9p-archive-[a-zA-Z0-9]{6}$/.test(root));
  assert.equal(process.env.PASEO_HOME, home);
  // Wait for the supervisor to attach its result listener before any setup can fail.
  let [message] = await once(process, 'message');
  for (const pkg of ['client', 'protocol']) {
    fields('sdk', { name: `@getpaseo/${pkg}`, version: report.sdk },
      JSON.parse(readFileSync(join(sdk, pkg, 'package.json'), 'utf8')));
  }
  const require = createRequire(join(sdk, 'client/package.json'));
  const { createHostClient } = await import(pathToFileURL(require.resolve('@getpaseo/client/node')));
  ({ DaemonRpcError } = await import(pathToFileURL(require.resolve('@getpaseo/client'))));
  phase = 'git-init';
  const { trees, verify } = fixture();
  const [a, b] = trees;
  const checks = directory(trees, { equal, fields, request, unsupported });
  const { active, activeRow } = checks;

  for (const generation of [1, 2, 3]) {
    phase = `connect-${generation}`;
    const { port } = message;
    assert.ok(message.generation === generation && Number.isInteger(port) && port > 0 && port <= 65535 && port !== 6767);
    const token = readFileSync(join(home, 'local-credential'), 'utf8').trim();
    assert.match(token, /^[a-zA-Z0-9_-]{43}$/);
    current = { generation, port, requests: 0, features: {}, updates: {} };
    report.generations.push(current);
    const peers = [];
    for (const name of ['left', 'right']) {
      const client = createHostClient(`127.0.0.1:${port}`, {
        clientId: `rp9p-${generation}-${name}`, clientType: 'cli', localCredential: () => token,
        connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
        logger: { debug() {}, info() {}, warn() {}, error() {} },
      });
      peers.push({ name, client });
      await bounded(`${name}.connect`, () => client.connect());
      equal('state', 'connected', client.getConnectionState().status);
      const info = client.getLastServerInfoMessage();
      serverId ??= info.serverId;
      equal('serverId.nonempty', true, Boolean(serverId?.trim()));
      equal('serverId', serverId, info.serverId);
      current.features[name] = { list: info.features?.workspaceArchiveList === true,
        recovery: info.features?.workspaceRecovery === true };
    }
    const [left, right] = peers;
    phase = ['initial', 'restart-before-recovery', 'restart-final'][generation - 1];
    for (const peer of peers) {
      peer.replica = await observe(peer, trees, { ...checks, equal, bounded });
      current.updates[peer.name] = peer.replica.events;
    }
    function arm(tree, kind) {
      for (const peer of peers) peer.replica.arm(tree, kind);
    }
    async function checkpoint(accepted) {
      // Both event streams must have converged before sending any read RPC.
      if (accepted !== undefined) for (const peer of peers) await peer.replica.confirm(accepted);
      for (const peer of peers) peer.replica.check(active());
      for (const peer of peers) report.successes.listArchivedWorkspaces += await checks.reconcile(peer);
      operation = 'git';
      verify(equal);
      for (const peer of peers) {
        await bounded(`${peer.name}.ping`, () => peer.client.ping());
        peer.replica.check(active());
      }
      report.checkpoints.push({ phase, active: active().map(t => t.slot), archived: a.archivedAt ? ['A'] : [],
        git: 'both-clean-unchanged', replicas: peers.length });
    }
    await checkpoint();
    if (generation === 1) {
      for (const tree of [b, a]) {
        phase = `create-${tree.slot}`;
        arm(tree, 'upsert');
        const writer = tree === b ? right : left;
        const result = await request(writer, 'createWorkspace', id => writer.client.createWorkspace({
          source: { kind: 'directory', path: tree.cwd }, title: tree.title,
        }, id));
        equal('error', null, result.error);
        equal('agent.absent', true, result.agent == null);
        equal('workspace.id.nonempty', true, Boolean(result.workspace?.id?.trim()));
        equal('projectId.nonempty', true, Boolean(result.workspace?.projectId?.trim()));
        const { id, projectId } = result.workspace;
        tree.identity = { id, projectId, name: tree.title, title: tree.title, projectDisplayName: tree.project,
          projectRootPath: tree.cwd, workspaceDirectory: tree.cwd, projectKind: 'git', workspaceKind: 'worktree' };
        activeRow(tree, result.workspace);
        await checkpoint(true);
      }
      equal('workspace.id.distinct', true, a.identity.id !== b.identity.id);
      equal('projectId.distinct', true, a.identity.projectId !== b.identity.projectId);
      phase = 'archive-A';
      arm(a, 'remove');
      const receipt = await request(left, 'archiveWorkspace', id => left.client.archiveWorkspace(a.identity.id, id));
      if (receipt !== unsupported) {
        fields('archive', { workspaceId: a.identity.id, error: null }, receipt);
        equal('removedDirectory', false, receipt.removedDirectory ?? false);
        equal('archive.canceled', false, receipt.canceled ?? false);
        equal('archive.directoryLeftBehind', undefined, receipt.directoryLeftBehind);
        equal('archive.validTimestamp', true, Number.isFinite(Date.parse(receipt.archivedAt)));
        a.archivedAt = receipt.archivedAt;
      }
      await checkpoint(receipt !== unsupported);
      if (a.archivedAt) report.successes.archiveWorkspace++;
    }
    if (a.archivedAt && generation === 2) {
      phase = 'inspect-A';
      const state = await request(left, 'inspectWorkspaceRecovery', id => left.client.inspectWorkspaceRecovery(a.identity.id, id));
      if (state !== unsupported) {
        fields('inspect', { kind: 'recoverable', action: 'unarchive', workspaceId: a.identity.id,
          workspaceName: a.title, branch: a.branch }, state);
        report.successes.inspectWorkspaceRecovery++;
      }
      await checkpoint();
      phase = 'restore-A';
      arm(a, 'upsert');
      const restored = await request(right, 'restoreWorkspace', id => right.client.restoreWorkspace(a.identity.id, id));
      if (restored !== unsupported) {
        equal('restore', undefined, restored);
        a.archivedAt = undefined;
      }
      await checkpoint(restored !== unsupported);
      if (!a.archivedAt) report.successes.restoreWorkspace++;
    }
    for (const peer of peers) {
      await peer.replica.release();
      await bounded(`${peer.name}.close`, () => peer.client.close());
      equal('state', 'disposed', peer.client.getConnectionState().status);
    }
    if (generation < 3) {
      const next = once(process, 'message');
      process.send({ restart: true, report });
      [message] = await next;
    }
  }
  report.restoredIdentityVerified = report.successes.restoreWorkspace > 0;
  const advertised = report.generations.every(g => Object.values(g.features).every(f => f.list && f.recovery));
  report.compatible = advertised && Object.values(report.successes).every(n => n > 0) && !report.firstDifference;
  report.verdict = report.compatible ? 'compatible' : report.successes.archiveWorkspace ? 'partial' : 'unsupported';
  if (!advertised) report.firstDifference ??= { phase: 'features', field: 'workspaceArchiveList + workspaceRecovery',
    expected: true, actual: false };
  report.verification_complete = true;
}

try { await run(); }
catch (error) {
  const source = error?.stack?.match(/(scenario|git|observer|directory)\.mjs:(\d+):/);
  // The SDK's ping, handshake, or native Git deadline can beat our timer.
  const timeout = ['DAEMON_REQUEST_TIMEOUT', 'ETIMEDOUT'].includes(error?.code) ||
    error?.message === 'Connection timed out' || error?.name === 'TimeoutError';
  report.failure = error instanceof Difference ? error.detail : { phase, operation,
    field: timeout ? 'deadline' : 'result', expected: 'success', actual: timeout ? 'timeout' : label(error?.code ?? error?.name),
    location: source && `${source[1]}:${source[2]}` };
  report.firstDifference ??= report.failure;
  report.verdict = 'failed';
}
if (process.send) process.send({ restart: false, report }, () => process.exit(report.failure ? 1 : 0));
else process.exitCode = 1;
