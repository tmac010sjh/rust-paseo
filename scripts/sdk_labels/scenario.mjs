// Only run as verify.mjs's isolated child. No frames, credentials or raw SDK errors in reports.
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { byName, catalog, Difference, directory, equal, identity, Observations, workspace } from './observations.mjs';

const manifest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client/package.json';
const root = process.cwd();
const slots = ['A', 'B'].map(key => ({ key, path: join(root, key) }));
const shared = { name: 'Shared', color: 'sky' };
const renamed = { name: 'Renamed', color: 'emerald' };
const keep = { name: 'Keep', color: 'amber' };
const requests = {
  setWorkspaceLabel: 'workspace.label.assignment.set.request',
  updateWorkspaceLabel: 'workspace.label.update.request',
  inspectWorkspaceLabelDelete: 'workspace.label.delete.inspect.request',
  deleteWorkspaceLabel: 'workspace.label.delete.request',
  listWorkspaceLabels: 'workspace.label.list.request',
  observeWorkspaceLabels: 'workspace.label.list.request',
};
const report = {
  sdk: '0.21.0', probeCompleted: false, compatible: false, rounds: [], calls: {}, actions: [],
  subscriptions: { catalogUpdates: 0, assignmentUpdates: 0, releaseAcks: 0, staleUpdates: 0 },
  effectiveWrites: 0,
  coverage: { postReleaseIsolation: 'not_exercised', nonEmptyRestart: 'not_exercised',
    deletedRestart: 'not_exercised' },
};
let model = { catalog: [], A: [], B: [] };
let serverId, reader, writer, watch, generation, step = 'setup', serial = 0;
class Deadline extends Error {}

function classify(error, method, id) {
  if (error instanceof Deadline || error.code === 'DAEMON_REQUEST_TIMEOUT' ||
      error.name === 'PingTimeoutError' || (method === 'connect' && error.message === 'Connection timed out')) {
    const waitingFor = method === 'subscriptionBarrier' ? watch.waitingFor : undefined;
    return { status: 'timeout', waitingFor };
  }
  if (error instanceof Difference) return { status: 'deviation', field: error.message };
  if (error.code === 'invalid_response') return { status: 'deviation', field: 'response.schema' };
  if (error.name === 'DaemonRpcError') {
    if (requests[method] && (error.requestType !== requests[method] ||
        (method === 'observeWorkspaceLabels' ? !error.requestId : error.requestId !== id))) {
      return { status: 'deviation', field: 'rpcError.correlation' };
    }
    const known = ['UNSUPPORTED_REQUEST', 'INVALID_REQUEST', 'INTERNAL_ERROR', 'CONFLICT',
      'NOT_FOUND', 'workspace_not_found', 'label_not_found', 'label_name_taken', 'workspace_labels_unavailable'];
    return { status: 'rejected', code: known.includes(error.code) ? error.code : 'other' };
  }
  return { status: 'error', field: error.name === 'DaemonConnectionError' ? 'connection' : 'sdk' };
}

async function check(side, method, work, action) {
  const id = `labels-${++serial}`;
  if (action) action.requestId = id;
  const counts = report.calls[method] ??= { ok: 0 };
  let timer;
  try {
    await Promise.race([work(id), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Deadline()), 5000);
    })]);
    counts.ok++;
    if (action) action.status = 'ok';
    return true;
  } catch (error) {
    const result = classify(error, method, id);
    counts[result.status] = (counts[result.status] ?? 0) + 1;
    const detail = { generation, step, side, method, ...result };
    if (result.status === 'rejected') report.firstRejection ??= detail;
    if (action) {
      Object.assign(action, result);
      // A missing implementation is a measured gap, not a successful write.
      // Continue probing unrelated endpoints against the last confirmed state.
      if (result.code === 'UNSUPPORTED_REQUEST' ||
          (result.code === 'label_not_found' && method === 'updateWorkspaceLabel' && !model.catalog.length)) return false;
    }
    report.failure = detail;
    throw error;
  } finally { clearTimeout(timer); }
}

async function connect(createHostClient, port, side) {
  const token = (await readFile(join(root, 'daemon/local-credential'), 'utf8')).trim();
  equal(/^[\w-]{43}$/.test(token), true, 'credential');
  const client = createHostClient(`127.0.0.1:${port}`, {
    clientId: `rp9b-${side}`, clientType: 'cli', localCredential: () => token,
    connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  await check(side, 'connect', async () => {
    await client.connect();
    equal(client.getConnectionState().status, 'connected', 'connection');
    const info = client.getLastServerInfoMessage();
    serverId ??= identity(info?.serverId, 'serverId');
    equal(info.serverId, serverId, 'serverId');
  });
  return client;
}

async function create() {
  for (const slot of slots) {
    step = `create-${slot.key}`;
    await check('writer', 'createWorkspace', async id => {
      const page = await writer.createWorkspace({ source: { kind: 'directory', path: slot.path } }, id);
      equal(page.requestId, id, 'requestId');
      equal(page.error, null, 'create.error');
      equal(page.agent == null, true, 'unexpectedAgent');
      slot.id = identity(page.workspace?.id, 'workspace.id');
      slot.projectId = identity(page.workspace.projectId, 'workspace.projectId');
      equal(slots.some(s => s !== slot && s.id === slot.id), false, 'duplicateId');
      equal(workspace(page.workspace, slot), [], 'create.labels');
    });
  }
}

async function subscribe() {
  for (const method of ['observeWorkspaceLabels', 'observeWorkspaces']) {
    await check('reader', method, () => watch.open(method, model));
  }
}

async function reconcile() {
  for (const [side, client] of [['writer', writer], ['reader', reader]]) {
    await check(side, 'listWorkspaceLabels', async requestId => {
      const page = await client.listWorkspaceLabels({ requestId });
      equal(page.requestId, requestId, 'requestId');
      equal(page.subscriptionId, undefined, 'list.subscriptionId');
      catalog(page, model, watch.cursor);
    });
    await check(side, 'fetchWorkspaces', async requestId => {
      const page = await client.fetchWorkspaces({ requestId });
      equal(page.requestId, requestId, 'requestId');
      equal(page.subscriptionId == null, true, 'fetch.subscriptionId');
      directory(page, slots, model);
    });
  }
  await check('reader', 'subscriptionBarrier', () => watch.confirm(model, model));
}

async function action(name, method, options, receipt, next, change) {
  step = name;
  // An unsolicited event already queued before dispatch cannot prove this edit.
  await check('reader', 'beforeRequest', () => watch.confirm(model, model));
  const entry = { generation, step, method, requestType: requests[method] };
  report.actions.push(entry);
  const ok = await check('writer', method, async requestId => {
    const result = await writer[method]({ ...options, requestId });
    equal(result.requestId, requestId, 'requestId');
    if (!receipt) throw new Difference('renamedMissingLabel');
    for (const [key, expected] of Object.entries(receipt)) {
      const actual = key === 'workspaceLabels' ? [...result[key]].sort() : result[key];
      equal(actual, expected, key);
    }
    entry.receipt = receipt;
  }, entry);
  const before = model;
  if (ok) model = next;
  const changed = !isDeepStrictEqual(before, model);
  try {
    await check('reader', 'subscriptionBarrier', () => watch.confirm(before, model, ok ? change : null));
    entry.peerUpdate = changed ? 'verified' : ok ? 'unchanged' : 'not_exercised';
    await reconcile();
    entry.stateChecked = true;
    entry.changed = changed;
    if (changed) report.effectiveWrites++;
  } catch (error) {
    entry.peerUpdate ??= report.failure.status;
    entry.stateChecked = false;
    throw error;
  }
}

async function assign(slot, label, assigned = true) {
  const next = structuredClone(model);
  const key = slot.key;
  const names = new Set(model[key]);
  if (assigned) names.add(label.name);
  else names.delete(label.name);
  next[key] = [...names].sort();
  const added = assigned && !model.catalog.some(l => l.name === label.name);
  if (added) {
    next.catalog.push(label);
    next.catalog.sort(byName);
  }
  await action(`${assigned ? 'assign' : 'unassign'}-${label.name}-${key}`, 'setWorkspaceLabel',
    { workspaceId: slot.id, label, assigned }, { label, workspaceLabels: next[key] }, next,
    added ? { kind: 'upsert', label } : null);
}

function rewrite(name, replacement) {
  const next = structuredClone(model);
  let affectedWorkspaceCount = 0;
  const replace = (array, from, to) => array.flatMap(item => item === from ? (to ? [to] : []) : [item]);
  const existing = next.catalog.find(l => l.name === name);
  next.catalog = replace(next.catalog, existing, replacement).sort(byName);
  for (const { key } of slots) {
    if (next[key].includes(name)) affectedWorkspaceCount++;
    next[key] = replace(next[key], name, replacement?.name).sort();
  }
  return { next, existing, affectedWorkspaceCount };
}

async function edit() {
  const [a, b] = slots;
  await assign(a, shared);
  await assign(b, shared);
  await assign(b, shared, false);
  await assign(b, shared);
  const { next, existing, affectedWorkspaceCount } = rewrite(shared.name, renamed);
  await action('rename', 'updateWorkspaceLabel',
    { name: shared.name, newName: renamed.name, color: renamed.color },
    existing && { label: renamed, affectedWorkspaceCount }, next,
    { kind: 'upsert', label: renamed, previousName: shared.name });

  step = 'replace-subscriptions';
  await check('reader', 'release', () => watch.release(model));
  await subscribe();
  const count = report.subscriptions.catalogUpdates;
  await assign(b, keep);
  if (report.subscriptions.catalogUpdates > count) report.coverage.postReleaseIsolation = 'verified';
}

async function remove() {
  // Still probe both RPCs if assignment was unsupported. If only rename failed,
  // exercise deletion of the real original rather than an absent replacement.
  const name = model.catalog.some(l => l.name === shared.name) ? shared.name : renamed.name;
  const { next, existing, affectedWorkspaceCount } = rewrite(name);
  await action(`preview-${name}`, 'inspectWorkspaceLabelDelete', { name }, { affectedWorkspaceCount }, model);
  await action(`delete-${name}`, 'deleteWorkspaceLabel', { name }, { affectedWorkspaceCount }, next,
    existing ? { kind: 'remove', name } : null);
}

async function run() {
  equal(Boolean(process.send && /^\/tmp\/rp-9b-labels-\w{6}$/.test(root) &&
    process.env.PASEO_HOME === join(root, 'daemon')), true, 'sandbox');
  let message = once(process, 'message');
  const pkg = JSON.parse(await readFile(manifest, 'utf8'));
  equal(pkg.name, '@getpaseo/client', 'sdk.name');
  equal(pkg.version, report.sdk, 'sdk.version');
  const entry = createRequire(manifest).resolve('@getpaseo/client/node');
  const { createHostClient } = await import(pathToFileURL(entry));
  for (generation of [1, 2, 3]) {
    step = 'connect';
    const [{ port, generation: current }] = await message;
    equal(current, generation, 'generation');
    equal(Number.isInteger(port) && port > 0 && port <= 65535 && port !== 6767, true, 'port');
    const round = { generation, port };
    report.rounds.push(round);
    writer = await connect(createHostClient, port, 'writer');
    reader = await connect(createHostClient, port, 'reader');
    if (generation === 1) await create();
    step = ['initial', 'restart-before-delete', 'restart-after-delete'][generation - 1];
    watch = new Observations(reader, slots, report.subscriptions);
    await subscribe();
    await reconcile();
    for (const slot of slots) {
      await check('reader', 'fetchWorkspace', async requestId => {
        const row = await reader.fetchWorkspace(slot.id, { requestId });
        equal(workspace(row, slot), model[slot.key], `${slot.key}.detail.labels`);
      });
    }
    round.checkedById = slots.map(slot => slot.key);
    round.beforeLabelWrites = model;
    if (generation === 2 && (model.A.length || model.B.length)) report.coverage.nonEmptyRestart = 'verified';
    if (generation === 3 && report.actions.some(a => a.method === 'deleteWorkspaceLabel' && a.changed)) {
      report.coverage.deletedRestart = 'verified';
    }
    if (generation === 1) await edit();
    if (generation === 2) await remove();
    step = 'release';
    await check('reader', 'release', () => watch.release(model));
    watch.detach();
    for (const [side, client] of [['reader', reader], ['writer', writer]]) {
      await check(side, 'close', async () => {
        await client.close();
        equal(client.getConnectionState().status, 'disposed', 'close');
      });
    }
    if (generation < 3) {
      message = once(process, 'message');
      process.send({ restart: generation });
    }
  }
  report.compatible = !report.firstRejection && report.effectiveWrites > 0 &&
    Object.values(report.coverage).every(status => status === 'verified') &&
    report.actions.every(a => a.status === 'ok' &&
      (a.method === 'inspectWorkspaceLabelDelete' ? a.receipt.affectedWorkspaceCount === 2 : a.changed));
  report.probeCompleted = true;
}

try { await run(); }
catch (error) {
  report.failure ??= { generation, step, ...classify(error) };
  if (report.failure.status === 'deviation') report.firstDeviation = report.failure;
  await Promise.race([Promise.allSettled([reader?.close(), writer?.close()]),
    new Promise(resolve => setTimeout(resolve, 1000))]);
}
if (process.send) process.send(report, () => process.exit(report.probeCompleted ? 0 : 1));
else process.exitCode = 1;
