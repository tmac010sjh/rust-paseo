// IPC child only. All paths, credentials, SDK errors and wire data stay here.
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { cases, check, Difference, directory, identity, receipt, register, updates, verdict } from './contract.mjs';

const root = process.cwd();
const manifest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client/package.json';
const slots = [];
const report = {
  sdk: '0.21.0', verification_complete: false, compatible: false,
  actions: [], sessions: [], opens: 0, dualReads: 0, released: 0,
  coverage: {}, // A missing checkpoint isn't the same as observing an unchanged baseline.
};
const clients = new Map();
const responseTypes = new Set(['open_project_response', 'project.list.response', 'fetch_workspaces_response',
  'session.events.set_subscription.response', 'subscription.release.response', 'project.rename.response']);
const subscriptions = new Map();
const seen = new Set();
let generation, phase, step = 'setup', operation, serial = 0, serverId, custom = null;
let pending, change, fault;
const alarm = Promise.withResolvers();
class Timeout extends Error {}

// The SDK swallows exceptions in raw listeners. Forward them to the current
// bounded operation, and check again between calls to catch late receipts.
function fail(error) {
  fault ??= error;
  alarm.resolve();
}
function observe(fn) {
  return message => { try { fn(message); } catch (error) { fail(error); } };
}
async function bounded(label, run) {
  if (fault) throw fault;
  operation = label;
  let timer;
  try {
    const value = await Promise.race([run(), alarm.promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Timeout()), 5500);
    })]);
    if (fault) throw fault;
    return value;
  } finally { clearTimeout(timer); }
}

function raw(side, message) {
  const { type, payload } = message;
  if (type === 'project.update' || type === 'workspace_update') {
    check(side === 'B' && change, 'update.outsideWrite');
    const id = subscriptions.get(type)?.subscriptionId;
    check(id && payload.subscriptionId === id, 'update.owner');
    change.raw.push(message);
  } else if (responseTypes.has(type) || type === 'rpc_error') {
    check(pending?.side === side && (pending.type === type || type === 'rpc_error'), 'response.route');
    const id = identity(payload.requestId, 'response.requestId');
    // release() assigns its own request ID and checks it inside the SDK.
    check((type === 'subscription.release.response' || id === pending.requestId) && !seen.has(id),
      'response.correlation');
    seen.add(id);
    pending.frames.push(message);
  }
}

async function rpc(side, type, invoke) {
  return bounded(`${side}.${type}`, async () => {
    const requestId = `rp10l-${++serial}`;
    const frames = [];
    pending = { type, side, requestId, frames };
    try {
      const result = await invoke(clients.get(side), requestId, frames);
      check(frames.length === 1, 'response.count');
      if (type !== 'project.rename.response' && type !== 'subscription.release.response') {
        check(result.requestId === requestId && frames[0].type === type, 'response.result');
      }
      return result;
    } finally { pending = undefined; }
  });
}

async function connect(createHostClient, port) {
  const token = (await readFile(join(root, 'daemon/local-credential'), 'utf8')).trim();
  check(/^[\w-]{43}$/.test(token), 'credential');
  for (const side of ['A', 'B']) {
    const client = createHostClient(`127.0.0.1:${port}`, {
      clientId: `rp10l-${side}`, clientType: 'cli', localCredential: () => token,
      connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
      logger: { debug() {}, info() {}, warn() {}, error() {} },
    });
    clients.set(side, client);
    client.subscribeRawMessages(observe(message => raw(side, message)));
    await bounded(`${side}.connect`, () => client.connect());
    check(client.getConnectionState().status === 'connected', 'connection');
    const info = client.getLastServerInfoMessage();
    serverId ??= identity(info?.serverId, 'server.id');
    check(info.serverId === serverId && info.features?.ownedSubscriptions === true, 'server.identityOrOwnership');
  }
}

async function subscribe() {
  for (const type of ['project.update', 'workspace_update']) {
    const workspace = type === 'workspace_update';
    const response = workspace ? 'fetch_workspaces_response' : 'session.events.set_subscription.response';
    const page = await rpc('B', response, async (client, requestId) => {
      const handle = workspace ? client.observeWorkspaces({ requestId }) : client.observeEvents([type], { requestId });
      let snapshot;
      handle.subscribe({
        snapshot: observe(value => {
          check(!snapshot, 'subscription.resnapshot');
          snapshot = value;
        }),
        update: observe(message => {
          check(change && message.type === type, 'update.route');
          check(change.raw[change.events.length] === message, 'update.delivery');
          change.events.push(message);
          change.wake.resolve();
        }),
        error: fail,
      });
      const ready = await handle.ready;
      const id = identity(ready.subscriptionId, 'subscription.id');
      check(snapshot === ready && handle.subscriptionId === id, 'subscription.snapshot');
      check(![...subscriptions.values()].some(h => h.subscriptionId === id), 'subscription.duplicate');
      subscriptions.set(type, handle);
      return ready;
    });
    if (workspace) directory(slots, custom, page, true);
  }
}

async function disconnect() {
  step = 'release';
  for (const [type, handle] of subscriptions) {
    const id = handle.subscriptionId;
    await rpc('B', 'subscription.release.response', async (_, __, frames) => {
      await handle.release();
      check(id && frames[0]?.payload.subscriptionId === id && handle.subscriptionId === null, 'release.ack');
    });
    subscriptions.delete(type);
    report.released++;
  }
  for (const [side, client] of clients) {
    check(client.getConnectionState().status === 'connected', 'connection.lost');
    await bounded(`${side}.close`, () => client.close());
    check(client.getConnectionState().status === 'disposed', 'connection.close');
    clients.delete(side);
  }
}

async function readBack() {
  for (const side of ['A', 'B']) {
    const projects = await rpc(side, 'project.list.response', (client, requestId) => client.listProjects({ requestId }));
    directory(slots, custom, projects, false);
    const workspaces = await rpc(side, 'fetch_workspaces_response', (client, requestId) => client.fetchWorkspaces({ requestId }));
    check(workspaces.subscriptionId == null, 'list.subscriptionId');
    directory(slots, custom, workspaces, true);
  }
  report.dualReads++;
}

async function rename(test) {
  step = test.step;
  const action = { step };
  report.actions.push(action);
  const projectId = test.unknown ? 'prj_00000000000000000000000000000000' : slots[0].projectId;
  if (test.unknown) check(!slots.some(s => s.projectId === projectId), 'unknown.collision');
  // Start collecting *before* dispatch: the other socket can beat the reply.
  change = { raw: [], events: [], wake: Promise.withResolvers() };
  action.status = await rpc('A', 'project.rename.response', async (client, requestId, frames) => {
    const result = await client.renameProject(projectId, test.input, requestId).then(value => ({ value }), error => ({ error }));
    if (result.error && !frames.length) throw result.error;
    return receipt(frames, { projectId, requestId }, test, result);
  });
  const accepted = action.status === 'accepted';
  action.changed = accepted && test.want !== custom;
  if (accepted) custom = test.want;
  const ids = Object.fromEntries([...subscriptions].map(([type, handle]) => [type, handle.subscriptionId]));
  const confirmed = () => updates(slots[0], custom, change.events, ids, accepted);
  if (accepted) {
    await bounded('B.directoryUpdates', async () => {
      while (!confirmed()) {
        await change.wake.promise;
        change.wake = Promise.withResolvers();
      }
    });
  }
  // Both read-only round trips also fence callbacks for the rejected case.
  await readBack();
  check(change.raw.length === change.events.length, 'update.undelivered');
  action.peerUpdate = confirmed();
  action.readBack = true;
  change = undefined;
}

async function session(createHostClient, port, name, tests = []) {
  phase = name;
  step = 'connect';
  await connect(createHostClient, port);
  if (phase === 'initial') {
    step = 'open';
    for (const side of ['A', 'B']) {
      const path = join(root, side, 'same');
      const reply = await rpc(side, 'open_project_response', (client, requestId) => client.openProject(path, requestId));
      check(reply.error === null, 'open.error');
      register(slots, path, reply.workspace);
      report.opens++;
    }
  }
  // No open/create on reconnect or restart: it could silently repair state.
  step = 'baseline';
  await subscribe();
  await readBack();
  if (name.startsWith('named')) report.coverage[name] = custom !== null;
  if (name.startsWith('cleared')) report.coverage[name] = custom === null && report.actions.at(-1).changed;
  for (const test of tests) await rename(test);
  await disconnect();
  report.sessions.push(name);
}

async function run() {
  check(process.send && /^\/tmp\/rp-10l-rename-\w{6}$/.test(root) && process.env.HOME === root &&
    process.env.PASEO_HOME === join(root, 'daemon'), 'sandbox');
  let next = once(process, 'message');
  const pkg = JSON.parse(await readFile(manifest, 'utf8'));
  check(pkg.name === '@getpaseo/client' && pkg.version === report.sdk, 'sdk.version');
  const { createHostClient } = await import(pathToFileURL(createRequire(manifest).resolve('@getpaseo/client/node')));
  for (generation of [1, 2, 3]) {
    const [{ generation: round, port }] = await next;
    check(round === generation && Number.isInteger(port) && port > 0 && port <= 65535 && port !== 6767, 'endpoint');
    if (generation === 1) {
      await session(createHostClient, port, 'initial', cases.slice(0, 3));
      await session(createHostClient, port, 'namedReconnect');
    } else if (generation === 2) {
      await session(createHostClient, port, 'namedRestart', cases.slice(3));
      await session(createHostClient, port, 'clearedReconnect');
    } else {
      await session(createHostClient, port, 'clearedRestart');
    }
    if (generation < 3) {
      next = once(process, 'message');
      process.send({ generation, report });
    }
  }
  check(report.opens === 2 && report.sessions.length === 5 && report.released === 10 &&
    report.dualReads === cases.length + 5, 'sampling.incomplete');
  // Each session owns two subscribe + release pairs. Each dual read has
  // separate project and workspace replies from each of A and B.
  report.matchedReplies = seen.size;
  check(seen.size === report.opens + cases.length + 4 * (report.sessions.length + report.dualReads),
    'sampling.replies');
  Object.assign(report, verdict(report.actions, report.coverage));
  report.verification_complete = true;
}

try { await run(); }
catch (error) {
  const timeout = error instanceof Timeout || error.code === 'DAEMON_REQUEST_TIMEOUT' ||
    error.name === 'PingTimeoutError' || error.message === 'Connection timed out';
  report.failure = { phase, step, operation, status: timeout ? 'timeout' :
    error instanceof Difference ? 'deviation' : 'sdk_error', field: error instanceof Difference ? error.message : undefined };
  report.verdict = 'failed';
  // Preserve the first failure; the parent bounds shutdown even if close stalls.
  await Promise.allSettled([...clients.values()].map(client => client.close()));
  process.exitCode = 1;
}
if (process.send) process.send({ generation, report }, () => process.disconnect());
