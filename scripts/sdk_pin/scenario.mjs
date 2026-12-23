// Isolated SDK worker. Do not forward server messages, paths, errors or local credentials.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, readFile, realpath } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { checkFrame, checkPage, checkRow, Difference, equal, nonempty, pinRequest, pinResponse,
  receipt, Replica } from './checks.mjs';

const upstream = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo';
const root = process.cwd();
const pair = ['A', 'B'].map(name => ({ name, path: join(root, name, 'shared') }));
const missing = `wks_${randomUUID().replaceAll('-', '')}`;
const report = { connections: [], samples: [], checkpoints: [] };
const fault = Promise.withResolvers();
let step = 'setup', method, createHostClient, serverId, serial = 0;
let writer, reader, pin, pinLabel = null;
const requestId = () => `pin-${++serial}`;

class Deadline extends Error {}
function timedOut(error) {
  return error instanceof Deadline || error?.code === 'DAEMON_REQUEST_TIMEOUT' ||
    error?.name === 'PingTimeoutError' || error?.message === 'Connection timed out';
}
async function bounded(name, work) {
  method = name;
  let timer;
  try {
    return await Promise.race([fault.promise.then(error => { throw error; }), work(),
      new Promise((_, reject) => { timer = setTimeout(() => reject(new Deadline()), 5000); })]);
  } finally { clearTimeout(timer); }
}

async function loadSdk() {
  for (const name of ['client', 'protocol', 'server']) {
    const pkg = JSON.parse(await readFile(join(upstream, name, 'package.json'), 'utf8'));
    equal(pkg.name, `@getpaseo/${name}`, 'sdk.package');
    equal(pkg.version, '0.21.0', 'sdk.version');
  }
  const entry = createRequire(join(upstream, 'client/package.json')).resolve('@getpaseo/client/node');
  ({ createHostClient } = await import(pathToFileURL(entry)));
}

async function connect(side, port, token) {
  const client = createHostClient(`127.0.0.1:${port}`, {
    clientId: `rp10n-${side}`, clientType: 'cli', localCredential: () => token,
    connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  await bounded(`${side}.connect`, () => client.connect());
  equal(client.getConnectionState().status, 'connected', 'connection');
  const info = client.getLastServerInfoMessage();
  serverId ??= nonempty(info?.serverId, 'serverId');
  equal(info.serverId, serverId, 'serverId');
  return client;
}

async function createPair() {
  for (const slot of pair) {
    const id = requestId();
    await bounded(`fixture.${slot.name}`, async () => {
      await mkdir(slot.path, { recursive: true });
      equal(await realpath(slot.path), slot.path, 'fixture.path');
    });
    const result = await bounded(`create.${slot.name}`, () => writer.createWorkspace({
      source: { kind: 'directory', path: slot.path },
    }, id));
    equal(result.requestId, id, 'create.requestId');
    equal(result.error, null, 'create.error');
    equal(result.agent == null, true, 'create.agent');
    const row = result.workspace;
    slot.identity = { id: nonempty(row?.id, 'create.id'), projectId: nonempty(row.projectId, 'create.projectId'),
      name: 'shared', workspaceKind: 'directory', projectRootPath: slot.path, workspaceDirectory: slot.path };
    checkRow(row, slot, undefined);
  }
  const [a, b] = pair;
  equal(new Set([a.identity.id, b.identity.id, missing]).size, 3, 'fixture.ids');
  equal(a.identity.projectId !== b.identity.projectId, true, 'fixture.projects');
}

// Listen before sending. The SDK can swallow listener exceptions and drops events for
// unknown subscription IDs, so separately latch raw mismatches and require callbacks.
async function observe(creating) {
  const frames = [], updates = [];
  let pending, snapshot, replica, wake, releasing = false, released = false, rawUpdates = 0;
  for (const client of [writer, reader]) {
    client.subscribeRawMessages(frame => {
      try {
        const { type, payload } = frame;
        if (type === pinResponse || (type === 'rpc_error' && (pending || payload.requestType === pinRequest)) ||
            (pending && payload?.requestId === pending.requestId)) {
          equal(client === writer && !!pending, true, 'receipt.owner');
          equal(frames.length, 0, 'receipt.duplicate');
          checkFrame(pending, frame);
          frames.push(frame);
        } else if (type === 'workspace_update') {
          equal(client === reader && !released, true, 'event.owner');
          equal(payload.subscriptionId, snapshot?.subscriptionId, 'event.subscriptionId');
          rawUpdates++;
        } else if (client === reader && type === 'subscription.release.response') {
          equal(releasing && !released, true, 'release.owner');
          equal(payload.subscriptionId, replica.id, 'release.id');
          nonempty(payload.requestId, 'release.requestId');
          released = true;
        }
      } catch (error) { fault.resolve(error); }
    });
  }
  const id = requestId();
  const handle = reader.observeWorkspaces({ requestId: id });
  const detach = handle.subscribe({
    snapshot(page) {
      if (snapshot) fault.resolve(new Difference('subscription.resnapshot'));
      snapshot = page;
    },
    update(message) { updates.push(message); wake?.resolve(); },
    error: fault.resolve,
  });
  const ready = await bounded('reader.observeWorkspaces', () => handle.ready);
  equal(snapshot, ready, 'subscription.snapshot');
  replica = new Replica(snapshot, pair, pin, id, creating);
  equal(handle.subscriptionId, replica.id, 'subscription.handle');
  if (creating) {
    await createPair();
    await bounded('reader.creationUpdates', () => drain(false));
    report.creationUpserts = replica.rows.size;
    pair[1].baseline = structuredClone(replica.rows.get(pair[1].identity.id));
  }

  async function drain(required) {
    let matched = false;
    while (updates.length || (required && !matched) || replica.rows.size < pair.length) {
      if (!updates.length) {
        wake = Promise.withResolvers();
        await wake.promise;
        wake = undefined;
        continue;
      }
      rawUpdates--;
      if (replica.apply(updates.shift(), pin)) matched = true;
    }
    equal(rawUpdates, 0, 'event.callback');
    replica.check(pin);
    return required && matched;
  }
  return {
    async set(request) {
      await drain(false);
      pending = request;
      request.started = Date.now();
      const sdk = await writer.setWorkspacePinned(request.workspaceId, request.pinned, request.requestId)
        .then(value => ({ value }), error => ({ error }));
      pending = undefined;
      if (timedOut(sdk.error)) throw sdk.error;
      return receipt(request, frames.splice(0), sdk, pin, Date.now());
    },
    drain,
    async release() {
      releasing = true;
      await handle.release();
      equal(released, true, 'release.ack');
      equal(handle.subscriptionId, null, 'release.handle');
      await reader.ping();
      await drain(false);
      detach();
    },
  };
}

async function reconcile(watch) {
  for (const [side, client] of [['writer', writer], ['reader', reader]]) {
    const id = requestId();
    const page = await bounded(`${side}.fetchWorkspaces`, () => client.fetchWorkspaces({ requestId: id }));
    equal(page.subscriptionId == null, true, 'list.subscriptionId');
    checkPage(page, pair, pin, id);
  }
  for (const slot of pair) {
    const row = await bounded(`reader.fetchWorkspace.${slot.name}`, () =>
      reader.fetchWorkspace(slot.identity.id, { requestId: requestId() }));
    checkRow(row, slot, slot === pair[0] ? pin : undefined);
  }
  const absent = await bounded('reader.fetchWorkspace.unknown', () =>
    reader.fetchWorkspace(missing, { requestId: requestId() }));
  equal(absent, null, 'unknown.exists');
  await bounded('reader.replica', () => watch.drain(false));
  report.checkpoints.push({ step, pinnedAt: pinLabel });
}

async function mutate(watch, action) {
  step = action;
  if (action === 'repin') await sleep(3); // Separate the two ISO millisecond timestamps.
  const unknown = action === 'unknown';
  const request = { requestId: requestId(), workspaceId: unknown ? missing : pair[0].identity.id,
    pinned: action !== 'unpin', unknown };
  const sample = { action, requestId: request.requestId };
  report.samples.push(sample);
  const { status, next, code } = await bounded('writer.setWorkspacePinned', () => watch.set(request));
  const changed = (pin ?? null) !== (next ?? null);
  pin = next;
  if (changed) pinLabel = pin === null ? null : action === 'pin' ? 'T1' : 'T2';
  Object.assign(sample, { status, code, response: status === 'unsupported' ? 'rpc_error' : pinResponse,
    pinnedAt: status === 'unsupported' ? undefined : status === 'accepted' ? pinLabel : null, changed });
  sample.peerUpdate = await bounded('reader.workspace_update', () => watch.drain(changed));
  await reconcile(watch);
  sample.checked = true;
}

async function cycle({ port, generation }, name, actions) {
  step = name;
  method = 'session';
  const token = (await readFile(join(root, 'daemon/local-credential'), 'utf8')).trim();
  equal(/^[\w-]{43}$/.test(token), true, 'credential');
  writer = await connect('writer', port, token);
  reader = await connect('reader', port, token);
  equal(writer !== reader, true, 'connections.distinct');
  const capability = client => client.getLastServerInfoMessage().features?.workspacePinning ?? null;
  const feature = capability(reader);
  equal([null, true, false].includes(feature), true, 'workspacePinning.type');
  equal(capability(writer), feature, 'workspacePinning');
  const watch = await observe(name === 'initial');
  await reconcile(watch);
  for (const action of actions) await mutate(watch, action);
  step = `${name}.close`;
  await bounded('reader.release', () => watch.release());
  for (const client of [reader, writer]) {
    equal(client.getConnectionState().status, 'connected', 'connection.lost');
    await bounded('close', () => client.close());
    equal(client.getConnectionState().status, 'disposed', 'connection.close');
  }
  report.connections.push({ generation, cycle: name, workspacePinning: feature });
}

async function run() {
  equal(Boolean(process.send && /^\/tmp\/rp-10n-pin-\w{6}$/.test(root) &&
    process.env.PASEO_HOME === join(root, 'daemon')), true, 'sandbox');
  for (const generation of [1, 2, 3]) {
    const [daemon] = await once(process, 'message');
    const { port } = daemon;
    equal(daemon.generation, generation, 'generation');
    equal(Number.isInteger(port) && port > 0 && port <= 65535 && port !== 6767, true, 'port');
    if (generation === 1) {
      await loadSdk();
      await cycle(daemon, 'initial', ['pin', 'repin']);
      await cycle(daemon, 'reconnect-pin', ['unknown']);
    } else if (generation === 2) {
      await cycle(daemon, 'restart-pin', ['unpin']);
      await cycle(daemon, 'reconnect-unpin', []);
    } else {
      await cycle(daemon, 'restart-unpin', []);
    }
    if (generation < 3) process.send({ generation, report });
  }
}

try { await run(); }
catch (error) {
  const reason = timedOut(error) ? 'timeout' : error instanceof Difference ? 'mismatch' : 'sdk_error';
  report.failure = { step, method, reason, field: error instanceof Difference ? error.message : undefined };
  await Promise.race([Promise.allSettled([reader?.close(), writer?.close()]), sleep(1000)]);
}
if (process.send) process.send({ generation: 3, report }, () => process.exit(report.failure ? 1 : 0));
else process.exitCode = 1;
