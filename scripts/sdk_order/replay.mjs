import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { getEventListeners } from 'node:events';
import { run } from './peer.mjs';

async function replay({ client, serverId, record, emit, watch, take, request, reply, disconnect, handshake }) {
  const pending = new Map();
  function checkWaiters(...controlIds) {
    const ids = [...client.waiters].map(waiter => waiter.requestId);
    assert.deepEqual(ids.sort(), [...pending.values(), ...controlIds].sort());
    assert.equal(client.pendingSendQueue.length, 0);
  }

  async function launch(...keys) {
    // Independent cursors associate each public call with its SDK-generated
    // wire ID, not with a guessed order of ID allocation.
    const queries = keys.map(key => ({ sync: { generation: `cursor-${key}`, afterSeq: 1 } }));
    keys.forEach((key, i) => watch(key, client.listProjects(queries[i])));
    for (const [i, key] of keys.entries()) {
      pending.set(key, await request('project.list.request', queries[i], key));
    }
    checkWaiters();
    record('all-in-flight', ...keys);
  }
  function result(key, requestId) {
    return { requestId, projects: [{
      projectId: `p-${key}`, projectDisplayName: key, projectRootPath: `/fixture/${key}`, projectKind: 'directory',
    }] };
  }
  async function succeed(key) {
    const payload = result(key, pending.get(key));
    await reply('project.list.response', payload, key);
    assert.deepEqual(await take(`ok:${key}`), payload);
    pending.delete(key);
    checkWaiters();
    record('fulfilled', key);
    return payload;
  }
  async function fail(key) {
    const payload = { requestId: pending.get(key), requestType: 'project.list.request', code: 'fixture', error: key };
    await reply('rpc_error', payload, key);
    const error = await take(`reject:${key}`);
    assert.equal(error.name, 'DaemonRpcError');
    assert.equal(error.serverId, serverId);
    assert.equal(error.requestId, payload.requestId);
    assert.equal(error.requestType, payload.requestType);
    assert.equal(error.code, payload.code);
    assert.equal(error.userMessage, key);
    pending.delete(key);
    checkWaiters();
    record('rejected', key, 'rpc_error');
  }

  await launch('A', 'B', 'C', 'D');
  const d = await succeed('D');
  await reply('project.list.response', d, 'duplicate-D');
  checkWaiters();
  await succeed('C');
  await fail('B');
  await succeed('A');

  const events = ['project.update'];
  const { signal } = new AbortController();
  const handle = client.observeEvents(events, { signal });
  const observer = {
    snapshot: value => emit('snapshot', value),
    update: value => emit('update', value),
    error: () => emit('observer-error'),
  };
  handle.subscribe(observer);
  const secondary = [];
  const detach = handle.subscribe({ snapshot() {}, update: msg => secondary.push(msg) });

  function checkOwnership(id, count) {
    assert.equal(handle.subscriptionId, id);
    assert.deepEqual([...client.owned.routes.keys()], id ? [id] : []);
    assert.equal(client.owned.registrations.size, count);
    assert.equal(getEventListeners(signal, 'abort').length, count);
  }
  async function subscribe(key) {
    const requestId = await request('session.events.set_subscription.request', { events }, key);
    checkWaiters(requestId);
    const snapshot = { requestId, subscriptionId: randomUUID() };
    await reply('session.events.set_subscription.response', snapshot, key);
    assert.deepEqual(await take('snapshot'), snapshot);
    checkOwnership(snapshot.subscriptionId, 1);
    checkWaiters();
    record('snapshot', key);
    return snapshot;
  }
  async function update(subscriptionId, key, deliver) {
    const payload = { subscriptionId, kind: 'remove', projectId: key };
    await reply('project.update', payload, key);
    // The raw callback above proves delivery to the SDK. For negative cases
    // any observer event would displace the next expected FIFO event.
    if (deliver) {
      assert.deepEqual(await take('update'), { type: 'project.update', payload });
      record('delivered', key);
    }
  }

  const first = await subscribe('sub-1');
  assert.deepEqual(await handle.ready, first);
  await update(first.subscriptionId, 'first', true);
  assert.deepEqual(secondary.map(msg => msg.payload.projectId), ['first']);
  detach();

  await launch('E');
  const late = result('E', pending.get('E'));
  await disconnect();
  const lost = await take('reject:E');
  assert.equal(lost.name, 'DaemonConnectionError');
  assert.equal(lost.code, 'DAEMON_CONNECTION_LOST');
  assert.equal(lost.serverId, serverId);
  assert.equal(lost.outcome, 'unknown');
  pending.delete('E');
  checkWaiters();
  checkOwnership(null, 1);
  record('rejected', 'E', 'DAEMON_CONNECTION_LOST', 'unknown');

  // No second connect() or observeEvents(): the original client and handle
  // must restore the intent with a different request and subscription ID.
  await handshake();
  const second = await subscribe('sub-2');
  assert.notEqual(first.subscriptionId, second.subscriptionId);
  assert.deepEqual(await handle.ready, first);
  await launch('F', 'G');
  await reply('project.list.response', late, 'late-E');
  checkWaiters();
  await update(first.subscriptionId, 'stale-sub-1', false);
  await update(second.subscriptionId, 'restored', true);
  await succeed('G');
  await succeed('F');

  const release = handle.release();
  assert.equal(handle.release(), release);
  watch('release', release);
  const { subscriptionId } = second;
  const requestId = await request('subscription.release.request', { subscriptionId }, 'sub-2');
  await update(subscriptionId, 'during-release', false);
  checkWaiters(requestId);
  await reply('subscription.release.response', { requestId, subscriptionId }, 'sub-2');
  await take('ok:release');
  checkWaiters();
  checkOwnership(null, 0);
  assert.throws(() => handle.subscribe(observer), /Subscription released/);
  record('released', 'sub-2');
  await update(subscriptionId, 'after-release', false);

  await disconnect();
  await handshake();
  await launch('H');
  await succeed('H');
  checkOwnership(null, 0);
  assert.deepEqual(secondary.map(msg => msg.payload.projectId), ['first']);
  record('no-resubscribe');
}

let phase = 'load';
const timer = setTimeout(() => {
  console.log(`failed:timeout:${phase}`);
  process.exit(1);
}, 12000);
try {
  const trace = await run(replay, step => { phase = step; });
  console.log(JSON.stringify(trace));
} catch (error) {
  const site = error.stack?.match(/(peer|replay)\.mjs:\d+/)?.[0] ?? 'runner';
  console.log(`failed:${phase}:${site}`);
  process.exitCode = 1;
} finally {
  clearTimeout(timer);
}
