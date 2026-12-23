import assert from 'node:assert/strict';
import { run } from '../sdk_order/peer.mjs';

const requestType = 'project.list.request';
const responseType = 'project.list.response';
const first = ['A', 'B', 'C', 'D', 'E'];
const second = ['F', 'G'];
const probe = 'H';

async function scenario({ client, serverId, watch, take, request, reply, disconnect, handshake, record }) {
  const ids = new Map();
  const deadlines = new Map();
  function pending(...keys) {
    const actual = [...client.waiters].map(waiter => waiter.requestId);
    assert.deepEqual(actual.sort(), keys.map(key => ids.get(key)).sort());
    assert.equal(client.pendingSendQueue.length, 0);
    // Node's Timeout.hasRef() can stay true after clearTimeout. Check the
    // captured request timer itself, not just removal from the waiter set.
    for (const [key, timer] of deadlines) assert.equal(timer._destroyed, !keys.includes(key));
    record('pending', ...keys);
  }

  async function launch(...keys) {
    const query = key => ({ sync: { generation: `cursor-${key}`, afterSeq: 1 } });
    for (const key of keys) watch(key, client.listProjects(query(key)));
    // The peer matches the cursor on the wire and rejects any reused ID.
    for (const key of keys) {
      const id = await request(requestType, query(key), key);
      ids.set(key, id);
      const waiter = [...client.waiters].find(w => w.requestId === id);
      assert.equal(waiter.submitted, true);
      deadlines.set(key, waiter.timeoutHandle);
    }
    pending(...keys);
  }

  function result(key) {
    return { requestId: ids.get(key), projects: [{
      projectId: `project-${key}`, projectDisplayName: key, projectRootPath: `/fixture/${key}`, projectKind: 'directory',
    }] };
  }
  function failure(key) {
    return { requestId: ids.get(key), requestType, code: 'fixture', error: key };
  }
  async function fulfill(key) {
    const payload = result(key);
    await reply(responseType, payload, key);
    assert.deepEqual(await take(`ok:${key}`), payload);
    record('fulfilled', key);
  }

  const oldHooks = new Set(client.transportCleanup);
  const callbacks = [];
  const detach = client.subscribeRawMessages(msg => callbacks.push(msg.payload.requestId));
  assert.equal(client.rawMessageListeners.size, 2);
  await launch(...first);
  await fulfill('D');
  pending('A', 'B', 'C', 'E');
  const error = failure('B');
  await reply('rpc_error', error, 'B');
  const rpc = await take('reject:B');
  assert.equal(rpc.name, 'DaemonRpcError');
  assert.equal(rpc.serverId, serverId);
  assert.equal(rpc.requestId, error.requestId);
  assert.equal(rpc.requestType, requestType);
  assert.equal(rpc.code, error.code);
  assert.equal(rpc.userMessage, error.error);
  record('rejected', 'B', 'rpc_error');
  pending('A', 'C', 'E');
  await fulfill('A');
  pending('C', 'E');

  await disconnect();
  for (const key of ['C', 'E']) {
    const lost = await take(`reject:${key}`);
    assert.equal(lost.name, 'DaemonConnectionError');
    assert.equal(lost.serverId, serverId);
    assert.equal(lost.code, 'DAEMON_CONNECTION_LOST');
    assert.equal(lost.outcome, 'unknown');
    record('rejected', key, lost.code, lost.outcome);
  }
  pending();
  const received = ['D', 'B', 'A'].map(key => ids.get(key));
  assert.deepEqual(callbacks, received);
  detach();
  assert.equal(client.rawMessageListeners.size, 1);
  record('detached');

  // Only the original client reconnects. reply() waits for SDK decoding;
  // any unexpected completion or resend displaces the next FIFO event.
  await handshake();
  assert.ok(client.transportCleanup.every(hook => !oldHooks.has(hook)));
  await launch(...second);
  await reply(responseType, result('C'), 'late-C');
  await reply('rpc_error', failure('E'), 'late-E');
  await reply(responseType, result('D'), 'duplicate-D');
  pending(...second);
  await fulfill('G');
  pending('F');
  await fulfill('F');
  pending();
  await launch(probe);
  await fulfill(probe);
  pending();
  assert.deepEqual(callbacks, received);
  record('no-detached-callbacks');
}

let phase = 'load';
const timer = setTimeout(() => {
  console.log(`failed:timeout:${phase}`);
  process.exit(1);
}, 12000);
try {
  const { sdk, source, events } = await run(scenario, step => { phase = step; });
  phase = 'counts';
  // request events are validated WS arrivals, not counts of calls to listProjects.
  // run() checks for trailing events after closing the socket and server.
  const calls = {};
  for (const key of [...first, ...second, probe]) {
    const sent = events.filter(([, action, , label]) => action === 'request' && label === key).length;
    const settled = events.filter(([, action, label]) =>
      (action === 'fulfilled' || action === 'rejected') && label === key).length;
    assert.equal(sent, 1);
    assert.equal(settled, 1);
    calls[key] = { sent, resent: sent - 1, settled };
  }
  console.log(JSON.stringify({ schema: 'rp-7d-sdk-inflight/1', source, sdk, events, calls }));
} catch {
  console.log(`failed:${phase}`);
  process.exitCode = 1;
} finally {
  clearTimeout(timer);
}
