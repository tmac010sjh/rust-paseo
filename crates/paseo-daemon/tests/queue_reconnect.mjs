// Run with Node's built-in WebSocket and a locally built paseo-daemon binary.
// node crates/paseo-daemon/tests/queue_reconnect.mjs /path/to/paseo-daemon
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {chmodSync, copyFileSync, mkdirSync, mkdtempSync, readFileSync,
        renameSync, rmSync, unlinkSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join, resolve} from 'node:path';
import {createInterface} from 'node:readline';
import {setTimeout as delay} from 'node:timers/promises';

const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), 'paseo-queue-'));
const home = join(root, 'home');
const cwd = join(root, 'repo');
const peer = join(root, 'pi-peer');
const unavailable = join(root, 'no-provider');

async function withDaemon(run) {
  const child = spawn(binary, [
    '--home', home, '--listen', '127.0.0.1:0', '--worker-threads', '2',
    '--pi-binary', peer, '--codex-binary', unavailable, '--claude-binary', unavailable,
  ], {cwd, stdio: ['ignore', 'pipe', 'ignore'],
      env: {HOME: root, PASEO_HOME: home, TMPDIR: root, PATH: '/usr/bin:/bin'}});
  const exited = once(child, 'exit');
  const lines = createInterface({input: child.stdout});
  try {
    const [line] = await once(lines, 'line', {signal: AbortSignal.timeout(10000)});
    const {event, address} = JSON.parse(line);
    assert.equal(event, 'listening');
    assert.match(address, /^127[.]0[.]0[.]1:[1-9][0-9]*$/);
    assert.notEqual(address, '127.0.0.1:6767');
    await run(address);
  } finally {
    lines.close();
    child.kill('SIGTERM');
    const watchdog = setTimeout(() => child.kill('SIGKILL'), 20000);
    try {
      const [code] = await exited;
      assert.equal(code, 0, 'daemon must exit cleanly');
    } finally {
      clearTimeout(watchdog);
    }
  }
}

async function session(address, run) {
  const ws = new WebSocket('ws://' + address + '/ws');
  const messages = [];
  ws.addEventListener('message', ({data}) => {
    if (typeof data !== 'string') return;
    const {message} = JSON.parse(data);
    if (message) messages.push(message);
  });
  async function receive(matches) {
    const deadline = AbortSignal.timeout(8000);
    for (;;) {
      const index = messages.findIndex(matches);
      if (index >= 0) return messages.splice(index, 1)[0];
      await delay(5, undefined, {signal: deadline});
    }
  }
  async function rpc(type, requestId, fields) {
    ws.send(JSON.stringify({type: 'session', message: {type, requestId, ...fields}}));
    const response = await receive(m => m.payload?.requestId === requestId);
    assert.equal(response.type, type.replace(/request$/, 'response'));
    return response.payload;
  }
  const update = async () => (await receive(m => m.type === 'agent.queue.update')).payload;
  try {
    await once(ws, 'open', {signal: AbortSignal.timeout(5000)});
    ws.send(JSON.stringify({type: 'hello', clientId: 'local-queue-test', clientType: 'cli',
      protocolVersion: 1, auth: {kind: 'localCredential',
        token: readFileSync(join(home, 'local-credential'), 'utf8').trim()}}));
    await receive(m => m.payload?.status === 'server_info');
    await run(rpc, update);
  } finally {
    if (ws.readyState !== WebSocket.CLOSED) {
      const closed = once(ws, 'close', {signal: AbortSignal.timeout(5000)});
      ws.close();
      await closed;
    }
  }
}

const sync = 'agent.queue.sync.request';
const send = 'send_agent_message_request';
const wait = 'wait_for_finish_request';
const withdraw = 'agent.queue.withdraw.request';
let agentId, first, hold;
const observe = () => ({args: {agentId}, subscribe: {}});
const queued = messageId => ({agentId, messageId, text: 'later', activeTurnBehavior: 'queue'});

try {
  mkdirSync(home);
  mkdirSync(cwd);
  copyFileSync(new URL('./fixtures/provider_peer.py', import.meta.url), peer);
  chmodSync(peer, 0o700);
  await withDaemon(async address => {
    await session(address, async (rpc, update) => {
      const {agent} = await rpc('agent.create.request', 'new', {config: {provider: 'pi', cwd}});
      agentId = agent.id;
      const initial = await rpc(sync, 'initial', observe());
      assert.equal(initial.sync.mode, 'snapshot');
      assert.equal(initial.sync.headSeq, 1);
      assert.deepEqual(initial.snapshot.items, []);
      const started = await rpc(send, 'start', {agentId, messageId: 'run',
        text: 'wait-gate:' + join(root, 'gate')});
      assert.equal(started.accepted, true);
      assert.equal((await rpc(send, 'later', queued('offline'))).deliveryStatus, 'queued');
      first = await update();
      assert.equal(first.subscriptionId, initial.subscriptionId);
      assert.deepEqual([first.prevSeq, first.seq], [1, 2]);
      assert.equal(first.event.upserts[0].value.id, 'offline');
    });
    await session(address, async (rpc, update) => {
      // A timeout on the new socket must leave the original run and inbox intact.
      const pending = await rpc(wait, 'pending', {agentId, timeoutMs: 25});
      assert.equal(pending.status, 'timeout');
      assert.equal(pending.error, null);
      assert.equal(pending.final.id, agentId);
      assert.equal(pending.final.status, 'running');
      assert.deepEqual(await rpc(send, 'conflict', {...queued('offline'), text: 'different'}),
        {agentId, requestId: 'conflict', accepted: false,
          error: 'Message ID was used with different input'});
      const replay = await rpc(send, 'duplicate', queued('offline'));
      assert.equal(replay.accepted, true);
      assert.match(replay.guidance, /already admitted/);
      const dir = join(home, 'agent-queues');
      const backup = join(root, 'prior');
      const item = {agentId, messageId: 'offline'};
      renameSync(dir, backup);
      writeFileSync(dir, 'occupied');
      try {
        assert.deepEqual(await rpc(withdraw, 'failed', item), {...item, requestId: 'failed',
          error: 'Queue persistence failed', withdrawn: false, item: null, reason: null});
      } finally {
        unlinkSync(dir);
        renameSync(backup, dir);
      }
      const unchanged = await rpc(sync, 'after-failure', {args: {agentId},
        sync: {epoch: first.epoch, afterSeq: first.seq}});
      assert.deepEqual(unchanged.sync, {mode: 'changes', epoch: first.epoch, headSeq: 2});
      assert.deepEqual(unchanged.delta, {upserts: [], removals: []});
      const removed = await rpc(withdraw, 'retry', item);
      assert.equal(removed.withdrawn, true);
      assert.equal(removed.error, null);
      assert.deepEqual(removed.item, first.event.upserts[0].value);
      assert.deepEqual(await rpc(withdraw, 'repeat-withdraw', item), {...item,
        requestId: 'repeat-withdraw', error: null, withdrawn: false, item: null, reason: 'not_found'});
      const resumed = await rpc(sync, 'resume', {...observe(),
        sync: {epoch: first.epoch, afterSeq: first.seq}});
      assert.deepEqual(resumed.sync, {mode: 'changes', epoch: first.epoch, headSeq: 3});
      assert.notEqual(resumed.subscriptionId, first.subscriptionId);
      assert.deepEqual(resumed.delta, {removals: [{id: 'offline', seq: 3}], upserts: []});
      assert.equal((await rpc(send, 'again', queued('live'))).deliveryStatus, 'queued');
      const live = await update();
      assert.deepEqual([live.prevSeq, live.seq], [3, 4]);
      assert.equal(live.subscriptionId, resumed.subscriptionId);
      assert.equal(live.event.upserts[0].value.id, 'live');
      for (const id of ['cancel', 'repeat']) {
        const canceled = await rpc('cancel_agent_request', id, {agentId});
        assert.equal(canceled.agent.status, 'idle');
        assert.equal(canceled.error, null);
      }
      const finished = await rpc(wait, 'finished', {agentId, timeoutMs: 1000});
      assert.equal(finished.status, 'idle');
      assert.equal(finished.final.id, agentId);
      assert.equal(finished.final.status, 'idle');
      assert.equal(finished.error, null);
      hold = await update();
      assert.equal(hold.prevSeq, 4);
      assert.equal(hold.event.meta.held, true);
      assert.equal(hold.event.upserts[0].value.held, true);
      const settled = await rpc(sync, 'settled', {args: {agentId},
        sync: {epoch: hold.epoch, afterSeq: hold.seq}});
      assert.equal(settled.sync.headSeq, hold.seq);
      assert.deepEqual(settled.delta, {upserts: [], removals: []});
    });
  });
  await withDaemon(address => session(address, async rpc => {
    const saved = await rpc(sync, 'restart', {...observe(),
      sync: {epoch: hold.epoch, afterSeq: hold.seq}});
    assert.equal(saved.sync.mode, 'snapshot');
    assert.equal(saved.sync.reason, 'epoch_changed');
    assert.notEqual(saved.sync.epoch, hold.epoch);
    assert.equal(saved.snapshot.items.length, 1);
    assert.deepEqual(saved.snapshot.items[0].value, hold.event.upserts[0].value);
    assert.equal(saved.snapshot.meta.held, true);
    const replay = await rpc(send, 'replay-on-disk', queued('live'));
    assert.equal(replay.accepted, true);
    assert.match(replay.guidance, /already admitted/);
    const last = await rpc(withdraw, 'final-withdraw', {agentId, messageId: 'live'});
    assert.equal(last.withdrawn, true);
    assert.deepEqual(last.item, hold.event.upserts[0].value);
    const empty = await rpc(sync, 'empty', {args: {agentId}});
    assert.deepEqual(empty.snapshot.items, []);
    assert.equal(empty.snapshot.meta.held, false);
    assert.equal((await rpc(wait, 'still-idle', {agentId, timeoutMs: 1000})).status, 'idle');
  }));
  console.log('Queue reconnect, failed write, retry, cancellation and restart passed');
} finally {
  rmSync(root, {recursive: true, force: true});
}
