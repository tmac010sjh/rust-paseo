// Only launched in the supervisor's private directory, with read-only file access.
import assert from 'node:assert/strict';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { lanes, seq, Stream, summarize, unsupportedRequest } from './audit.mjs';

const [endpoint, modules] = process.argv.slice(2);
const root = process.cwd();
const sdk = '0.21.0';
const clients = new Set(), streams = [], sockets = [];
const terminals = {}, journal = { L: '', R: '' };
const deadline = Symbol('timeout'), deviation = Symbol('deviation'), unsupported = Symbol('unsupported');
let phase = 'setup', serverId, a, b, sdkClient, wire, DaemonRpcError, credential;

async function bounded(work, ms = 5000) {
  let timer;
  try {
    return await Promise.race([work, new Promise((_, reject) => {
      timer = setTimeout(() => reject(deadline), ms);
    })]);
  } finally { clearTimeout(timer); }
}

async function until(predicate) {
  const end = performance.now() + 5000;
  do {
    if (streams.some(s => s.issues.size)) throw deviation;
    if (await predicate()) return;
    await delay(10);
  } while (performance.now() < end);
  throw deadline;
}

async function rpc(requestType, requestId, work) {
  try {
    const ack = await bounded(work);
    assert.equal(ack.requestId, requestId);
    return ack;
  } catch (error) {
    if (unsupportedRequest(error, DaemonRpcError, requestType, requestId)) throw unsupported;
    throw error;
  }
}

async function load() {
  assert.ok(process.permission && !process.permission.has('fs.write', root));
  assert.match(root, /^\/tmp\/rp-10i-pty-[\w-]+$/);
  assert.equal(root, process.env.HOME);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(endpoint)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const base = join(modules, '@getpaseo');
  for (const name of ['client', 'protocol', 'server']) {
    assert.equal(JSON.parse(readFileSync(join(base, name, 'package.json'))).version, sdk);
  }
  sdkClient = await import(join(base, 'client/dist/node/index.js'));
  ({ DaemonRpcError } = await import(join(base, 'client/dist/daemon-client.js')));
  wire = await import(join(base, 'protocol/dist/binary-frames/terminal.js'));
  credential = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(credential, /^[a-zA-Z0-9_-]{43}$/);
}

async function connect(role) {
  phase = `${role}.connect`;
  const client = sdkClient.createHostClient(endpoint, {
    clientId: `rp-10i-${role === 'continuous' ? 'A' : 'B'}`, clientType: 'browser',
    localCredential: () => credential, connectTimeoutMs: 4000, reconnect: { enabled: false },
    livenessHeartbeat: false, logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  clients.add(client);
  await bounded(client.connect());
  const info = client.getLastServerInfoMessage();
  serverId ??= info.serverId;
  assert.ok(serverId && info.serverId === serverId && info.features.ownedSubscriptions);
  return { client, role, taps: {} };
}

async function presence(count) {
  await until(async () => {
    const { sessions } = await bounded(a.client.listConnectedClients());
    const active = sessions.filter(s => s.socketCount > 0);
    return active.length === count && active.every(s => s.socketCount === 1) && active.some(s => s.isCurrentSession);
  });
  sockets.push(count);
}

async function create(lane) {
  const cwd = join(root, lane);
  phase = `${lane}.workspace`;
  const ws = await bounded(a.client.createWorkspace({ source: { kind: 'directory', path: cwd } }), 10000);
  assert.equal(ws.error, null);
  const workspaceId = ws.workspace.id;
  phase = `${lane}.create`;
  const name = 'same-name', requestId = `create-${lane}`;
  const result = await rpc('create_terminal_request', requestId, a.client.createTerminal(cwd, name, requestId, {
    workspaceId, size: { rows: 24, cols: 100 }, command: '/usr/bin/python3',
    args: ['-IB', fileURLToPath(new URL('peer.py', import.meta.url)), cwd],
  }));
  assert.equal(result.error, null);
  const terminal = result.terminal;
  assert.ok(workspaceId && terminal.workspaceId === workspaceId);
  assert.equal(terminal.cwd, cwd);
  assert.equal(terminal.name, name);
  assert.match(terminal.id, /^[\w-]{1,60}$/);
  phase = `${lane}.foreground`;
  const pidFile = join(cwd, 'pid');
  await until(() => existsSync(pidFile));
  const pid = Number(readFileSync(pidFile, 'utf8'));
  assert.ok(Number.isSafeInteger(pid) && pid > 1);
  terminals[lane] = { ...terminal, pid };
  // Bind the ID once, before any marker can be emitted. PTY echo is disabled.
  a.client.sendTerminalInput(terminal.id, { type: 'input', data: `${terminal.id}\n` });
  await until(() => existsSync(join(cwd, 'emitted')));
}

function send(peer, lane, n) {
  const command = `${n === 'exit' ? n : seq(lane, n)}\n`;
  journal[lane] += command;
  if (n !== 'exit') {
    for (const p of [a, b]) if (p?.taps[lane]) p.taps[lane].through = n;
  }
  if (peer === a) {
    a.client.sendTerminalInput(terminals[lane].id, { type: 'input', data: command });
  } else {
    // B uses its own ACK slot (not A's, nor the previous B's).
    return peer.client.sendBinaryFrame(wire.encodeTerminalStreamFrame({
      opcode: wire.TerminalStreamOpcode.Input, slot: peer.taps[lane].slot, payload: Buffer.from(command),
    }));
  }
}

async function observe(peer, lane) {
  const { client, role, taps } = peer;
  phase = `${role}.${lane}.subscribe`;
  const id = terminals[lane].id;
  const requestId = `${role}-${lane}`;
  const tap = new Stream(role, lane, id);
  taps[lane] = tap;
  const options = { requestId };
  // Omit restore entirely for the SDK default. Do not emulate it with a capture.
  if (role !== 'default') options.restore = { mode: 'live' };
  const handle = client.observeTerminal(id, event => tap.receive(event), options);
  handle.subscribe({
    snapshot(ack) {
      tap.snapshot(ack);
      // This runs at ACK dispatch, not after awaiting ready/replay.end.
      if (role === 'default' || role === 'live') {
        try { send(a, lane, role === 'default' ? 7 : 13); }
        catch { tap.issues.add('input_failure'); }
      }
    },
    update(message) { tap.update(message); },
  });
  if (role === 'default') send(a, lane, 6); // race the attach, same ordered input lane as #7
  const ack = await rpc('subscribe_terminal_request', requestId, handle.ready);
  streams.push(tap);
  if (ack.subscriptionId !== handle.subscriptionId || ack.subscriptionId !== tap.subscriptionId ||
      Object.values(taps).some(t => t !== tap && (t.slot === tap.slot || t.subscriptionId === tap.subscriptionId))) {
    tap.issues.add('cross_stream');
  }
  if (tap.issues.size) throw deviation;
}

// Wait on a specific high-water marker, not a byte count, timer or SDK ping.
// A local journal separates failed PTY input from loss on the observed streams.
async function barrier(selected = lanes) {
  await until(() => selected.every(lane => {
    if (readFileSync(join(root, lane, 'emitted'), 'utf8') !== journal[lane]) return false;
    return [a, b].filter(Boolean).every(p => {
      const tap = p.taps[lane];
      if (tap.role === 'default' && tap.state !== 'ended') return false;
      const row = tap.row();
      const seen = [...row.replay, ...row.output];
      return seen.includes(seq(lane, tap.through));
    });
  }));
  if (streams.some(s => s.row().issues.length)) throw deviation;
}

async function batch(actor, numbers, selected = lanes) {
  phase = `${actor.role}.send-${numbers[0]}`;
  for (const n of numbers) for (const lane of selected) await bounded(send(actor, lane, n));
  await barrier(selected);
}

async function reconnect(role, gap) {
  phase = `${role}.disconnect`;
  await bounded(b.client.close());
  clients.delete(b.client);
  b = null;
  await presence(1);
  await batch(a, gap);
  await presence(1);
  b = await connect(role);
  await presence(2);
  for (const lane of lanes.toReversed()) await observe(b, lane);
  phase = `${role}.seam`;
  await barrier();
}

async function exit(lane) {
  phase = `${lane}.exit`;
  for (const peer of [a, b]) peer.taps[lane].expectExit = true;
  await bounded(send(b, lane, 'exit'));
  await until(() => [a, b].every(peer => peer.taps[lane].exits === 1));
  assert.equal(readFileSync(join(root, lane, 'emitted'), 'utf8'), journal[lane]);
  const requestId = `list-after-${lane}`;
  const list = await rpc('list_terminals_request', requestId, a.client.listTerminals(undefined, requestId));
  assert.deepEqual(list.terminals.map(t => t.id), lane === 'L' ? [terminals.R.id] : []);
}

async function run() {
  await load();
  a = await connect('continuous');
  for (const lane of lanes) await create(lane);
  for (const key of ['id', 'cwd', 'workspaceId', 'pid']) assert.notEqual(terminals.L[key], terminals.R[key]);
  for (const lane of lanes) await observe(a, lane);
  b = await connect('initial');
  await presence(2);
  for (const lane of lanes) await observe(b, lane);
  await batch(a, [1]);
  await batch(b, [2]);
  await reconnect('default', [3, 4, 5]);
  await batch(b, [8]);
  await batch(a, [9]);
  await reconnect('live', [10, 11, 12]);
  await batch(b, [14]);
  await batch(a, [15]);
  await exit('L');
  await batch(b, [16], ['R']);
  await batch(a, [17], ['R']);
  await exit('R');
  await presence(2);
  phase = 'complete';
}

let failure = null;
try {
  await run();
} catch (error) {
  if (error === deadline || error?.code === 'DAEMON_REQUEST_TIMEOUT' || /timeout|timed out/i.test(error?.message)) {
    failure = 'timeout';
  } else if (error === unsupported) failure = 'unsupported';
  else if (error === deviation) failure = 'deviation';
  else failure = 'fixture';
} finally {
  try { await bounded(Promise.all([...clients].map(c => c.close())), 2000); }
  catch { failure ??= 'shutdown'; }
}
// In particular, a blocked or dead PTY is not proof of a lost SDK frame.
const emitted = {};
for (const lane of lanes) {
  emitted[lane] = new Set();
  if (!terminals[lane]) continue;
  try {
    const data = readFileSync(join(root, lane, 'emitted'), 'utf8');
    if (data !== journal[lane]) failure ??= 'fixture';
    for (const line of data.split('\n')) if (/^\d{3}$/.test(line)) emitted[lane].add(Number(line));
  } catch { failure ??= 'fixture'; }
}
console.log(JSON.stringify({ sdk, phase, sockets, ...summarize(streams, failure, emitted) }));
