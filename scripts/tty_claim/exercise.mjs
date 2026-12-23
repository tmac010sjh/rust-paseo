// Launched by verify.mjs. The only PTY and all socket I/O go through the real SDK.
import assert from 'node:assert/strict';
import { readFile, access } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';

const { SDK_MODULES, HOME, PASEO_HOME } = process.env;
const [endpoint, control] = process.argv.slice(2);
const report = { sdk: '0.21.0', control, barriers: [], firstDeviation: null, completed: false };
const clients = new Map();
const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
const timeout = Symbol('timeout');
let stage = 'baseline', operation = 'load', terminalId;

async function bounded(promise, ms = 4000) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(timeout), ms);
    })]);
  } finally { clearTimeout(timer); }
}

async function until(test) {
  const end = performance.now() + 4000;
  while (!await test()) {
    if (performance.now() >= end) throw timeout;
    await delay(8);
  }
}

const sizeOf = ({ rows, cols }) => `${rows}x${cols}`; // rows x columns, as in stty size

// There is no SDK resize broadcast in v0.21. Sample the server screen separately
// from live output via a short-lived owned subscription. Never parse ANSI history.
async function replaySize(client) {
  const sizes = [];
  let ended = false;
  const tap = client.observeTerminal(terminalId, event => {
    if (event.type !== 'replay') return;
    if (event.replay.type === 'begin') sizes.push(sizeOf(event.replay));
    if (event.replay.type === 'end') ended = true;
  }, { restore: { mode: 'visible-snapshot', scrollbackLines: 0 } });
  try {
    const ack = await bounded(tap.ready);
    assert.equal(ack.error, null);
    await until(() => ended);
    return sizes;
  } finally { await bounded(tap.release()); }
}

async function observe(peer, id = peer.id) {
  const observer = { id, client: peer.client, data: '' };
  observer.stream = peer.client.observeTerminal(terminalId, event => {
    if (event.type !== 'output' || observer.data.length > 4096) observer.invalid = true;
    else observer.data += Buffer.from(event.data).toString('latin1');
  }, { restore: { mode: 'live' } });
  const ack = await bounded(observer.stream.ready);
  assert.equal(ack.error, null);
  assert.equal(ack.terminalId, terminalId);
  assert.equal(ack.subscriptionId, observer.stream.subscriptionId);
  observer.slot = ack.slot;
  peer.observers.push(observer);
  return observer;
}

function compare(entry, peer, field, value) {
  const actual = entry.actual[peer.id] ??= {};
  actual[field] = value;
  if (!isDeepStrictEqual(entry.expected[field], value)) {
    report.firstDeviation ??= { stage: entry.stage, observer: peer.id, field, expected: entry.expected, actual };
  }
}

function witnessLines(peer) {
  // Do not expose unknown PTY data, even in a partial trace after a timeout.
  const lines = peer.data.split('\n');
  const partial = lines.pop();
  const safe = /^(?:(?:WINCH|STTY) \d{1,5} \d{1,5}|ECHO [AB]-\d{1,3})$/;
  const events = lines.map(line => safe.test(line) ? line : 'invalid');
  if (partial || peer.invalid) events.push('invalid');
  peer.data = '';
  return events;
}

async function run() {
  assert(process.permission && process.cwd() === join(HOME, 'workspace'));
  assert.equal(PASEO_HOME, join(HOME, 'paseo'));
  assert.match(endpoint, /^127\.0\.0\.1:[1-9]\d{0,4}$/);
  assert.notEqual(endpoint, '127.0.0.1:6767');
  const base = join(SDK_MODULES, '@getpaseo');
  for (const pkg of ['client', 'protocol', 'server']) {
    const manifest = JSON.parse(await readFile(join(base, pkg, 'package.json'), 'utf8'));
    assert.equal(manifest.version, report.sdk);
  }
  const { createHostClient } = await import(join(base, 'client/dist/node/index.js'));
  const wire = await import(join(base, 'protocol/dist/binary-frames/terminal.js'));
  const { applyTerminalSize } = await import(join(base, 'server/dist/server/terminal/terminal-size-ownership.js'));
  const credential = (await readFile(join(PASEO_HOME, 'local-credential'), 'utf8')).trim();
  assert.match(credential, /^[A-Za-z0-9_-]{43}$/);

  async function connect(id) {
    operation = 'connect';
    const client = createHostClient(endpoint, {
      clientId: `tty-claim-${id}`, clientType: 'browser', logger,
      localCredential: () => credential, reconnect: { enabled: false }, livenessHeartbeat: false,
    });
    const peer = { id, client, observers: [] };
    clients.set(id, peer);
    await bounded(client.connect());
    const features = client.getLastServerInfoMessage().features;
    assert(features.ownedSubscriptions && features['terminal-size-ownership']);
    return peer;
  }

  // Use the installed server's ownership reducer, not the Rust observations, to
  // predict changes. A peer represents a socket, not the reusable clientId.
  let size = { rows: 24, cols: 80 };
  const expected = {
    getSize: () => size,
    send({ rows, cols }) { size = { rows, cols }; },
  };
  stage = 'create';
  const a = await connect('A');
  operation = 'workspace';
  const cwd = process.cwd();
  // Disk-backed workspace creation can exceed a barrier deadline during shared builds.
  // The supervisor's overall SDK limit still applies.
  const workspace = await bounded(a.client.createWorkspace({ source: { kind: 'directory', path: cwd } }), 12000);
  assert.equal(workspace.error, null);
  operation = 'create-pty';
  const pidPath = join(HOME, 'peer.pid');
  const created = await bounded(a.client.createTerminal(cwd, 'tty-claim', undefined, {
    workspaceId: workspace.workspace.id, size, command: '/usr/bin/python3',
    args: ['-I', fileURLToPath(new URL('peer.py', import.meta.url)), pidPath],
  }));
  assert.equal(created.error, null);
  terminalId = created.terminal.id;
  operation = 'foreground-pty';
  await until(() => access(pidPath).then(() => true, () => false));

  async function binary(peer, opcode, payload) {
    const slot = peer.observers[0].slot;
    await bounded(peer.client.sendBinaryFrame(wire.encodeTerminalStreamFrame({ opcode, slot, payload })));
  }

  async function barrier(name, actor, request, lane = 'binary') {
    const transport = control === 'binary' || control === 'json' ? control : lane;
    stage = name;
    const before = size;
    const peers = [actor, ...[...clients.values()].filter(p => p !== actor)];
    // One marker per socket, independent output buffers for all live subscriptions.
    const observers = peers.flatMap(peer => peer.observers);
    const entry = { stage, actor: actor.id, transport, actual: {} };
    report.barriers.push(entry);
    if (request) {
      operation = 'resize';
      entry.request = request;
      entry.expectedAccepted = applyTerminalSize(expected, actor, request);
      if (transport === 'binary') {
        await binary(actor, wire.TerminalStreamOpcode.Resize, wire.encodeTerminalResizePayload(request));
      } else {
        actor.client.sendTerminalInput(terminalId, { type: 'resize', ...request });
      }
    }
    const markers = peers.map(peer => `${peer.id}-${report.barriers.length}`);
    const events = before === size ? [] : [`WINCH ${size.rows} ${size.cols}`];
    for (const marker of markers) events.push(`STTY ${size.rows} ${size.cols}`, `ECHO ${marker}`);
    entry.expected = { events, replay: [sizeOf(size)] };

    // Resize and the first input share the actor's ordered lane. Only advance
    // after every observer has the echo, including for a rejected update.
    try {
      for (const [i, peer] of peers.entries()) {
        operation = `input-${peer.id}`;
        const data = `${markers[i]}\n`;
        if (transport === 'binary') await binary(peer, wire.TerminalStreamOpcode.Input, Buffer.from(data));
        else peer.client.sendTerminalInput(terminalId, { type: 'input', data });
        for (const observer of observers) {
          operation = `echo-${peer.id}-on-${observer.id}`;
          await until(() => observer.invalid || observer.data.includes(`ECHO ${data}`));
          assert(!observer.invalid);
        }
      }
    } finally {
      for (const observer of observers) compare(entry, observer, 'events', witnessLines(observer));
    }
    for (const observer of observers) {
      operation = `replay-${observer.id}`;
      const replay = await replaySize(observer.client).catch(e => [e === timeout ? 'timeout' : 'failed']);
      compare(entry, observer, 'replay', replay);
    }
  }

  async function attach(name, peer) {
    stage = name;
    operation = 'observe';
    await observe(peer);
    await barrier(name, peer);
  }
  await attach('A-observe', a);
  await barrier('A-claim', a, { intent: 'claim', rows: 30, cols: 100 });
  stage = 'B-observe';
  const b = await connect('B');
  await attach(stage, b);

  // Dormant sessions can remain listed during the reconnect grace period.
  const live = async () => (await bounded(a.client.listConnectedClients())).sessions
    .filter(s => s.socketCount > 0).map(s => s.socketCount);
  if (control === 'release') {
    stage = 'A-second-observe';
    operation = 'observe';
    const [first] = a.observers;
    const second = await observe(a, 'A2');
    assert.notEqual(first.slot, second.slot);
    assert.notEqual(first.stream.subscriptionId, second.stream.subscriptionId);
    await barrier(stage, a);
    await barrier('A-first-slot-update', a, { intent: 'update', rows: 31, cols: 101 });

    stage = 'A-release-first';
    operation = 'presence-before';
    report.release = { socketsBefore: await live() };
    assert.deepEqual(report.release.socketsBefore, [1, 1]);
    operation = 'release';
    await bounded(first.stream.release());
    a.observers.shift(); // Switch binary input to the already-live A2, not a new socket.
    operation = 'presence-after';
    report.release.socketsAfter = await live();
    assert.deepEqual(report.release.socketsAfter, [1, 1]);
    await barrier(stage, a);
    await barrier('A-second-slot-update', a, { intent: 'update', rows: 32, cols: 102 });
    await barrier('B-claim', b, { intent: 'claim', rows: 36, cols: 118 }, 'json');
    operation = 'released-callback';
    report.release.callbackQuiet = !first.invalid && first.data === '';
    assert(report.release.callbackQuiet);
    report.completed = true;
    return;
  }

  await barrier('A-owner-update', a, { intent: 'update', rows: 31, cols: 101 });
  await barrier('B-claim', b, { intent: 'claim', rows: 36, cols: 118 });
  // Grow widths monotonically: hidden tab stops after a shrink can independently
  // make ANSI replay unavailable. This test measures ownership, not serialization.
  // Fresh-PTY controls isolate the new socket: no rejected resize requests before
  // B reconnects, so a previous unexpected resize cannot taint its observations.
  if (!control) await barrier('A-stale-update', a, { intent: 'update', rows: 27, cols: 119 });
  await barrier('B-owner-update', b, { intent: 'update', rows: 38, cols: 120 });

  stage = 'B-disconnect';
  operation = 'presence';
  assert.deepEqual(await live(), [1, 1]);
  await bounded(b.client.close());
  clients.delete('B');
  await until(async () => isDeepStrictEqual(await live(), [1]));
  await barrier(stage, a);
  if (!control) await barrier('A-survivor-update', a, { intent: 'update', rows: 28, cols: 121 }, 'json');
  stage = 'B-reconnect-observe';
  const rejoined = await connect('B');
  assert.deepEqual(await live(), [1, 1]);
  await attach(stage, rejoined);
  await barrier('B-new-source-update', rejoined, { intent: 'update', rows: 40, cols: 122 });
  await barrier('A-reclaim', a, { intent: 'claim', rows: 33, cols: 123 }, 'json');
  await barrier('B-reclaim', rejoined, { intent: 'claim', rows: 42, cols: 124 });
  await barrier('B-same-size', rejoined, { intent: 'claim', rows: 42, cols: 124 });
  await barrier('B-final-update', rejoined, { intent: 'update', rows: 43, cols: 125 }, 'json');
  report.completed = true;
}

try {
  await run();
} catch (e) {
  report.failure = { stage, operation, kind: e === timeout ? 'deadline' : e instanceof assert.AssertionError ? 'assertion' : 'sdk-or-setup' };
} finally {
  try {
    if (terminalId) assert((await bounded(clients.get('A').client.killTerminal(terminalId))).success);
  } catch { report.failure ??= 'kill-terminal'; }
  try {
    await bounded(Promise.all([...clients.values()].map(p => p.client.close())));
  } catch { report.failure ??= 'close-clients'; }
}
console.log(JSON.stringify(report));
