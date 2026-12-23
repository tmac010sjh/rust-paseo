// Invoked only by verify.mjs. No raw SDK diagnostics, credentials or frames in reports.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { assertEndpoint, withinDeadline as bound } from '../../tests/node_compat/harness.mjs';
import { cases, initial, expected, screenOf, firstDifference } from './cases.mjs';

const { HOME, PASEO_HOME, SDK_MODULES } = process.env;
const [endpoint, ...names] = process.argv.slice(2);
const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
const report = { sdk: '0.21.0', steps: {}, captures: 0, replays: 0, live: 0, reconnects: 0, firstDeviation: null };
let name, step, client, terminalId, viewer, operation = 'baseline';

function context() {
  const inputs = cases[name]?.slice(0, step).map(({ write, resize, reconnect }) =>
    write ? { write, utf8: Buffer.from(write).toString('hex') } : { resize, reconnect });
  return { name, step, operation, initial, inputs };
}

function compare(field, want, got) {
  const diff = firstDifference(field, want, got);
  if (diff) report.firstDeviation ??= { ...context(), ...diff };
}

async function until(test) {
  const limit = performance.now() + 4000;
  do {
    const value = await test();
    if (value) return value;
    await delay(5);
  } while (performance.now() < limit);
  throw new Error('deadline');
}

async function witness(file) {
  return until(async () => {
    let data;
    try { data = JSON.parse(await readFile(file, 'utf8')); }
    catch (error) { if (error.code === 'ENOENT') return false; throw error; }
    assert(data.step <= step);
    return data.step === step && data;
  });
}

async function render(model, data) {
  await bound(new Promise(resolve => model.write(data, resolve)), 4000);
}

// Never seed a replay with the expected text or with the live renderer. A new
// observer on the same terminal must reconstruct the whole screen from ANSI.
async function attach(createHeadlessTerminal, want) {
  operation = 'observe';
  const events = [];
  const stream = client.observeTerminal(terminalId, event => events.push(event),
    { restore: { mode: 'visible-snapshot', scrollbackLines: 0 } });
  const ack = await bound(stream.ready, 4000);
  compare('subscription.accepted', true, ack.error === null);
  assert.equal(ack.error, null);
  assert.equal(ack.terminalId, terminalId);
  assert.equal(ack.subscriptionId, stream.subscriptionId);
  operation = 'replay';
  await until(() => events.some(e => e.replay?.type === 'end'));
  const replay = events.splice(0).map(event => {
    assert.equal(event.type, 'replay');
    assert.equal(event.terminalId, terminalId);
    assert.equal(event.subscriptionId, stream.subscriptionId);
    return event.replay;
  });
  const begin = replay.shift();
  assert.equal(begin.type, 'begin');
  assert.equal(replay.pop().type, 'end');
  assert(replay.length && replay.every(e => e.type === 'data'));
  const { rows, cols } = begin;
  compare('replay.size', { rows: want.rows, cols: want.cols }, { rows, cols });
  assert(rows === want.rows && cols === want.cols);
  const model = createHeadlessTerminal({ rows, cols, scrollback: 10000 });
  await render(model, Buffer.concat(replay.map(e => e.data)));
  compare('replay', want, screenOf(model));
  report.replays++;
  return { stream, model, events };
}

async function run() {
  assert(process.permission && process.cwd() === join(HOME, 'workspace'));
  assert.equal(PASEO_HOME, join(HOME, 'paseo'));
  assertEndpoint(endpoint);
  const base = join(SDK_MODULES, '@getpaseo');
  for (const pkg of ['client', 'protocol', 'server']) {
    const manifest = JSON.parse(await readFile(join(base, pkg, 'package.json'), 'utf8'));
    assert.equal(manifest.version, report.sdk);
  }
  const { createHostClient } = await import(join(base, 'client/dist/node/index.js'));
  const { createHeadlessTerminal } = await import(join(base, 'server/dist/server/terminal/headless-terminal.js'));
  const credential = (await readFile(join(PASEO_HOME, 'local-credential'), 'utf8')).trim();
  assert.match(credential, /^[A-Za-z0-9_-]{43}$/);

  async function connect() {
    operation = 'connect';
    client = createHostClient(endpoint, { clientId: 'tty-wrap', clientType: 'browser', logger,
      localCredential: () => credential, reconnect: { enabled: false }, livenessHeartbeat: false });
    await bound(client.connect(), 4000);
    const features = client.getLastServerInfoMessage().features;
    assert(features.ownedSubscriptions && features['terminal-size-ownership']);
  }

  await connect();
  operation = 'workspace';
  const cwd = process.cwd();
  const workspace = await bound(client.createWorkspace({ source: { kind: 'directory', path: cwd } }), 12000);
  assert.equal(workspace.error, null);
  for (name of names) {
    assert(Object.hasOwn(cases, name));
    report.steps[name] = step = 0;
    operation = 'create-pty';
    const file = join(HOME, `${name}.json`);
    const created = await bound(client.createTerminal(cwd, name, undefined, {
      workspaceId: workspace.workspace.id, size: initial, command: '/usr/bin/python3',
      args: ['-I', join(import.meta.dirname, 'peer.py'), file],
    }), 4000);
    assert.equal(created.error, null);
    terminalId = created.terminal.id;
    operation = 'foreground';
    const { pid, rows, cols } = await witness(file);
    assert(Number.isSafeInteger(pid) && pid > 1);
    compare('pty', initial, { rows, cols });
    assert.deepEqual({ rows, cols }, initial);
    let want = expected({ cursor: [0, 0], lines: [] }, initial.cols);
    viewer = await attach(createHeadlessTerminal, want.screen);

    for (const action of cases[name]) {
      step++;
      if (action.reconnect) {
        operation = 'disconnect';
        await bound(client.close(), 4000);
        assert(!client.isConnected);
        viewer.model.dispose();
        await connect();
        viewer = await attach(createHeadlessTerminal, want.screen);
        report.reconnects++;
      } else {
        want = expected(action, action.resize ?? want.screen.cols);
      }
      operation = 'pty-size';
      const size = { rows, cols: want.screen.cols };
      if (action.resize) client.sendTerminalInput(terminalId, { type: 'resize', intent: 'claim', ...size });
      // Ordered after resize on the same JSON lane. A newline alone checks the
      // original peer on the new connection without disturbing pending wrap.
      const data = action.write ?? '';
      client.sendTerminalInput(terminalId, { type: 'input', data: `${data}\n` });
      const peer = await witness(file);
      assert.equal(peer.pid, pid);
      compare('pty', size, peer);
      assert(peer.rows === size.rows && peer.cols === size.cols);

      operation = 'live';
      const { model, events, stream } = viewer;
      if (action.resize) model.resize(peer.cols, peer.rows);
      if (data) {
        const bytes = Buffer.from(data);
        await until(() => events.reduce((n, e) => n + e.data.byteLength, 0) >= bytes.length);
        const actual = Buffer.concat(events.splice(0).map(event => {
          assert.equal(event.terminalId, terminalId);
          assert.equal(event.subscriptionId, stream.subscriptionId);
          assert.equal(event.type, 'output');
          return event.data;
        }));
        // Length is just the barrier. Diagnose byte drift, but still render what arrived.
        compare('transport', [...bytes], [...actual]);
        await render(model, actual);
      }
      compare('live', want.screen, screenOf(model));
      report.live++;
      operation = 'capture';
      const capture = await bound(client.captureTerminal(terminalId), 4000);
      assert.equal(capture.terminalId, terminalId);
      compare('capture', want.capture, capture);
      report.captures++;
      if (!action.reconnect) {
        const snapshot = await attach(createHeadlessTerminal, want.screen);
        snapshot.model.dispose();
        await bound(snapshot.stream.release(), 4000);
      }
      assert.equal(events.length, 0);
      report.steps[name]++;
    }
    operation = 'kill-terminal';
    await bound(viewer.stream.release(), 4000);
    viewer.model.dispose();
    viewer = undefined;
    assert((await bound(client.killTerminal(terminalId), 4000)).success);
    terminalId = undefined;
  }
}

try {
  await run();
} catch (error) {
  const kind = error instanceof assert.AssertionError ? 'assertion' :
    error.message === 'deadline' || error.deadline ? 'deadline' : 'sdk-or-setup';
  report.failure = { ...context(), kind };
} finally {
  viewer?.model.dispose();
  if (client?.isConnected && terminalId) await bound(client.killTerminal(terminalId)).catch(() => {});
  if (client) await bound(client.close()).catch(() => { report.failure ??= 'close'; });
}
console.log(JSON.stringify(report));
