#!/usr/bin/env node
// Independent live RPC Oracle: official v0.18.2 Pi runtime + session, isolated fake Pi.
import assert from 'node:assert/strict';
import { readFile, writeFile, mkdtemp, rm, chmod } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
const root = process.env.PASEO_PI_ORACLE_ROOT ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server';
const fixture = fileURLToPath(new URL('../tests/fixtures/', import.meta.url));
const isolated = await mkdtemp(join(tmpdir(), 'rp-pi-live-oracle-'));
process.env.HOME = isolated;
process.env.PASEO_HOME = join(isolated, '.paseo');
process.env.PI_CODING_AGENT_DIR = join(isolated, '.pi/agent');
process.env.PI_OFFLINE = '1';
let session;
function canonical(events) {
  const result = [];
  for (const event of events) {
    if (event.type === 'timeline' && ['assistant_message', 'reasoning', 'tool_call'].includes(event.item.type)) {
      const item = { ...event.item };
      const previous = result.at(-1);
      if (['assistant_message', 'reasoning'].includes(item.type) && previous?.item?.type === item.type
          && (item.type !== 'assistant_message' || previous.item.messageId === item.messageId)) previous.item.text += item.text;
      else result.push({ type: 'timeline', provider: 'pi', item });
    } else if (['turn_completed', 'turn_failed', 'turn_canceled'].includes(event.type)) {
      const { turnId, metrics, usage, ...terminal } = event;
      result.push(terminal);
    }
  }
  return result;
}
try {
  const pkg = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  assert.equal(pkg.version, '0.18.2');
  const load = file => import(pathToFileURL(join(root, 'dist/server/server/agent/providers/pi', file)).href);
  const [{ PiCliRuntime }, { PiRpcAgentSession }] = await Promise.all([load('cli-runtime.js'), load('agent.js')]);
  const executable = join(isolated, 'fake pi');
  await writeFile(executable, await readFile(join(fixture, 'fake_pi.py'))); await chmod(executable, 0o700);
  const logger = { debug() {}, info() {}, warn() {}, error() {}, trace() {}, child() { return this; } };
  const runtime = new PiCliRuntime({ command: [executable], logger, requestTimeoutMs: 2000 });
  const runtimeSession = await runtime.startSession({ cwd: isolated, noSession: true, model: 'requested/will-be-overridden', thinkingOptionId: 'low',
    env: { HOME: isolated, PI_CODING_AGENT_DIR: join(isolated, '.pi/agent'), PI_OFFLINE: '1', FAKE_PI_CASE: 'stream', FAKE_FIXTURE: join(fixture, 'stream.jsonl') } });
  session = new PiRpcAgentSession({ runtimeSession, initialState: await runtimeSession.getState(), config: { provider: 'pi', cwd: isolated, model: 'requested/will-be-overridden' }, capabilities: {}, logger });
  const inspect = await session.getRuntimeInfo();
  assert.equal(inspect.provider, 'pi'); assert.equal(inspect.model, 'xc/gpt-6.1-sol'); assert.equal(inspect.thinkingOptionId, 'max');
  const turns = [];
  for (const prompt of ['live first', 'live second']) {
    const events = [];
    let resolve, reject;
    const completed = new Promise((r, e) => { resolve = r; reject = e; });
    const timer = setTimeout(() => reject(new Error('isolated Oracle turn timed out')), 5000);
    const unsubscribe = session.subscribe(event => {
      events.push(event);
      if (['turn_completed', 'turn_failed', 'turn_canceled'].includes(event.type)) resolve();
    });
    try { await session.startTurn(prompt); await completed; } finally { clearTimeout(timer); unsubscribe(); }
    const canonicalEvents = canonical(events);
    assert.equal(canonicalEvents.at(-1).type, 'turn_completed');
    turns.push({ prompt, events: canonicalEvents });
  }
  const result = JSON.parse(JSON.stringify({ baseline: `${pkg.name}@${pkg.version}`, scope: 'official PiCliRuntime + PiRpcAgentSession to isolated fake Pi; two turns on one process; no model/daemon/network', inspect, turns }));
  const path = join(fixture, 'live_snapshot.json');
  if (process.argv.includes('--write')) await writeFile(path, JSON.stringify(result, null, 2) + '\n');
  else assert.deepEqual(result, JSON.parse(await readFile(path, 'utf8')));
  console.log(JSON.stringify({ baseline: result.baseline, inspect, turns: turns.length, rows: turns.map(t => t.events.length), result: 'matched' }));
} finally {
  if (session) await session.close();
  await rm(isolated, { recursive: true, force: true });
}
