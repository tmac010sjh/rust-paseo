#!/usr/bin/env node
// Original v0.18.2 runtime/session -> real Pi -> loopback mock model only.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join, isAbsolute } from 'node:path';
import { pathToFileURL } from 'node:url';
const [executable, cwd, home] = process.argv.slice(2);
assert([executable, cwd, home].every(p => p && isAbsolute(p)));
process.env.HOME = home;
process.env.PASEO_HOME = join(home, '.paseo');
process.env.PI_CODING_AGENT_DIR = join(home, '.pi/agent');
process.env.PI_OFFLINE = '1';
const root = process.env.PASEO_PI_ORACLE_ROOT ?? '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server';
const pkg = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
assert.equal(pkg.version, '0.18.2');
const load = file => import(pathToFileURL(join(root, 'dist/server/server/agent/providers/pi', file)).href);
const [{ PiCliRuntime }, { PiRpcAgentSession }] = await Promise.all([load('cli-runtime.js'), load('agent.js')]);
const logger = { debug() {}, info() {}, warn() {}, error() {}, trace() {}, child() { return this; } };
const runtime = new PiCliRuntime({ command: [executable], logger, requestTimeoutMs: 15000 });
const nativeFile = join(cwd, 'native-session.jsonl');
let session;
const watchdog = setTimeout(() => process.exit(124), 90000);
async function open() {
  const runtimeSession = await runtime.startSession({ cwd, session: nativeFile, model: 'xc/gpt-6.1-sol', thinkingOptionId: 'max' });
  return new PiRpcAgentSession({ runtimeSession, initialState: await runtimeSession.getState(), config: { provider: 'pi', cwd, model: 'xc/gpt-6.1-sol' }, capabilities: {}, logger });
}
async function turn(prompt) {
  let resolve, reject;
  let text = '';
  const done = new Promise((r, e) => { resolve = r; reject = e; });
  const timer = setTimeout(() => reject(new Error('local Pi Oracle timed out')), 30000);
  const unsubscribe = session.subscribe(event => {
    if (event.type === 'timeline' && event.item.type === 'assistant_message') text += event.item.text;
    if (['turn_completed', 'turn_failed', 'turn_canceled'].includes(event.type)) resolve(event.type);
  });
  try {
    await session.startTurn(prompt);
    const terminal = await done;
    assert.equal(terminal, 'turn_completed');
    return { prompt, text, terminal };
  } finally { clearTimeout(timer); unsubscribe(); }
}
try {
  session = await open();
  const inspect = await session.getRuntimeInfo();
  const turns = [];
  for (const prompt of ['rp-first', 'rp-second']) turns.push(await turn(prompt));
  await session.close(); session = undefined;
  session = await open();
  assert.deepEqual(await session.getRuntimeInfo(), inspect);
  turns.push(await turn('rp-resume'));
  console.log(JSON.stringify({ implementation: `node-v${pkg.version}`, inspect, turns, same_process_two_turns: true, resumed_same_session: true }));
} finally {
  if (session) await session.close();
  clearTimeout(watchdog);
}
