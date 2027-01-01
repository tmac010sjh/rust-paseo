#!/usr/bin/env node
// Isolated artifact regression. Only built-in Node APIs and offline Python peers.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { spawn } from 'node:child_process';
import { mkdir, mkdtemp, readFile, writeFile, chmod, rm } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { resolve, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';

const [binaryArg, expectation, outputArg] = process.argv.slice(2);
assert(binaryArg && outputArg && ['baseline', 'fixed'].includes(expectation),
  'usage: node scripts/tests/stop_control.mjs <binary> baseline|fixed <report.json>');
const binary = resolve(binaryArg);
const root = fileURLToPath(new URL('../../', import.meta.url));
const evidence = join(root, 'target/stop-validation');
await mkdir(evidence, { recursive: true });
const home = await mkdtemp(join(evidence, 'artifact-home-'));
const cwd = join(home, 'workspace');
const bin = join(home, 'offline-bin');
await mkdir(cwd);
await mkdir(bin);
let peer = await readFile(new URL('../../crates/paseo-daemon/tests/fixtures/provider_peer.py', import.meta.url), 'utf8');
peer = peer.replace('            text = message["message"]', `            text = message["message"]
            if text == "slow-start":
                log("waiting_start", pid=os.getpid())
                while not Path(os.environ["START_GATE"]).exists(): time.sleep(0.01)
                text = "hang"`)
  .replace('turn = None', "if os.environ.get('IGNORE_STOP') == '1': signal.signal(signal.SIGTERM, signal.SIG_IGN)\nturn = None")
  .replace('        elif kind == "abort":', '        elif kind == "abort" and os.environ.get("IGNORE_STOP") != "1":');
for (const name of ['pi', 'claude', 'codex']) {
  const path = join(bin, name);
  await writeFile(path, peer);
  await chmod(path, 0o700);
}
// No inherited credentials, external Provider executables or production homes.
const env = { HOME: home, PASEO_HOME: home, PATH: `${bin}:/usr/bin:/bin`,
  DAEMON_PEER_LOG: join(home, 'peer.jsonl'), START_GATE: join(home, 'start-gate'), IGNORE_STOP: '1',
  CARGO_INCREMENTAL: '0', CARGO_TARGET_DIR: join(root, 'target/artifact-unused') };
const children = new Set();
const sockets = new Set();
let daemon;
let daemonExited;
const report = { expectation, binary_sha256: createHash('sha256').update(await readFile(binary)).digest('hex'),
  workers: 10, stop_clis: 20, control_connections: 50 };
async function until(fn, milliseconds = 10000) {
  const end = performance.now() + milliseconds;
  while (performance.now() < end) {
    const value = await fn();
    if (value) return value;
    await delay(10);
  }
  throw new Error('isolated fixture readiness/cleanup deadline');
}
async function rows() {
  return (await readFile(join(home, 'peer.jsonl'), 'utf8').catch(() => '')).split('\n').filter(Boolean).map(JSON.parse);
}
async function connect(endpoint, token) {
  const ws = new WebSocket(endpoint);
  sockets.add(ws);
  let sequence = 0;
  const pending = new Map();
  let readyResolve;
  const ready = new Promise(resolve => { readyResolve = resolve; });
  ws.addEventListener('open', () => ws.send(JSON.stringify({ type: 'hello', clientId: 'offline-stop-probe',
    clientType: 'cli', protocolVersion: 1, auth: { kind: 'localCredential', token } })));
  ws.addEventListener('message', ({ data }) => {
    const message = JSON.parse(data).message;
    if (message?.type === 'status' && message.payload?.status === 'server_info') readyResolve();
    const waiter = pending.get(message?.payload?.requestId);
    if (waiter) { pending.delete(message.payload.requestId); waiter(message); }
  });
  await Promise.race([ready, delay(5000).then(() => { throw new Error('offline WS hello deadline'); })]);
  return { close: () => { ws.close(); sockets.delete(ws); },
    rpc: async request => {
      const requestId = `artifact-${process.pid}-${++sequence}`;
      let timer;
      const response = new Promise((resolve, reject) => {
        timer = setTimeout(() => { pending.delete(requestId); reject(new Error('offline RPC deadline')); }, 25000);
        pending.set(requestId, resolve);
      });
      ws.send(JSON.stringify({ type: 'session', message: { ...request, requestId } }));
      try { return await response; } finally { clearTimeout(timer); }
    } };
}
function cli(args, { milliseconds = 15000, peerPid } = {}) {
  const started = performance.now();
  const child = spawn(binary, ['--home', home, '--json', ...args], { cwd, env, stdio: ['ignore', 'pipe', 'pipe'] });
  children.add(child);
  let stdout = '', stderr = '', timedOut = false;
  child.stdout.on('data', chunk => { stdout += chunk; });
  child.stderr.on('data', chunk => { stderr += chunk; });
  const timer = setTimeout(() => { timedOut = true; child.kill('SIGKILL'); }, milliseconds);
  return new Promise((resolve, reject) => {
    child.on('error', reject);
    // Output pipes may close later. Sample before any extra cleanup can run.
    let peerGone;
    if (peerPid !== undefined) {
      child.once('exit', () => { peerGone = !existsSync(`/proc/${peerPid}`); });
    }
    child.on('close', code => {
      clearTimeout(timer); children.delete(child);
      resolve({ code: timedOut ? 124 : code, peerGone, elapsed_ms: Math.round(performance.now() - started),
        stdout_bytes: Buffer.byteLength(stdout), stderr_bytes: Buffer.byteLength(stderr),
        data: stdout ? JSON.parse(stdout) : null, error: stderr ? JSON.parse(stderr).error : null });
    });
  });
}
function confirmed(result) {
  assert.equal(result.code, 0, JSON.stringify(result.error));
  assert.equal(result.data.stoppedCount, 1);
}
function distribution(values) {
  values.sort((a, b) => a - b);
  return { p50_ms: values[Math.floor(values.length / 2)], max_ms: values.at(-1) };
}
async function shutdownDaemon() {
  if (!daemon || daemon.exitCode !== null || daemon.signalCode !== null) return;
  daemon.kill('SIGTERM');
  const escalation = setTimeout(() => daemon.kill('SIGKILL'), 18000);
  try { await daemonExited; } finally { clearTimeout(escalation); }
}
try {
  daemon = spawn(binary, ['--home', home, '--json', 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0'],
    { cwd, env, stdio: ['ignore', 'ignore', 'ignore'] });
  daemonExited = new Promise(resolve => daemon.once('exit', resolve));
  const instance = await until(async () => {
    try {
      const instance = JSON.parse(await readFile(join(home, 'paseo.pid'), 'utf8'));
      return typeof instance.listen === 'string' && !instance.listen.endsWith(':0') ? instance : null;
    } catch { return null; }
  });
  assert.notEqual(Number(instance.listen.split(':').at(-1)), 6767);
  const endpoint = `ws://${instance.listen}/ws`;
  const token = (await readFile(join(home, 'local-credential'), 'utf8')).trim();
  const control = await connect(endpoint, token);
  const workspace = await control.rpc({ type: 'workspace.create.request', source: { kind: 'directory', path: cwd } });
  assert.equal(workspace.type, 'workspace.create.response');
  const workspaceId = workspace.payload.workspace.id;
  const create = async provider => {
    const id = crypto.randomUUID();
    const created = await control.rpc({ type: 'agent.create.request', agentId: id, workspaceId, config: { provider, cwd } });
    assert.equal(created.type, 'agent.create.response');
    return id;
  };
  const send = id => ({ type: 'send_agent_message_request', agentId: id, requestId: undefined,
    messageId: crypto.randomUUID(), text: 'hang' });
  const ids = [];
  for (let i = 0; i < 10; i++) {
    const id = await create(['pi', 'claude', 'codex'][i % 3]);
    const sent = await control.rpc(send(id));
    assert.equal(sent.payload.accepted, true);
    ids.push(id);
  }
  await until(async () => (await rows()).filter(row => row.kind === 'descendant').length === 10);
  const slowId = await create('pi');
  const sending = control.rpc({ ...send(slowId), text: 'slow-start' });
  const waiting = await until(async () => (await rows()).find(row => row.kind === 'waiting_start'));
  assert(Number.isInteger(waiting.pid) && waiting.pid > 0);
  const slowStop = cli(['stop', slowId], { peerPid: waiting.pid });
  const stops = ids.flatMap(id => [cli(['stop', id]), cli(['stop', id])]);
  const controls = Promise.all(Array.from({ length: 50 }, async () => {
    const started = performance.now();
    const connection = await connect(endpoint, token);
    try {
      const response = await connection.rpc({ type: 'fetch_agents_request' });
      assert.equal(response.payload.entries.length, 11);
      return Math.round(performance.now() - started);
    } finally { connection.close(); }
  }));
  const [stopResults, controlResults, slow] = await Promise.all([Promise.all(stops), controls, slowStop]);
  stopResults.forEach(confirmed);
  report.stop = distribution(stopResults.map(row => row.elapsed_ms));
  report.control = distribution(controlResults);
  assert(report.control.max_ms < 2000, 'control requests starved behind stops');
  report.slow = { exit_code: slow.code, elapsed_ms: slow.elapsed_ms, peer_gone_at_exit: slow.peerGone,
    stdout_bytes: slow.stdout_bytes, stderr_bytes: slow.stderr_bytes, error_code: slow.error?.code ?? null };
  if (expectation === 'baseline') {
    assert.equal(slow.code, 124, 'baseline must reproduce caller deadline');
    assert.equal(slow.stdout_bytes + slow.stderr_bytes, 0);
    await writeFile(join(home, 'start-gate'), 'go');
    await sending;
    confirmed(await cli(['stop', slowId]));
  } else {
    confirmed(slow);
    assert.deepEqual(slow.data.agentIds, [slowId]);
    assert(slow.peerGone, 'first stop acknowledged a live provider');
    const interrupted = await sending;
    assert.equal(interrupted.payload.agentId, slowId);
    assert.equal(interrupted.payload.accepted, false);
    assert.match(interrupted.payload.error, /stop/);
  }
  const pids = (await rows()).filter(row => ['spawn', 'descendant'].includes(row.kind)).map(row => row.pid);
  for (const pid of pids) assert(!existsSync(`/proc/${pid}`), `acknowledged provider PID ${pid} still exists`);
  report.confirmed_gone_pids = pids.length;
  // Check reaping while the daemon is still alive, then drain its async log
  // writer before parsing the last JSON line.
  control.close();
  await shutdownDaemon();
  assert.equal(daemon.exitCode, 0, 'daemon did not shut down cleanly');
  const trace = (await readFile(join(home, 'daemon.log'), 'utf8')).trim().split('\n')
    .map(JSON.parse).filter(row => row.event === 'agent_stop');
  report.stop_trace_events = trace.length;
  report.stop_trace_phases = [...new Set(trace.map(row => row.phase))].sort();
  report.stop_trace_timeouts = trace.filter(row => row.outcome === 'timeout').map(row => ({
    phase: row.phase, phase_ms: row.phase_ms, elapsed_ms: row.elapsed_ms,
  }));
  if (expectation === 'fixed') {
    assert.equal(report.stop_trace_timeouts.length, 0);
    const slowTrace = trace.filter(row => row.agent_id === slowId);
    assert.equal(new Set(slowTrace.map(row => row.request_id)).size, 1);
    assert(slowTrace.some(row => row.phase === 'agent_lock' && row.outcome === 'phase_complete'));
    assert(slowTrace.some(row => row.phase === 'complete' && row.outcome === 'success'));
    assert(report.stop_trace_phases.includes('provider_join') && report.stop_trace_phases.includes('complete'));
    assert(trace.every(row => row.request_id.startsWith('cli-') && row.agent_id
      && Number.isInteger(row.elapsed_ms) && Number.isInteger(row.phase_ms)));
  }
  report.passed = true;
} finally {
  for (const socket of sockets) socket.close();
  for (const child of children) child.kill('SIGKILL');
  await shutdownDaemon();
  // Credential-bearing temporary homes are never copied into evidence.
  await rm(home, { recursive: true, force: true });
  await writeFile(resolve(outputArg), `${JSON.stringify(report, null, 2)}\n`);
  console.log(JSON.stringify(report));
}
