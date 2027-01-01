#!/usr/bin/env node
/** W3.4 real Node 0.18.2 SDK validates an isolated Rust daemon's crash recovery.
 * node scripts/lifecycle_runtime_oracle.mjs --daemon <built-binary> [--report <path>]
 * Does not build, start a Node daemon, call a model or touch a production home.
 */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { writeSync } from 'node:fs';
import { mkdtemp, readFile, writeFile, readdir, rm } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

const options = new Map();
for (let index = 2; index < process.argv.length; index += 2) {
  assert.ok(['--daemon', '--report'].includes(process.argv[index]) && process.argv[index + 1], 'expected --daemon or --report and path');
  options.set(process.argv[index], resolve(process.argv[index + 1]));
}
assert.ok(options.has('--daemon'), 'a prebuilt isolated Rust daemon is required');
const baseline = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo';
const home = await mkdtemp(join(tmpdir(), 'rp-3d-runtime-oracle-'));
let child, exited, client, stage = 'load-sdk', schemaFrames = 0, invalidFrames = 0;
const sockets = new Set();
const results = [];
function deadline(work, ms = 15000) {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('deadline')), ms); })]).finally(() => clearTimeout(timer));
}
async function stop(signal) {
  if (!child) return;
  child.kill(signal);
  const result = await deadline(exited);
  if (signal !== 'SIGKILL') assert.deepEqual(result, [0, null]);
  else assert.deepEqual(result, [null, signal]);
  child = null;
}
try {
  const pkg = JSON.parse(await readFile(join(baseline, 'client/package.json'), 'utf8'));
  assert.equal(pkg.version, '0.18.2');
  const schemas = await import(pathToFileURL(join(baseline, 'protocol/dist/messages.js')));
  const { DaemonClient } = await import(pathToFileURL(join(baseline, 'client/dist/daemon-client.js')));
  const WebSocket = createRequire(join(baseline, 'client/package.json'))('ws');
  const peer = join(home, 'pi');
  // The daemon reconciles get_state against the reserved native session.
  // Acknowledge the prompt but keep it active until the isolated crash.
  await writeFile(peer, String.raw`#!/usr/bin/python3
import json, os, sys, uuid
from pathlib import Path

session = Path(sys.argv[sys.argv.index("--session") + 1])
native = str(uuid.uuid4())
with session.open("a") as output:
    assert output.tell() == 0
    print(json.dumps({"type": "session", "version": 3, "id": native, "cwd": os.getcwd()}), file=output)

for line in sys.stdin:
    message = json.loads(line)
    kind = message["type"]
    data = {"sessionId": native} if kind == "get_state" else {}
    if kind == "prompt":
        data = {"agentInvoked": True}
    print(json.dumps({"type": "response", "command": kind, "id": message["id"],
                      "success": True, "data": data}), flush=True)
`, { mode: 0o700 });
  let address, token;
  async function start() {
    child = spawn(options.get('--daemon'), ['--home', home, '--listen', '127.0.0.1:0', '--worker-threads', '2', '--pi-binary', peer], {
      env: { PATH: '/usr/bin:/bin', HOME: home, PASEO_HOME: home }, stdio: ['ignore', 'pipe', 'ignore'],
    });
    exited = once(child, 'exit');
    const lines = createInterface({ input: child.stdout });
    const ready = await deadline(Promise.race([
      once(lines, 'line').then(([line]) => JSON.parse(line)),
      once(child, 'error').then(() => { throw new Error('spawn failed'); }),
      exited.then(() => { throw new Error('early exit'); }),
    ]));
    lines.close();
    assert.equal(ready.event, 'listening');
    assert.match(ready.address, /^127\.0\.0\.1:\d+$/);
    assert.notEqual(ready.address, '127.0.0.1:6767');
    address = ready.address;
    token = (await readFile(join(home, 'local-credential'), 'utf8')).trim();
    const logger = { trace() {}, debug() {}, info() {}, warn() {}, error() {}, fatal() {}, child() { return this; } };
    client = new DaemonClient({ url: `ws://${address}/ws`, clientId: 'lifecycle-oracle', clientType: 'cli', localCredential: () => token, logger,
      reconnect: { enabled: false }, livenessHeartbeat: false, webSocketFactory: address => {
        const socket = new WebSocket(address);
        sockets.add(socket);
        socket.on('message', data => {
          const frame = JSON.parse(data.toString());
          if (!schemas.WSOutboundMessageSchema.safeParse(frame).success) invalidFrames++;
          schemaFrames++;
        });
        return socket;
      } });
    await deadline(client.connect());
  }
  async function health(authorized) {
    const response = await fetch(`http://${address}/health`, { headers: authorized ? { Authorization: `Bearer ${token}` } : {}, signal: AbortSignal.timeout(5000) });
    return { code: response.status, data: await response.json() };
  }
  stage = 'start-and-pid-helper';
  await start();
  const pidHelpers = await import(pathToFileURL(join(baseline, 'server/dist/src/server/pid-lock.js')));
  const published = await pidHelpers.getPidLockInfo(home);
  assert.equal(published.pid, child.pid);
  assert.equal(pidHelpers.isPidLockOwnerRunning(published), true);
  assert.equal(published.listen, address);
  results.push('Node helper recognizes the real running Rust PID and endpoint');
  const unauthorized = await health(false);
  assert.deepEqual(unauthorized, { code: 401, data: { error: 'unauthorized' } });
  assert.equal((await health(true)).data.phase, 'ready');
  results.push('health requires local credential even on the shared listener');
  stage = 'seed-through-official-schema';
  const agentId = '00000000-0000-4000-8000-000000000349';
  const socket = new WebSocket(`ws://${address}/ws`);
  sockets.add(socket);
  await deadline(once(socket, 'open'));
  let next = once(socket, 'message');
  socket.send(JSON.stringify({ type: 'hello', clientId: 'lifecycle-seed', clientType: 'cli', protocolVersion: 1, auth: { kind: 'localCredential', token } }));
  await deadline(next);
  const request = { type: 'session', message: { type: 'agent.create.request', requestId: 'create', agentId, config: { provider: 'pi', cwd: home } } };
  schemas.WSInboundMessageSchema.parse(request);
  next = once(socket, 'message');
  socket.send(JSON.stringify(request));
  const [created] = await deadline(next);
  schemas.WSOutboundMessageSchema.parse(JSON.parse(created.toString()));
  assert.equal(JSON.parse(created.toString()).message.type, 'agent.create.response');
  socket.close();
  stage = 'run-and-crash';
  await deadline(client.sendAgentMessage(agentId, 'hold', { messageId: 'durable-admission' }));
  assert.equal((await deadline(client.fetchAgent(agentId))).agent.status, 'running');
  const before = await deadline(client.fetchAgentTimeline(agentId, { projection: 'canonical' }));
  const owner = JSON.parse(await readFile(join(home, 'daemon-execution.json'), 'utf8'));
  const guardians = await readdir(join(home, 'daemon-processes'));
  assert.equal(guardians.filter(name => name.endsWith('.json')).length, 1);
  const registration = JSON.parse(await readFile(join(home, 'daemon-processes', guardians.find(name => name.endsWith('.json'))), 'utf8'));
  assert.equal(registration.executionId, owner.executionId);
  assert.equal(registration.serverId, owner.serverId);
  assert.deepEqual(registration.daemon, owner.process);
  assert.equal(registration.supervisor.processGroup, registration.supervisor.pid);
  const guardian = registration.supervisor;
  assert.equal(owner.process.pid, child.pid);
  assert.equal(guardian.uid, process.getuid());
  assert.equal(guardian.bootId, owner.process.bootId);
  assert.ok(Number.isSafeInteger(guardian.pid) && guardian.pid > 1 && guardian.pid !== child.pid);
  const stat = await readFile(`/proc/${guardian.pid}/stat`, 'utf8');
  const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
  assert.equal(Number(fields[1]), child.pid);
  assert.equal(Number(fields[2]), guardian.processGroup);
  assert.equal(fields[19], guardian.startTicks);
  if (process.env.LIFECYCLE_GUARDIAN_FD !== undefined) {
    const receipt = `${guardian.pid} ${guardian.startTicks}`;
    assert.equal(writeSync(Number(process.env.LIFECYCLE_GUARDIAN_FD), receipt), receipt.length);
  }
  await deadline(client.close());
  client = null;
  await stop('SIGKILL');
  assert.equal(pidHelpers.isPidLockOwnerRunning(await pidHelpers.getPidLockInfo(home)), false);
  results.push('real SDK running turn is durable before isolated SIGKILL');
  stage = 'recover-before-ready';
  await start();
  assert.equal((await readdir(join(home, 'daemon-processes'))).filter(name => name.endsWith('.json')).length, 0);
  const recovered = (await deadline(client.fetchAgent(agentId))).agent;
  assert.equal(recovered.status, 'error');
  assert.equal(recovered.lastError, 'Daemon interrupted before the session completed');
  assert.notEqual(JSON.parse(await readFile(join(home, 'daemon-execution.json'), 'utf8')).executionId, owner.executionId);
  assert.equal((await health(true)).data.recoveredSessions, 1);
  const after = await deadline(client.fetchAgentTimeline(agentId, { projection: 'canonical' }));
  assert.deepEqual(after.entries, before.entries);
  results.push('official SDK running turn has a scoped guardian journal that is reclaimed before replacement ready');
  results.push('strict v0.18.2 SDK accepts recovered error and unchanged timeline');
  stage = 'graceful-restart-idempotence';
  await deadline(client.close());
  client = null;
  await stop('SIGTERM');
  assert.equal(await pidHelpers.getPidLockInfo(home), null);
  await start();
  assert.equal((await health(true)).data.recoveredSessions, 0);
  assert.equal((await deadline(client.fetchAgent(agentId))).agent.status, 'error');
  await deadline(client.close());
  client = null;
  await stop('SIGINT');
  assert.equal(await pidHelpers.getPidLockInfo(home), null);
  const rows = (await readFile(join(home, 'daemon.log'), 'utf8')).trim().split('\n').map(line => JSON.parse(line));
  assert.equal(rows.at(-1).event, 'stopped');
  assert.equal(invalidFrames, 0);
  assert.ok(schemaFrames >= 6);
  results.push('SIGTERM and SIGINT remove own PID and recovery is idempotent');
  const report = { prd: 'docs/prd/rp-3d-daemon-lifecycle-supervisor.md', baseline: '@getpaseo/client@0.18.2', passed: true,
    checksPassed: results.length, results, schemaCheckedFrames: schemaFrames,
    limitations: ['Offline Pi peer, no model or official UI', 'Escaped descendants and PTY death are covered separately by Rust lifecycle_supervisor tests', 'Does not certify worst-case uninterruptible kernel I/O or mixed-workload P99/RSS'] };
  if (options.has('--report')) await writeFile(options.get('--report'), `${JSON.stringify(report, null, 2)}\n`);
  console.log(JSON.stringify(report, null, 2));
} catch {
  // SDK exceptions may contain credentials or payloads. Expose our fixed stage only.
  console.error(`Lifecycle runtime oracle failed at ${stage}`);
  process.exitCode = 1;
} finally {
  for (const socket of sockets) socket.terminate();
  if (client) await deadline(client.close(), 2000).catch(() => {});
  if (child && child.exitCode === null && child.signalCode === null) {
    child.kill('SIGTERM');
    await deadline(exited, 5000).catch(async () => { child.kill('SIGKILL'); await deadline(exited, 2000).catch(() => {}); });
  }
  await rm(home, { recursive: true, force: true });
}
