#!/usr/bin/env node
/** PRD: docs/prd/rp-3d-daemon-lifecycle-supervisor.md §13.
 * Three serial isolated Rust/Node lifecycle and bounded WS ping comparisons.
 * node scripts/lifecycle_bench.mjs --daemon <binary> --report <json>
 * Neither installed source nor production home/listener is changed.
 */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, mkdir, readFile, writeFile, rm } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { arch, availableParallelism, cpus, loadavg, platform, release, tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';

const baseline = '/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo';
function deadline(work, ms = 30000) {
  let timer;
  return Promise.race([work, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('deadline')), ms); })]).finally(() => clearTimeout(timer));
}
if (process.argv[2] === '--node-worker') {
  const root = process.argv[3];
  const { createTestPaseoDaemon } = await import(pathToFileURL(join(baseline, 'server/dist/server/server/test-utils/paseo-daemon.js')));
  const instance = await createTestPaseoDaemon({ paseoHomeRoot: root, staticDir: join(root, 'static'), cleanup: false,
    listen: '127.0.0.1', listenPort: 0, relayEnabled: false, hostnames: [], mcpEnabled: false, pluginsEnabled: false,
    daemonStatusRpcCapability: true, providerCatalogRefreshTimeoutMs: 1000 });
  assert.notEqual(instance.port, 6767);
  console.log(JSON.stringify({ home: instance.paseoHome, address: `127.0.0.1:${instance.port}` }));
  await new Promise(resolve => { process.once('SIGTERM', resolve); process.once('SIGINT', resolve); });
  await instance.close();
  process.exit(0);
}
const options = new Map();
for (let i = 2; i < process.argv.length; i += 2) {
  assert.ok(['--daemon', '--report'].includes(process.argv[i]) && process.argv[i + 1]);
  options.set(process.argv[i], resolve(process.argv[i + 1]));
}
assert.ok(options.has('--daemon') && options.has('--report'));
const packageInfo = JSON.parse(await readFile(join(baseline, 'server/package.json'), 'utf8'));
assert.equal(packageInfo.version, '0.18.2');
const environment = { architecture: arch(), platform: platform(), kernel: release(), nodeVersion: process.version,
  logicalCpus: availableParallelism(), cpuModel: cpus()[0]?.model, loadAverageAtStart: loadavg() };
const WebSocket = createRequire(join(baseline, 'client/package.json'))('ws');
const inbound = await import(pathToFileURL(join(baseline, 'protocol/dist/messages.js')));
const results = [];
const nearest = (samples, fraction) => [...samples].sort((a, b) => a - b)[Math.ceil(samples.length * fraction) - 1];
let stage = 'start';
async function measure(kind, round) {
  const root = await mkdtemp(join(tmpdir(), 'rp-3d-bench-'));
  await mkdir(join(root, 'tmp'));
  await mkdir(join(root, 'static'));
  const sockets = [];
  const env = { PATH: '/usr/bin:/bin', HOME: root, TMPDIR: join(root, 'tmp'), XDG_CONFIG_HOME: join(root, 'xdg'), PASEO_HOME: root, NO_COLOR: '1' };
  let child, exit;
  try {
    stage = `${kind}-startup`;
    const began = performance.now();
    child = kind === 'rust'
      ? spawn(options.get('--daemon'), ['--home', root, '--listen', '127.0.0.1:0', '--worker-threads', '4'], { env, cwd: root, stdio: ['ignore', 'pipe', 'ignore'] })
      : spawn(process.execPath, [fileURLToPath(import.meta.url), '--node-worker', root], { env, cwd: root, stdio: ['ignore', 'pipe', 'ignore'] });
    exit = once(child, 'exit');
    const output = createInterface({ input: child.stdout });
    const [line] = await deadline(Promise.race([once(output, 'line'), exit.then(() => { throw new Error('early exit'); })]));
    const ready = JSON.parse(line);
    output.close();
    assert.match(ready.address, /^127\.0\.0\.1:\d+$/);
    assert.notEqual(ready.address, '127.0.0.1:6767');
    const startupMs = performance.now() - began;
    const home = ready.home ?? root;
    const token = (await readFile(join(home, 'local-credential'), 'utf8')).trim();
    async function rss() {
      const status = await readFile(`/proc/${child.pid}/status`, 'utf8');
      return { rssKiB: Number(/^VmRSS:\s+(\d+)/m.exec(status)[1]), hwmKiB: Number(/^VmHWM:\s+(\d+)/m.exec(status)[1]) };
    }
    const idle = await rss();
    stage = `${kind}-connect`;
    for (let i = 0; i < 50; i++) {
      const ws = new WebSocket(`ws://${ready.address}/ws`);
      sockets.push(ws);
      await deadline(once(ws, 'open'));
      const next = once(ws, 'message');
      ws.send(JSON.stringify({ type: 'hello', clientId: `lifecycle-bench-${i}`, clientType: 'cli', protocolVersion: 1, auth: { kind: 'localCredential', token } }));
      const [frame] = await deadline(next);
      const hello = inbound.WSOutboundMessageSchema.parse(JSON.parse(frame.toString()));
      assert.equal(hello.message?.payload?.status, 'server_info');
    }
    const samples = [];
    const rounds = 100;
    stage = `${kind}-load`;
    const loadBegan = performance.now();
    await deadline(Promise.all(sockets.map(async (ws, index) => {
      for (let i = 0; i < rounds; i++) {
        const id = `ping-${index}-${i}`;
        const request = { type: 'session', message: { type: 'ping', requestId: id } };
        // Validate once outside the timed region on every connection.
        if (i === 0) inbound.WSInboundMessageSchema.parse(request);
        const pending = new Promise((resolve, reject) => {
          const listener = data => {
            try {
              const message = JSON.parse(data.toString());
              if (message.message?.payload?.requestId !== id) return;
              ws.off('message', listener);
              assert.equal(message.message.type, 'pong');
              resolve();
            } catch (error) { reject(error); }
          };
          ws.on('message', listener);
        });
        const start = performance.now();
        ws.send(JSON.stringify(request));
        await pending;
        samples.push(performance.now() - start);
      }
    })), 90000);
    const loadMs = performance.now() - loadBegan;
    const loaded = await rss();
    // Request graceful shutdown with all 50 sockets still connected.
    stage = `${kind}-shutdown`;
    const stopBegan = performance.now();
    child.kill('SIGTERM');
    assert.deepEqual(await deadline(exit, 17000), [0, null]);
    const shutdownMs = performance.now() - stopBegan;
    child = null;
    return { round, kind, startupMs, shutdownMs, idle, loaded, clients: 50, requests: samples.length, loadMs,
      p50Ms: nearest(samples, 0.5), p99Ms: nearest(samples, 0.99), maxMs: Math.max(...samples), samplesMs: samples };
  } finally {
    for (const ws of sockets) ws.terminate();
    if (child && child.exitCode === null && child.signalCode === null) {
      child.kill('SIGTERM');
      await deadline(exit, 17000).catch(async () => { child.kill('SIGKILL'); await deadline(exit, 2000).catch(() => {}); });
    }
    await rm(root, { recursive: true, force: true });
  }
}
try {
  for (let round = 1; round <= 3; round++) {
    // Exactly one service and one load run at a time, including shutdown.
    for (const kind of ['rust', 'node']) results.push(await measure(kind, round));
  }
  const report = { schemaVersion: 1, prd: 'docs/prd/rp-3d-daemon-lifecycle-supervisor.md', baseline: `@getpaseo/server@${packageInfo.version} createTestPaseoDaemon`,
    profile: options.get('--daemon').includes('/release/') ? 'release' : 'debug', passed: true, rounds: 3,
    environment: { ...environment, loadAverageAtEnd: loadavg() }, results,
    limitations: ['Local WS ping only, no inference or relay', '5000 requests per service/round, not a 5-minute mixed Agent workload',
      'Shared host scheduling and client-side JS can affect timings', 'RSS includes daemon process only; no active Provider or PTY children',
      'Node startup includes official test fixture setup and deterministic provider registry; not an identical feature set',
      'Startup and shutdown measure wall time until ready and actual process exit'] };
  await writeFile(options.get('--report'), `${JSON.stringify(report, null, 2)}\n`);
  console.log(JSON.stringify({ passed: true, rounds: 3, results: results.map(({ samplesMs, ...summary }) => summary) }, null, 2));
} catch {
  console.error(`Lifecycle benchmark failed at ${stage}`);
  process.exitCode = 1;
}
