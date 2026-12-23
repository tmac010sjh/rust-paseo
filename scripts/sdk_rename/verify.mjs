#!/usr/bin/env node
// A blocked SDK event loop must not disable the watchdog or own daemon cleanup.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));
const worker = fileURLToPath(new URL('./scenario.mjs', import.meta.url));
// Move the verified replica within the private root before leaving pinned_cli.
const pin = `
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pin import pinned_cli
with pinned_cli(sys.argv[2], parent=Path.cwd()) as cli:
    os.rename(cli.path, 'rust-paseo')
    print(cli.sha256)
`;
let phase = 'arguments', interrupted, digest, report;
const daemons = { started: 0, cleanStops: 0 };

function launch(command, args, env, ipc = false) {
  const child = spawn(command, args, { cwd: env.HOME, env, detached: true,
    stdio: ipc ? ['ignore', 'ignore', 'ignore', 'ipc'] : ['ignore', 'pipe', 'ignore'] });
  const closed = new Promise(resolve => {
    // An IPC error need not mean the process is gone. Keep the kill deadline
    // armed and don't delete the sandbox until the actual close event.
    let failed = false;
    child.on('error', () => { failed = true; });
    child.once('close', code => resolve(!failed && code === 0));
  });
  function signal(name) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
    try { process.kill(-child.pid, name); } catch (error) { if (error.code !== 'ESRCH') throw error; }
  }
  async function stop() {
    signal('SIGTERM');
    const kill = setTimeout(() => signal('SIGKILL'), 2000);
    try { return await closed; } finally { clearTimeout(kill); }
  }
  return { child, closed, stop };
}

async function endpoint(child, home) {
  let text = '';
  for await (const chunk of child.stdout.iterator({ destroyOnReturn: false })) {
    text += chunk;
    assert.ok(text.length <= 16384);
    if (!text.trimEnd().endsWith('}')) continue;
    const ready = JSON.parse(text);
    assert.equal(ready.action, 'started');
    assert.equal(ready.pid, child.pid);
    assert.equal(ready.home, home);
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(ready.listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    child.stdout.resume();
    return port;
  }
  throw new Error('early exit');
}

async function verify() {
  assert.deepEqual(process.argv.slice(2), [source]);
  assert.equal(realpathSync(source), source);
  phase = 'sandbox';
  const root = mkdtempSync('/tmp/rp-10l-rename-');
  const home = join(root, 'daemon');
  const env = { HOME: root, PASEO_HOME: home, TMPDIR: root, LANG: 'C.UTF-8', PATH: '/usr/bin:/bin',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_ALLOW_PROTOCOL: '',
    GIT_CEILING_DIRECTORIES: root, GIT_TERMINAL_PROMPT: '0' };
  let helper, daemon, sdk, timer;
  const signals = ['SIGTERM', 'SIGHUP', 'SIGINT'];
  const abort = Promise.withResolvers();
  const interrupt = cause => { interrupted ??= cause; abort.reject(new Error()); };
  const timeout = () => interrupt('timeout');
  for (const signal of signals) process.on(signal, interrupt);
  const total = setTimeout(timeout, 55000);
  const guard = (...jobs) => Promise.race([...jobs, abort.promise]);
  const unexpected = () => { throw new Error('early exit'); };
  try {
    mkdirSync(home, { mode: 0o700 });
    for (const side of ['A', 'B']) mkdirSync(join(root, side, 'same'), { recursive: true });
    phase = 'pin';
    timer = setTimeout(timeout, 12000);
    helper = launch('/usr/bin/python3', ['-IB', '-c', pin, pinDir, source], env);
    let output = '';
    helper.child.stdout.on('data', chunk => { output += chunk; });
    assert.ok(await guard(helper.closed));
    clearTimeout(timer);
    assert.match(output.trim(), /^[0-9a-f]{64}$/);
    digest = output.trim();

    sdk = launch(process.execPath, [worker], env, true);
    for (const generation of [1, 2, 3]) {
      phase = `daemon-${generation}.start`;
      timer = setTimeout(timeout, 8000);
      daemon = launch(join(root, 'rust-paseo'), ['--home', home, 'daemon', 'start',
        '--foreground', '--listen', '127.0.0.1:0', '--json'], env);
      const port = await guard(endpoint(daemon.child, home), sdk.closed.then(unexpected));
      clearTimeout(timer);
      daemons.started++;
      phase = `daemon-${generation}.sdk`;
      const reply = once(sdk.child, 'message');
      sdk.child.send({ generation, port });
      const [message] = await guard(reply, sdk.closed.then(unexpected), daemon.closed.then(unexpected));
      report = message.report;
      assert.equal(message.generation, generation);
      if (report.failure || generation === 3) {
        timer = setTimeout(timeout, 4000);
        assert.equal(await guard(sdk.closed, daemon.closed.then(unexpected)), !report.failure);
        clearTimeout(timer);
      }
      phase = `daemon-${generation}.stop`;
      assert.equal(daemon.child.exitCode, null);
      assert.equal(daemon.child.signalCode, null);
      assert.ok(await guard(daemon.stop()));
      daemons.cleanStops++;
      if (report.failure) break;
      assert.equal(report.verification_complete, generation === 3);
    }
  } finally {
    clearTimeout(timer);
    clearTimeout(total);
    const cleanup = () => rmSync(root, { recursive: true, force: true, maxRetries: 2 });
    const hardStop = setTimeout(() => {
      try { cleanup(); } finally { phase = 'cleanup'; interrupted = 'timeout'; fail(); process.exit(1); }
    }, 5000);
    try { await Promise.all([sdk?.stop(), daemon?.stop(), helper?.stop()]); }
    finally {
      clearTimeout(hardStop);
      for (const signal of signals) process.off(signal, interrupt);
      try { cleanup(); } catch (error) { phase = 'cleanup'; throw error; }
    }
  }
}

function fail() {
  const failure = { phase, status: interrupted ?? 'supervisor_error' };
  console.error(JSON.stringify({ ...report, cli_sha256: digest, daemons, compatible: false, verdict: 'failed',
    verification_complete: false, failure: report?.failure ?? failure,
    supervisorFailure: report?.failure ? failure : undefined }));
  process.exitCode = 1;
}
try {
  await verify();
  assert.ok(!interrupted && report);
  if (report.failure) process.exitCode = 1;
  else assert.ok(report.verification_complete && daemons.started === 3 && daemons.cleanStops === 3);
  console.log(JSON.stringify({ ...report, cli_sha256: digest, daemons }));
} catch { fail(); }
