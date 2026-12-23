#!/usr/bin/env node
// Own the deadlines and both process groups outside the SDK's event loop.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));
const worker = fileURLToPath(new URL('./scenario.mjs', import.meta.url));
const pin = `
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pin import pinned_cli
with pinned_cli(sys.argv[2], parent=Path.cwd()) as cli:
    os.rename(cli.path, 'rust-paseo')
    print(cli.sha256)
`;
let phase = 'arguments', reason, digest, last;

function launch(command, args, options, ipc = false) {
  const child = spawn(command, args, { ...options, detached: true,
    stdio: ipc ? ['ignore', 'ignore', 'ignore', 'ipc'] : ['ignore', 'pipe', 'ignore'] });
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  function signal(name) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
    try { process.kill(-child.pid, name); } catch (error) { if (error.code !== 'ESRCH') throw error; }
  }
  return {
    child, closed,
    async stop() {
      signal('SIGTERM');
      const kill = setTimeout(() => signal('SIGKILL'), 1500);
      try { return await closed; } finally { clearTimeout(kill); }
    },
  };
}

async function startup(child, home) {
  let text = '';
  for await (const chunk of child.stdout.iterator({ destroyOnReturn: false })) {
    text += chunk;
    assert.ok(text.length <= 16384);
    if (!text.trimEnd().endsWith('}')) continue;
    const ready = JSON.parse(text);
    assert.equal(ready.action, 'started');
    assert.equal(ready.home, home);
    assert.equal(ready.pid, child.pid);
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(ready.listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    child.stdout.resume();
    return port;
  }
  throw new Error('daemon exited');
}

async function verify() {
  assert.deepEqual(process.argv.slice(2), [source]);
  phase = 'setup';
  const root = mkdtempSync('/tmp/rp-9p-archive-');
  const home = join(root, 'daemon');
  const options = { cwd: root, env: {
    HOME: root, PASEO_HOME: home, TMPDIR: root, LANG: 'C.UTF-8', PATH: '/usr/bin:/bin',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0', GIT_ALLOW_PROTOCOL: '',
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_DATA_HOME: join(root, 'data'), XDG_STATE_HOME: join(root, 'state'),
  } };
  let helper, daemon, sdk, timer;
  const interrupted = Promise.withResolvers();
  const abort = cause => { reason ??= cause; interrupted.reject(new Error()); };
  const signals = ['SIGHUP', 'SIGTERM', 'SIGINT'];
  for (const signal of signals) process.on(signal, abort);
  const timeout = () => abort('timeout');
  const total = setTimeout(timeout, 55000);
  const guard = (...jobs) => Promise.race([...jobs, interrupted.promise]);
  const unexpected = () => { throw new Error('early exit'); };
  try {
    mkdirSync(home, { mode: 0o700 });
    phase = 'pin';
    timer = setTimeout(timeout, 12000);
    helper = launch('/usr/bin/python3', ['-IB', '-c', pin, pinDir, source], options);
    digest = '';
    helper.child.stdout.on('data', chunk => { digest += chunk; });
    assert.ok(await guard(helper.closed));
    clearTimeout(timer);
    digest = digest.trim();
    assert.match(digest, /^[a-f0-9]{64}$/);

    sdk = launch(process.execPath, [worker], options, true);
    for (const generation of [1, 2, 3]) {
      phase = `daemon-${generation}.start`;
      timer = setTimeout(timeout, 8000);
      daemon = launch(join(root, 'rust-paseo'), ['--home', home, 'daemon', 'start', '--foreground',
        '--listen', '127.0.0.1:0', '--json'], options);
      const port = await guard(startup(daemon.child, home), sdk.closed.then(unexpected));
      clearTimeout(timer);
      phase = `daemon-${generation}.sdk`;
      const message = once(sdk.child, 'message');
      sdk.child.send({ generation, port });
      const [reply] = await guard(message, sdk.closed.then(unexpected), daemon.closed.then(unexpected));
      last = reply.report;
      if (!last.failure) assert.equal(reply.restart, generation < 3);
      if (!reply.restart) assert.equal(await guard(sdk.closed), !last.failure);
      phase = `daemon-${generation}.stop`;
      assert.ok(await guard(daemon.stop()));
      if (!reply.restart) return last;
    }
  } finally {
    clearTimeout(timer);
    clearTimeout(total);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => {
      try { cleanup(); } finally { phase = 'cleanup'; reason = 'timeout'; fail(); process.exit(1); }
    }, 4500);
    try { await Promise.all([sdk?.stop(), daemon?.stop(), helper?.stop()]); }
    finally {
      clearTimeout(hardStop);
      cleanup();
      for (const signal of signals) process.off(signal, abort);
    }
  }
}

function fail() {
  const failure = { phase, field: 'supervisor', expected: 'completed', actual: reason ?? 'failed' };
  console.error(JSON.stringify({ ...last, verification_complete: false, compatible: false, verdict: 'failed',
    cli_sha256: /^[a-f0-9]{64}$/.test(digest) ? digest : undefined,
    firstDifference: last?.firstDifference ?? failure, failure: last?.failure ?? failure,
    supervisorFailure: last?.failure ? failure : undefined }));
  process.exitCode = 1;
}
try {
  const report = await verify();
  assert.ok(!reason && report);
  console.log(JSON.stringify({ ...report, cli_sha256: digest }));
  if (!report.verification_complete || report.failure) process.exitCode = 1;
} catch { fail(); }
