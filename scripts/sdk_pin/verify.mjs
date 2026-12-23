#!/usr/bin/env node
// The supervisor owns the sandbox and watchdog, separately from both event loops.
import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { summarize } from './checks.mjs';

const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));
const pin = `
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pin import pinned_cli
with pinned_cli(sys.argv[2], parent=Path.cwd()) as cli:
    os.rename(cli.path, 'rust-paseo')
    print(cli.sha256)
`;
let step = 'arguments', failure, cli_sha256, report;

function supervise(child) {
  const closed = new Promise(resolve => {
    let failed = false;
    child.on('error', () => { failed = true; });
    child.once('close', code => resolve(!failed && code === 0));
  });
  function signal(name) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
    try { process.kill(-child.pid, name); }
    catch (error) { if (error.code !== 'ESRCH') throw error; }
  }
  return { child, closed, async stop() {
    signal('SIGTERM');
    const force = setTimeout(() => signal('SIGKILL'), 1800);
    try { return await closed; } finally { clearTimeout(force); }
  } };
}

async function ready(child, home) {
  let text = '';
  for await (const chunk of child.stdout.iterator({ destroyOnReturn: false })) {
    text += chunk;
    assert.ok(text.length < 16384);
    if (!text.trimEnd().endsWith('}')) continue;
    const info = JSON.parse(text);
    assert.equal(info.action, 'started');
    assert.equal(info.pid, child.pid);
    assert.equal(info.home, home);
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(info.listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    child.stdout.resume();
    return port;
  }
  throw new Error();
}

async function verify() {
  assert.deepEqual(process.argv.slice(2), [source]);
  step = 'sandbox';
  const root = mkdtempSync('/tmp/rp-10n-pin-');
  const home = join(root, 'daemon');
  const options = { cwd: root, detached: true, stdio: ['ignore', 'pipe', 'ignore'], env: {
    PATH: '/usr/bin:/bin', LANG: 'C.UTF-8', HOME: root, PASEO_HOME: home, TMPDIR: root,
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0',
    GIT_ALLOW_PROTOCOL: '', GIT_CEILING_DIRECTORIES: root,
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_DATA_HOME: join(root, 'data'), XDG_STATE_HOME: join(root, 'state'),
  } };
  let helper, daemon, sdk, timer;
  const interrupted = Promise.withResolvers();
  function abort(reason) {
    failure ??= { step, reason };
    interrupted.reject(new Error());
  }
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  const total = setTimeout(abort, 55000, 'timeout');
  const guard = (...jobs) => Promise.race([...jobs, interrupted.promise]);
  const unexpected = () => { throw new Error(); };
  function deadline(name, ms) {
    step = name;
    clearTimeout(timer);
    timer = setTimeout(abort, ms, 'timeout');
  }
  try {
    mkdirSync(home, { mode: 0o700 });
    deadline('copy', 12000);
    helper = supervise(spawn('/usr/bin/python3', ['-IB', '-c', pin, pinDir, source], options));
    let digest = '';
    helper.child.stdout.on('data', chunk => { digest += chunk; });
    assert.ok(await guard(helper.closed));
    assert.match(digest.trim(), /^[0-9a-f]{64}$/);
    cli_sha256 = digest.trim();
    sdk = supervise(fork(new URL('./scenario.mjs', import.meta.url), [], {
      ...options, execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    }));
    for (const generation of [1, 2, 3]) {
      deadline(`daemon-${generation}.start`, 8000);
      daemon = supervise(spawn(join(root, 'rust-paseo'), ['--home', home, 'daemon', 'start',
        '--foreground', '--listen', '127.0.0.1:0', '--json'], options));
      const port = await guard(ready(daemon.child, home), sdk.closed.then(unexpected));
      deadline(`daemon-${generation}.sdk`, 20000);
      const message = once(sdk.child, 'message');
      sdk.child.send({ generation, port });
      const [reply] = await guard(message, sdk.closed.then(unexpected), daemon.closed.then(unexpected));
      report = reply.report;
      failure ??= report.failure;
      if (!failure) assert.equal(reply.generation, generation);
      if (failure || generation === 3) assert.equal(await guard(sdk.closed), !failure);
      deadline(`daemon-${generation}.stop`, 4000);
      assert.ok(daemon.child.exitCode === null && await guard(daemon.stop()));
      if (failure) break;
    }
  } catch (error) {
    failure ??= { step, reason: 'failed' };
    throw error;
  } finally {
    clearTimeout(total);
    clearTimeout(timer);
    step = 'cleanup';
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => {
      failure = { step, reason: 'timeout' };
      try { cleanup(); } finally { output(); process.exit(1); }
    }, 5000);
    try { await Promise.all([sdk?.stop(), daemon?.stop(), helper?.stop()]); }
    finally {
      clearTimeout(hardStop);
      for (const signal of signals) process.off(signal, abort);
      cleanup();
    }
  }
}

function output() {
  const summary = summarize(report, failure);
  console.log(JSON.stringify({ sdk: '0.21.0', cli_sha256, ...report, ...summary }));
  if (!summary.verification_complete) process.exitCode = 1;
}
try { await verify(); }
catch { failure ??= { step, reason: 'failed' }; }
output();
