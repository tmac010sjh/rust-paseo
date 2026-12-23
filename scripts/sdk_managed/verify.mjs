#!/usr/bin/env node
// The watchdog is outside both the SDK/Git event loop and the foreground daemon.
import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { summarize } from './report.mjs';

const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));
// Keep the same private bytes for both launches even if the build queue replaces source.
const pin = `
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pin import pinned_cli
with pinned_cli(sys.argv[2], parent=Path.cwd()) as cli:
    os.rename(cli.path, 'rust-paseo')
    print(cli.sha256)
`;
const results = [], generations = [];
let step = 'arguments', failure, cli_sha256, oracle;

function supervise(child) {
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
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
  throw new Error('no startup record');
}

async function verify() {
  assert.deepEqual(process.argv.slice(2), [source]);
  step = 'setup';
  const root = mkdtempSync('/tmp/rp-10d-managed-');
  const home = join(root, 'daemon');
  const options = { cwd: root, detached: true, stdio: ['ignore', 'pipe', 'ignore'], env: {
    PATH: '/usr/bin:/bin', LANG: 'C.UTF-8', HOME: root, PASEO_HOME: home, TMPDIR: root,
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0',
    GIT_ALLOW_PROTOCOL: '', GIT_CEILING_DIRECTORIES: root,
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_DATA_HOME: join(root, 'data'), XDG_STATE_HOME: join(root, 'state'),
  } };
  let helper, daemon, sdk, timer, checkpoint;
  const interrupted = Promise.withResolvers();
  function abort(reason) {
    failure ??= { step, reason };
    interrupted.reject(new Error());
  }
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  const total = setTimeout(abort, 90000, 'timeout');
  const guard = (...jobs) => Promise.race([...jobs, interrupted.promise]);
  const unexpected = () => { throw new Error('early exit'); };
  function deadline(name, ms = 10000) {
    step = name;
    clearTimeout(timer);
    timer = setTimeout(abort, ms, 'timeout');
  }
  try {
    mkdirSync(home, { mode: 0o700 });
    deadline('pin', 15000);
    helper = supervise(spawn('/usr/bin/python3', ['-IB', '-c', pin, pinDir, source], options));
    let digest = '';
    helper.child.stdout.on('data', chunk => { digest += chunk; });
    assert.ok(await guard(helper.closed));
    assert.match(digest.trim(), /^[0-9a-f]{64}$/);
    cli_sha256 = digest.trim();

    sdk = supervise(fork(new URL('./scenario.mjs', import.meta.url), [], {
      ...options, execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    }));
    sdk.child.on('message', msg => {
      if (msg.step) deadline(msg.step, msg.step === 'fixture' ? 50000 : 10000);
      if (msg.oracle) oracle = msg.oracle;
      if (msg.row) results.push(msg.row);
      if (msg.failure) failure ??= msg.failure;
      if (msg.checkpoint || msg.failure) checkpoint.resolve(msg.checkpoint);
    });
    for (const generation of [1, 2]) {
      deadline(`daemon-${generation}.start`);
      daemon = supervise(spawn(join(root, 'rust-paseo'), ['--home', home, 'daemon', 'start',
        '--foreground', '--listen', '127.0.0.1:0', '--json'], options));
      const port = await guard(ready(daemon.child, home), sdk.closed.then(unexpected));
      generations.push({ generation, port });
      deadline(`daemon-${generation}.sdk`);
      checkpoint = Promise.withResolvers();
      sdk.child.send({ generation, port });
      const state = await guard(checkpoint.promise, sdk.closed.then(unexpected), daemon.closed.then(unexpected));
      assert.equal(state, generation === 1 ? 'restart' : 'done');
      if (state === 'done') assert.ok(await guard(sdk.closed));
      deadline(`daemon-${generation}.stop`, 4500);
      assert.ok(await guard(daemon.stop()));
    }
  } finally {
    clearTimeout(total);
    clearTimeout(timer);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => {
      failure ??= { step: 'cleanup', reason: 'timeout' };
      try { cleanup(); } finally { output(); process.exit(1); }
    }, 5000);
    try { await Promise.all([sdk?.stop(), daemon?.stop(), helper?.stop()]); }
    finally {
      clearTimeout(hardStop);
      clearTimeout(timer);
      for (const signal of signals) process.off(signal, abort);
      cleanup();
    }
  }
}

function output() {
  const summary = summarize(results, failure);
  console.log(JSON.stringify({ sdk: '0.21.0', cli_sha256, generations, oracle, ...summary }));
  if (!summary.verification_complete) process.exitCode = 1;
}
try { await verify(); }
catch { failure ??= { step, reason: 'failed' }; }
output();
