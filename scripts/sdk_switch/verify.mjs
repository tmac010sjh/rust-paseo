#!/usr/bin/env node
// The watchdog must keep running even while the SDK worker is in synchronous Git.
import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { summarize } from './report.mjs';

const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));
// exec preserves the PID. Only the supervisor removes the snapshot after exit.
const pinAndExec = `
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pin import pinned_cli
with pinned_cli(sys.argv[2], parent=Path.cwd()) as cli:
    Path('cli.sha256').write_text(cli.sha256)
    os.execv(cli.path, [str(cli.path), *sys.argv[3:]])
`;

function supervise(child) {
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  function signal(name) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
    try { process.kill(-child.pid, name); }
    catch (e) { if (e.code !== 'ESRCH') throw e; }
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
    const record = JSON.parse(text);
    assert.equal(record.action, 'started');
    assert.equal(record.pid, child.pid);
    assert.equal(record.home, home);
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(record.listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    child.stdout.resume();
    return record.listen;
  }
  throw new Error('startup');
}

let step = 'arguments', cli_sha256, cleanShutdown, failure, body;
async function verify() {
  assert.deepEqual(process.argv.slice(2), [source]);
  step = 'setup';
  assert.equal(realpathSync(source), source);
  const root = mkdtempSync('/tmp/rp-10g-switch-');
  const home = join(root, 'daemon');
  const options = { cwd: root, detached: true, env: {
    PATH: '/usr/bin:/bin', LANG: 'C.UTF-8', HOME: root, TMPDIR: root, PASEO_HOME: home,
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0',
    GIT_ALLOW_PROTOCOL: '', GIT_CEILING_DIRECTORIES: root,
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_STATE_HOME: join(root, 'state'), XDG_DATA_HOME: join(root, 'data'),
  } };
  const interrupted = Promise.withResolvers();
  let daemon, worker, timer;
  function abort(reason) {
    failure ??= { step, reason };
    interrupted.reject(new Error('aborted'));
  }
  function deadline(name, ms = 15000) {
    step = name;
    clearTimeout(timer);
    timer = setTimeout(abort, ms, 'timeout');
  }
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  const total = setTimeout(abort, 120000, 'timeout');
  const guard = promise => Promise.race([promise, interrupted.promise,
    daemon.closed.then(() => { throw new Error('daemon exited'); })]);
  try {
    deadline('pin-and-start', 40000);
    mkdirSync(home, { mode: 0o700 });
    daemon = supervise(spawn('/usr/bin/python3', ['-IB', '-c', pinAndExec, pinDir, source,
      '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'],
    { ...options, stdio: ['ignore', 'pipe', 'ignore'] }));
    const listen = await guard(ready(daemon.child, home));
    cli_sha256 = readFileSync(join(root, 'cli.sha256'), 'utf8');
    assert.match(cli_sha256, /^[0-9a-f]{64}$/);
    deadline('worker');
    worker = supervise(fork(new URL('./scenario.mjs', import.meta.url), [listen], {
      ...options, execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    }));
    worker.child.on('message', msg => {
      if (msg.step) deadline(msg.step);
      else body = msg;
    });
    const ok = await guard(worker.closed);
    assert.ok(body && ok === !body.failure);
    failure ??= body.failure;
    step = 'shutdown';
  } finally {
    clearTimeout(total);
    clearTimeout(timer);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => {
      failure ??= { step: 'cleanup', reason: 'timeout' };
      try { cleanup(); } finally { output(); process.exit(1); }
    }, 5000);
    try {
      [, cleanShutdown] = await Promise.all([worker?.stop(), daemon?.stop()]);
      if (step === 'shutdown') assert.ok(cleanShutdown);
    } finally {
      clearTimeout(hardStop);
      clearTimeout(timer);
      for (const signal of signals) process.off(signal, abort);
      cleanup();
    }
  }
}

function output() {
  const report = summarize(body?.results ?? [], failure);
  console.log(JSON.stringify({ sdk: '0.21.0', cli_sha256, cleanShutdown,
    reconnected: body?.reconnected, statusReads: body?.statusReads, ...report }));
  if (!report.verification_complete) process.exitCode = 1;
}
try { await verify(); } catch { failure ??= { step, reason: 'failed' }; }
output();
