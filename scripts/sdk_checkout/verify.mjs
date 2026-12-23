#!/usr/bin/env node
// RP-8M: keep the watchdog outside both the SDK and foreground daemon.
import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { join } from 'node:path';

const cli = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
let phase = 'arguments';

function supervise(child) {
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  return {
    child, closed,
    async stop() {
      if (!child.pid || child.exitCode !== null || child.signalCode !== null) return closed;
      // Only our detached process group, including any in-progress fixture Git.
      const signal = name => {
        try { process.kill(-child.pid, name); } catch (error) {
          if (error.code !== 'ESRCH') throw error;
        }
      };
      signal('SIGTERM');
      const force = setTimeout(() => signal('SIGKILL'), 2000);
      try { return await closed; } finally { clearTimeout(force); }
    },
  };
}

async function ready(child, home) {
  let text = '';
  for await (const chunk of child.stdout) {
    text += chunk;
    assert.ok(text.length < 16384);
    if (!text.trimEnd().endsWith('}')) continue;
    const info = JSON.parse(text);
    assert.equal(info.action, 'started');
    assert.equal(info.pid, child.pid);
    assert.equal(info.home, home);
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(info.listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    return info.listen;
  }
  throw new Error('early exit');
}

async function verify() {
  assert.equal(process.argv.length, 3);
  assert.equal(realpathSync(process.argv[2]), cli);
  const root = mkdtempSync('/tmp/rp-8m-checkout-');
  const home = join(root, 'daemon');
  const options = { cwd: root, detached: true, env: {
    PATH: '/usr/bin:/bin', LANG: 'C.UTF-8', HOME: root, PASEO_HOME: home, TMPDIR: root,
    GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_TERMINAL_PROMPT: '0',
    GIT_ALLOW_PROTOCOL: '', GIT_CEILING_DIRECTORIES: root,
  } };
  const interrupted = Promise.withResolvers();
  const abort = () => interrupted.reject(new Error('interrupted'));
  const timeout = () => { phase += '.timeout'; abort(); };
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  let daemon, sdk, timer, report;
  try {
    phase = 'start';
    // An empty home has no relay configuration. No provider/model is requested.
    mkdirSync(home, { mode: 0o700 });
    daemon = supervise(spawn(cli, ['--home', home, 'daemon', 'start', '--foreground',
      '--listen', '127.0.0.1:0', '--json'], { ...options, stdio: ['ignore', 'pipe', 'ignore'] }));
    timer = setTimeout(timeout, 10000);
    const endpoint = await Promise.race([ready(daemon.child, home), interrupted.promise]);
    clearTimeout(timer);

    phase = 'sdk';
    timer = setTimeout(timeout, 40000);
    sdk = supervise(fork(new URL('scenario.mjs', import.meta.url), [endpoint], {
      ...options, execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    }));
    sdk.child.on('message', message => {
      phase = message.step;
      if (message.passed !== undefined) report = message;
    });
    const ok = await Promise.race([sdk.closed, interrupted.promise,
      daemon.closed.then(() => { throw new Error('daemon exited'); })]);
    if (!ok || report?.passed !== true) {
      if (!ok && report?.passed === false) return report;
      throw new Error('incomplete scenario');
    }
    phase = 'shutdown';
    return report;
  } finally {
    clearTimeout(timer);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => {
      try { cleanup(); } finally { process.exit(1); }
    }, 5000);
    try {
      const [, clean] = await Promise.all([sdk?.stop(), daemon?.stop()]);
      if (phase === 'shutdown') assert.ok(clean);
    } finally {
      clearTimeout(hardStop);
      for (const signal of signals) process.off(signal, abort);
      cleanup();
    }
  }
}

try {
  const report = await verify();
  console.log(JSON.stringify(report));
  if (!report.passed) process.exitCode = 1;
} catch {
  // Do not forward exceptions, CLI/SDK output, credentials or raw frames.
  console.error(JSON.stringify({ passed: false, step: phase }));
  process.exitCode = 1;
}
