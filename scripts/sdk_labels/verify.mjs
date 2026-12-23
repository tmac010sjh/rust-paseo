#!/usr/bin/env node
// Keep the watchdog and ownership of the daemon outside the SDK event loop.
import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { join } from 'node:path';

const binary = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
let stage = 'arguments', interrupted;

function supervise(child) {
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  return {
    child, closed,
    async stop() {
      if (!child.pid || child.exitCode !== null || child.signalCode !== null) return closed;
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
    return port;
  }
  throw new Error('early exit');
}

async function verify() {
  assert.equal(process.argv.length, 3);
  assert.equal(realpathSync(process.argv[2]), binary);
  stage = 'sandbox';
  const root = mkdtempSync('/tmp/rp-9b-labels-');
  const home = join(root, 'daemon');
  const options = { cwd: root, detached: true, env: {
    PATH: '/usr/bin:/bin', HOME: root, PASEO_HOME: home, TMPDIR: root, LANG: 'C.UTF-8',
    GIT_CONFIG_GLOBAL: '/dev/null', GIT_CONFIG_NOSYSTEM: '1', GIT_ALLOW_PROTOCOL: '',
    GIT_TERMINAL_PROMPT: '0', GIT_CEILING_DIRECTORIES: root,
  } };
  const signals = ['SIGTERM', 'SIGINT', 'SIGHUP'];
  const alarm = Promise.withResolvers();
  const abort = reason => {
    interrupted ??= reason;
    alarm.reject(new Error('interrupted'));
  };
  const timeout = () => abort('timeout');
  const deadline = setTimeout(timeout, 45000);
  for (const signal of signals) process.on(signal, abort);
  let startup, daemon, sdk, report;
  try {
    for (const name of ['daemon', 'A', 'B']) mkdirSync(join(root, name), { mode: 0o700 });
    sdk = supervise(fork(new URL('./scenario.mjs', import.meta.url), [], {
      ...options, execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    }));
    for (const generation of [1, 2, 3]) {
      stage = `daemon-${generation}.start`;
      daemon = supervise(spawn(binary, ['--home', home, 'daemon', 'start', '--foreground',
        '--listen', '127.0.0.1:0', '--json'], { ...options, stdio: ['ignore', 'pipe', 'ignore'] }));
      startup = setTimeout(timeout, 8000);
      const port = await Promise.race([ready(daemon.child, home), alarm.promise]);
      clearTimeout(startup);

      stage = `daemon-${generation}.sdk`;
      const reply = once(sdk.child, 'message');
      sdk.child.send({ generation, port });
      const [result] = await Promise.race([reply, alarm.promise,
        sdk.closed.then(() => { throw new Error('SDK exited'); }),
        daemon.closed.then(() => { throw new Error('daemon exited'); })]);
      if (result.failure) return result;
      if (generation < 3) assert.equal(result.restart, generation);
      else {
        assert.equal(result.probeCompleted, true);
        assert.ok(await Promise.race([sdk.closed, alarm.promise]));
        report = result;
      }
      stage = `daemon-${generation}.shutdown`;
      assert.ok(await Promise.race([daemon.stop(), alarm.promise]));
    }
    return report;
  } finally {
    clearTimeout(startup);
    clearTimeout(deadline);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => {
      try { cleanup(); } finally { fail('cleanup.timeout'); process.exit(1); }
    }, 5000);
    try { await Promise.all([sdk?.stop(), daemon?.stop()]); }
    finally {
      clearTimeout(hardStop);
      for (const signal of signals) process.off(signal, abort);
      cleanup();
    }
  }
}

function fail(step) {
  // Never forward child output, SDK exception messages or command arguments.
  console.error(JSON.stringify({ probeCompleted: false, compatible: false,
    failure: { step, status: interrupted ?? 'error' } }));
  process.exitCode = 1;
}

try {
  const report = await verify();
  console.log(JSON.stringify(report));
  if (!report.probeCompleted || report.failure) process.exitCode = 1;
} catch { fail(stage); }
