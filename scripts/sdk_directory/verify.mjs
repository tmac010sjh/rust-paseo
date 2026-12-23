#!/usr/bin/env node
// RP-7L: supervise both processes here so an SDK stall cannot strand the daemon.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, realpathSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

function launch(command, args, options) {
  const child = spawn(command, args, { ...options, stdio: ['ignore', 'pipe', 'ignore'] });
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  return {
    child, closed,
    async stop() {
      if (!child.pid || child.exitCode !== null || child.signalCode !== null) return closed;
      child.kill('SIGTERM');
      const force = setTimeout(() => child.kill('SIGKILL'), 2000);
      try { return await closed; } finally { clearTimeout(force); }
    },
  };
}

// The CLI prints a pretty-printed JSON object, not necessarily in one chunk.
async function ready(child, home) {
  let text = '';
  for await (const chunk of child.stdout) {
    text += chunk;
    assert.ok(text.length <= 16384);
    if (!text.trimEnd().endsWith('}')) continue;
    const record = JSON.parse(text);
    assert.equal(record.action, 'started');
    assert.equal(record.home, home);
    assert.equal(record.pid, child.pid);
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(record.listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    return record.listen;
  }
  throw new Error('early exit');
}

let phase = 'arguments';
async function verify() {
  assert.equal(process.argv.length, 3);
  const binary = realpathSync(process.argv[2]);
  const root = mkdtempSync('/tmp/rp-7l-directory-');
  const home = join(root, 'daemon');
  const options = { cwd: root, env: {
    HOME: root, PASEO_HOME: home, TMPDIR: root, PATH: '/usr/bin:/bin', LANG: 'C.UTF-8',
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_DATA_HOME: join(root, 'data'), XDG_STATE_HOME: join(root, 'state'),
  } };
  let daemon, sdk, timer, report;
  const interrupted = Promise.withResolvers();
  const abort = () => interrupted.reject(new Error('interrupted'));
  const timeout = () => { phase += '.timeout'; abort(); };
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  try {
    phase = 'start';
    mkdirSync(home, { mode: 0o700 });
    daemon = launch(binary, ['--home', home, 'daemon', 'start', '--foreground',
      '--listen', '127.0.0.1:0', '--json'], options);
    timer = setTimeout(timeout, 10000);
    const endpoint = await Promise.race([ready(daemon.child, home), interrupted.promise]);
    clearTimeout(timer);

    phase = 'directory';
    timer = setTimeout(timeout, 30000);
    sdk = launch(process.execPath, [fileURLToPath(new URL('directory.mjs', import.meta.url)), endpoint], options);
    let output = '';
    sdk.child.stdout.on('data', chunk => {
      if (output.length + chunk.length > 16384) abort();
      else output += chunk;
    });
    const ok = await Promise.race([sdk.closed, interrupted.promise,
      daemon.closed.then(() => { throw new Error('daemon exited'); })]);
    report = JSON.parse(output);
    if (!ok || report.passed !== true) {
      if (/^[a-z0-9.-]{1,80}$/.test(report.phase)) phase = report.phase;
      throw new Error('directory check failed');
    }
    phase = 'shutdown';
  } finally {
    clearTimeout(timer);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => {
      try { cleanup(); } finally { process.exit(1); }
    }, 5000);
    try {
      // Both get SIGTERM immediately, even if the other process is stuck.
      const [, clean] = await Promise.all([sdk?.stop(), daemon?.stop()]);
      if (phase === 'shutdown') assert.ok(clean);
    } finally {
      clearTimeout(hardStop);
      for (const signal of signals) process.off(signal, abort);
      cleanup();
    }
  }
  return report;
}

try {
  console.log(JSON.stringify(await verify()));
} catch {
  // Never forward CLI/SDK stderr, raw frames, credentials or environment.
  console.error(JSON.stringify({ passed: false, phase }));
  process.exitCode = 1;
}
