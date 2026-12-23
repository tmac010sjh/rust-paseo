#!/usr/bin/env node
// Keep all deadlines and process cleanup outside the synchronous Git worker.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));
const scenario = fileURLToPath(new URL('./scenario.mjs', import.meta.url));
// exec preserves the PID. Only the supervisor removes the pin after shutdown.
const execPinned = `
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pin import pinned_cli
with pinned_cli(sys.argv[2], parent=Path.cwd()) as cli:
    Path('cli.sha256').write_text(cli.sha256)
    os.execv(cli.path, [str(cli.path), *sys.argv[3:]])
`;

function launch(command, args, options) {
  const child = spawn(command, args, { ...options, detached: true, stdio: ['ignore', 'pipe', 'ignore'] });
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  // The startup JSON can span multiple lines or chunks.
  const result = new Promise((resolve, reject) => {
    let text = '';
    function receive(chunk) {
      text += chunk;
      if (text.length > 16384) reject(new Error('oversized result'));
      else {
        try { resolve(JSON.parse(text)); } catch { return; }
      }
      child.stdout.off('data', receive);
      child.stdout.resume();
    }
    child.stdout.setEncoding('utf8').on('data', receive);
    closed.then(() => reject(new Error('missing result')));
  });
  function signal(name) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
    try { process.kill(-child.pid, name); } catch (e) { if (e.code !== 'ESRCH') throw e; }
  }
  return {
    pid: child.pid, closed, result,
    async stop() {
      signal('SIGTERM');
      const force = setTimeout(() => signal('SIGKILL'), 2000);
      try { return await closed; } finally { clearTimeout(force); }
    },
  };
}

let phase = 'arguments';
let verdict = 'error';
async function verify() {
  assert.deepEqual(process.argv.slice(2), [source]);
  phase = 'setup';
  const root = mkdtempSync('/tmp/rp-9u-commit-');
  const home = join(root, 'daemon');
  // No inherited Git dir/index, config overlays, user identity or network credentials.
  const options = { cwd: root, env: {
    HOME: root, PASEO_HOME: home, TMPDIR: root, PATH: '/usr/bin:/bin', LANG: 'C.UTF-8',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0', GIT_ALLOW_PROTOCOL: '',
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_DATA_HOME: join(root, 'data'), XDG_STATE_HOME: join(root, 'state'),
  } };
  const interrupted = Promise.withResolvers();
  const abort = () => interrupted.reject(new Error('interrupted'));
  const timeout = () => { verdict = 'timeout'; abort(); };
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  let daemon, sdk, timer, report;
  try {
    phase = 'pin-and-start';
    mkdirSync(home, { mode: 0o700 });
    timer = setTimeout(timeout, 15000);
    daemon = launch('/usr/bin/python3', ['-IB', '-c', execPinned, pinDir, source,
      '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'], options);
    const ready = await Promise.race([daemon.result, interrupted.promise]);
    clearTimeout(timer);
    assert.equal(ready.action, 'started');
    assert.equal(ready.home, home);
    assert.equal(ready.pid, daemon.pid);
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(ready.listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    const sha256 = readFileSync(join(root, 'cli.sha256'), 'utf8');
    assert.match(sha256, /^[0-9a-f]{64}$/);

    phase = 'sdk';
    timer = setTimeout(timeout, 35000);
    sdk = launch(process.execPath, [scenario, ready.listen], options);
    const [body, ok] = await Promise.race([
      Promise.all([sdk.result, sdk.closed]), interrupted.promise,
      daemon.closed.then(() => { throw new Error('early daemon exit'); }),
    ]);
    assert.equal(ok, body.verification_complete);
    report = { ...body, cli_sha256: sha256 };
    phase = 'shutdown';
  } finally {
    clearTimeout(timer);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => { try { cleanup(); } finally { process.exit(1); } }, 5000);
    try {
      const [, clean] = await Promise.all([sdk?.stop(), daemon?.stop()]);
      if (report && !clean) {
        // A wedged daemon may need SIGKILL after an RPC deadline. Preserve
        // the original failure and counters rather than masking the timeout.
        report.daemon_shutdown = 'abnormal';
        if (report.verification_complete) report.verdict = 'error';
        report.verification_complete = false;
        report.compatible = false;
      }
    } finally {
      clearTimeout(hardStop);
      cleanup();
      for (const signal of signals) process.off(signal, abort);
    }
  }
  return report;
}

try {
  const report = await verify();
  console.log(JSON.stringify(report));
  if (!report.verification_complete) process.exitCode = 1;
} catch {
  // Never log raw daemon errors, frames, home or credential.
  console.error(JSON.stringify({ verification_complete: false, compatible: false, verdict, phase }));
  process.exitCode = 1;
}
