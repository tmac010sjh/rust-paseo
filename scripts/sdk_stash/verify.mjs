#!/usr/bin/env node
// Keep the watchdog outside the SDK event loop, including synchronous Git calls.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const source = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));
const scenario = fileURLToPath(new URL('./scenario.mjs', import.meta.url));
// The foreground CLI replaces Python. Its pin stays under our private root
// until both children have stopped, even if the build queue replaces source.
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
  const result = new Promise((resolve, reject) => {
    let text = '';
    function receive(chunk) {
      text += chunk;
      if (text.length > 16384) reject(new Error('oversized result'));
      else {
        try { resolve(JSON.parse(text)); } catch { return; } // split startup record
      }
      child.stdout.off('data', receive);
      child.stdout.resume();
    }
    child.stdout.setEncoding('utf8').on('data', receive);
    closed.then(() => reject(new Error('no result')));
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
async function verify() {
  assert.deepEqual(process.argv.slice(2), [source]);
  phase = 'setup';
  const root = mkdtempSync('/tmp/rp-8r-stash-');
  const home = join(root, 'daemon');
  const options = { cwd: root, env: {
    HOME: root, PASEO_HOME: home, TMPDIR: root, PATH: '/usr/bin:/bin', LANG: 'C.UTF-8',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0', GIT_ALLOW_PROTOCOL: '',
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_DATA_HOME: join(root, 'data'), XDG_STATE_HOME: join(root, 'state'),
  } };
  const interrupted = Promise.withResolvers();
  const abort = () => interrupted.reject(new Error('interrupted'));
  const timeout = () => { phase += '.timeout'; abort(); };
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  let daemon, sdk, timer;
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
    const [report, ok] = await Promise.race([
      Promise.all([sdk.result, sdk.closed]), interrupted.promise,
      daemon.closed.then(() => { throw new Error('early daemon exit'); }),
    ]);
    assert.equal(ok, report.verification_complete && report.verdict !== 'deviation');
    phase = 'shutdown';
    return { ...report, cli_sha256: sha256 };
  } finally {
    clearTimeout(timer);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => { try { cleanup(); } finally { process.exit(1); } }, 5000);
    try {
      const [, clean] = await Promise.all([sdk?.stop(), daemon?.stop()]);
      if (phase === 'shutdown') assert.ok(clean);
    } finally {
      clearTimeout(hardStop);
      cleanup();
      for (const signal of signals) process.off(signal, abort);
    }
  }
}

try {
  const report = await verify();
  console.log(JSON.stringify(report));
  if (!report.verification_complete || report.verdict === 'deviation') process.exitCode = 1;
} catch {
  // Do not emit raw exceptions, daemon output or protocol frames.
  console.error(JSON.stringify({ verification_complete: false, compatible: false, phase }));
  process.exitCode = 1;
}
