#!/usr/bin/env node
// Keep the deadline and ownership of the CLI outside the SDK event loop.
import assert from 'node:assert/strict';
import { fork, spawn } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

// exec preserves the PID/process group. The pin lives under the supervisor's
// private root; no fallback to the unpinned shared build on a concurrent swap.
const pin = `
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pin import pinned_cli
with pinned_cli(sys.argv[2], parent=Path.cwd()) as cli:
    Path('cli.sha256').write_text(cli.sha256)
    os.execv(cli.path, [str(cli.path), *sys.argv[3:]])
`;
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));

function supervise(child) {
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  function signal(name) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
    try { process.kill(-child.pid, name); } catch (e) { if (e.code !== 'ESRCH') throw e; }
  }
  return {
    child, closed,
    async stop() {
      signal('SIGTERM');
      const force = setTimeout(() => signal('SIGKILL'), 2000);
      try { return await closed; } finally { clearTimeout(force); }
    },
  };
}

async function endpoint({ child }, home) {
  let text = '';
  for await (const chunk of child.stdout.setEncoding('utf8').iterator({ destroyOnReturn: false })) {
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
    return ready.listen;
  }
  throw new Error('missing receipt');
}

// The separate reference self-test runs its own in-process test server in the
// worker. Only the CLI entry below can produce a report with cli_sha256.
export async function isolated(worker, source) {
  let phase = 'setup', status = 'infrastructure';
  const interrupted = Promise.withResolvers();
  const root = mkdtempSync('/tmp/rp-8u-file-');
  const home = join(root, source ? 'daemon' : '.paseo');
  const options = { cwd: root, detached: true, env: {
    HOME: root, PASEO_HOME: home, TMPDIR: root, PATH: '/usr/bin:/bin', LANG: 'C.UTF-8',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0',
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_DATA_HOME: join(root, 'data'), XDG_STATE_HOME: join(root, 'state'),
  } };
  let daemon, sdk, timer, report, sha256;
  const abort = () => interrupted.reject(new Error('interrupted'));
  const timeout = () => { status = 'timeout'; abort(); };
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  try {
    mkdirSync(home, { mode: 0o700 });
    const args = [];
    if (source) {
      phase = 'pin-and-start';
      timer = setTimeout(timeout, 15000);
      daemon = supervise(spawn('/usr/bin/python3', ['-IB', '-c', pin, pinDir, source,
        '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'],
      { ...options, stdio: ['ignore', 'pipe', 'ignore'] }));
      args.push(await Promise.race([endpoint(daemon, home), interrupted.promise]));
      clearTimeout(timer);
      sha256 = readFileSync(join(root, 'cli.sha256'), 'utf8');
      assert.match(sha256, /^[0-9a-f]{64}$/);
    }

    phase = 'sdk';
    timer = setTimeout(timeout, 45000);
    sdk = supervise(fork(worker, args, { ...options, execArgv: [], stdio: ['ignore', 'ignore', 'ignore', 'ipc'] }));
    sdk.child.once('message', result => { report = result; });
    if (daemon) daemon.closed.then(abort);
    const ok = await Promise.race([sdk.closed, interrupted.promise]);
    assert.ok(ok && report);
    phase = 'shutdown';
    if (source) report.cli_sha256 = sha256;
  } catch {
    // Never forward raw CLI/SDK diagnostics, frames or credentials.
    return { status, phase, compatible: false };
  } finally {
    clearTimeout(timer);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => { try { cleanup(); } finally { process.exit(1); } }, 5000);
    try {
      const [, clean] = await Promise.all([sdk?.stop(), daemon?.stop()]);
      if (daemon && phase === 'shutdown' && !clean) {
        // A stalled service can both time out and require SIGKILL. Keep the
        // primary diagnostic, but never allow an unclean run to pass.
        assert.ok(['timeout', 'mismatch', 'infrastructure'].includes(report.status));
        report.shutdown = 'unclean';
      }
    } finally {
      clearTimeout(hardStop);
      cleanup();
      for (const signal of signals) process.off(signal, abort);
    }
  }
  return report;
}

if (import.meta.main ?? fileURLToPath(import.meta.url) === process.argv[1]) {
  try {
    assert.equal(process.argv.length, 3);
    const report = await isolated(new URL('./scenario.mjs', import.meta.url), resolve(process.argv[2]));
    console.log(JSON.stringify(report));
    const completed = report.compatible ? report.comparisons === 7 : report.status === 'unsupported';
    if (!completed) process.exitCode = 1;
  } catch {
    console.error(JSON.stringify({ status: 'infrastructure', compatible: false }));
    process.exitCode = 1;
  }
}
