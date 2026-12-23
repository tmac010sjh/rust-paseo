#!/usr/bin/env node
// Keep the watchdog outside the SDK, synchronous fixture commands and daemon.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const binary = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const pinDir = fileURLToPath(new URL('../artifact_pin/', import.meta.url));
const scenario = fileURLToPath(new URL('./scenario.mjs', import.meta.url));
// Keep the supervisor's child PID across exec. The pin lives under the private root.
const pinAndExec = `
import os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pin import pinned_cli
with pinned_cli(sys.argv[2], parent=Path.cwd()) as cli:
    Path('cli.sha256').write_text(cli.sha256)
    os.execv(cli.path, [str(cli.path), *sys.argv[3:]])
`;

function launch(command, args, options, ipc = false) {
  const child = spawn(command, args, { ...options, detached: true,
    stdio: ipc ? ['ignore', 'ignore', 'ignore', 'ipc'] : ['ignore', 'pipe', 'ignore'] });
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  function signal(name) {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
    try { process.kill(-child.pid, name); } catch (e) { if (e.code !== 'ESRCH') throw e; }
  }
  return { child, closed, async stop() {
    signal('SIGTERM');
    const force = setTimeout(() => signal('SIGKILL'), 1500);
    try { return await closed; } finally { clearTimeout(force); }
  } };
}

async function endpoint(child, home) {
  let text = '';
  for await (const chunk of child.stdout.iterator({ destroyOnReturn: false })) {
    text += chunk;
    assert.ok(text.length <= 16384);
    if (!text.trimEnd().endsWith('}')) continue;
    const ready = JSON.parse(text);
    assert.equal(ready.action, 'started');
    assert.equal(ready.pid, child.pid);
    assert.equal(ready.home, home);
    const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(ready.listen)?.[1]);
    assert.ok(port > 0 && port <= 65535 && port !== 6767);
    child.stdout.resume();
    return ready.listen;
  }
  throw new Error('daemon startup');
}

let phase = 'arguments', verdict = 'error';
async function verify() {
  assert.deepEqual(process.argv.slice(2), [binary]);
  assert.equal(realpathSync(binary), binary);
  phase = 'setup';
  process.umask(0o077);
  const root = mkdtempSync('/tmp/rp-10f-merge-');
  const home = join(root, 'daemon');
  const options = { cwd: root, env: {
    HOME: root, PASEO_HOME: home, TMPDIR: root, PATH: '/usr/bin:/bin', LANG: 'C.UTF-8',
    GIT_MERGE_AUTOEDIT: 'no',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0', GIT_ALLOW_PROTOCOL: '',
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_STATE_HOME: join(root, 'state'), XDG_DATA_HOME: join(root, 'data'),
  } };
  const interrupted = Promise.withResolvers();
  const abort = () => interrupted.reject(new Error('interrupted'));
  const timeout = () => { verdict = 'timeout'; abort(); };
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  let daemon, worker, timer, report;
  try {
    phase = 'pin-and-start';
    mkdirSync(home, { mode: 0o700 });
    timer = setTimeout(timeout, 30000);
    daemon = launch('/usr/bin/python3', ['-IB', '-c', pinAndExec, pinDir, binary,
      '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'], options);
    const listen = await Promise.race([endpoint(daemon.child, home), interrupted.promise]);
    clearTimeout(timer);
    const cliSha256 = readFileSync(join(root, 'cli.sha256'), 'utf8');
    assert.match(cliSha256, /^[0-9a-f]{64}$/);

    phase = 'scenario';
    timer = setTimeout(timeout, 90000);
    worker = launch(process.execPath, [scenario, listen], options, true);
    const result = Promise.race([once(worker.child, 'message'), worker.closed.then(() => { throw new Error('missing report'); })]);
    const [[body], ok] = await Promise.race([
      Promise.all([result, worker.closed]), interrupted.promise,
      daemon.closed.then(() => { throw new Error('daemon exited'); }),
    ]);
    assert.equal(body.verificationComplete, ok);
    report = { ...body, cliSha256 };
    phase = 'shutdown';
  } finally {
    clearTimeout(timer);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => { try { cleanup(); } finally { process.exit(1); } }, 5000);
    try {
      const [, clean] = await Promise.all([worker?.stop(), daemon?.stop()]);
      if (report) {
        report.cleanShutdown = clean;
        if (!clean) {
          if (report.verificationComplete) report.verdict = 'error';
          report.verificationComplete = false;
          report.compatible = false;
        }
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
  if (!report.verificationComplete) process.exitCode = 1;
} catch {
  // Do not echo the environment, raw SDK frames, errors or CLI output.
  console.error(JSON.stringify({ verificationComplete: false, compatible: false, verdict, phase }));
  process.exitCode = 1;
}
