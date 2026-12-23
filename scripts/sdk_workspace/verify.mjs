#!/usr/bin/env node
// The supervisor owns both processes, even if the SDK stops making progress.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, realpathSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const binary = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const worker = fileURLToPath(new URL('./workspace.mjs', import.meta.url));
let phase = 'arguments', firstDeviation, interruption;

function fail() {
  const failure = { phase, field: 'supervisor', expected: 'completed', actual: interruption ?? 'failed' };
  console.error(JSON.stringify({ identityVerified: false, firstDeviation: firstDeviation ?? failure, failure }));
  process.exitCode = 1;
}

function launch(command, args, options, stdio) {
  const child = spawn(command, args, { ...options, stdio });
  const closed = new Promise(resolve => {
    child.on('error', () => resolve(false));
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
    return port;
  }
  throw new Error('early exit');
}

async function verify() {
  assert.equal(process.argv.length, 3);
  assert.equal(realpathSync(process.argv[2]), binary);
  const root = mkdtempSync('/tmp/rp-8j-');
  const home = join(root, 'daemon');
  const options = { cwd: root, env: {
    HOME: root, PASEO_HOME: home, TMPDIR: root, LANG: 'C.UTF-8', PATH: '/usr/bin:/bin',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0',
    XDG_CONFIG_HOME: join(root, 'config'), XDG_CACHE_HOME: join(root, 'cache'),
    XDG_STATE_HOME: join(root, 'state'), XDG_DATA_HOME: join(root, 'data'),
  } };
  let sdk, daemon, startup, result;
  const signals = ['SIGINT', 'SIGHUP', 'SIGTERM'];
  const interrupted = Promise.withResolvers();
  const abort = reason => {
    interruption ??= reason;
    interrupted.reject(new Error('interrupted'));
  };
  const timeout = () => abort('timeout');
  const deadline = setTimeout(timeout, 40000);
  for (const signal of signals) process.on(signal, abort);
  try {
    phase = 'fixtures';
    mkdirSync(home, { mode: 0o700 });
    for (const slot of ['A', 'B']) {
      const cwd = join(root, slot, 'same');
      mkdirSync(cwd, { recursive: true });
      const git = (...args) => execFileSync('/usr/bin/git', args, {
        ...options, cwd, stdio: 'ignore', timeout: 2500, killSignal: 'SIGKILL',
      });
      git('init', '-b', `fixture-${slot}`);
      git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
        'commit', '--allow-empty', '-m', `fixture-${slot}`);
    }

    sdk = launch(process.execPath, [worker], options, ['ignore', 'ignore', 'ignore', 'ipc']);
    for (const generation of [1, 2]) {
      phase = `daemon-${generation}.start`;
      daemon = launch(binary, ['--home', home, 'daemon', 'start', '--foreground',
        '--listen', '127.0.0.1:0', '--json'], options, ['ignore', 'pipe', 'ignore']);
      startup = setTimeout(timeout, 8000);
      const port = await Promise.race([ready(daemon.child, home), interrupted.promise]);
      clearTimeout(startup);

      phase = `daemon-${generation}.sdk`;
      const message = once(sdk.child, 'message');
      sdk.child.send({ port });
      const [reply] = await Promise.race([message, interrupted.promise,
        sdk.closed.then(() => { throw new Error('SDK exited'); }),
        daemon.closed.then(() => { throw new Error('daemon exited'); })]);
      firstDeviation ??= reply.firstDeviation;
      if (reply.failure) return reply;
      if (generation === 1) assert.equal(reply.restart, true);
      else {
        assert.equal(reply.identityVerified, true);
        result = reply;
        assert.ok(await Promise.race([sdk.closed, interrupted.promise]));
      }
      phase = `daemon-${generation}.shutdown`;
      assert.ok(await Promise.race([daemon.stop(), interrupted.promise]));
    }
    return result;
  } finally {
    clearTimeout(startup);
    clearTimeout(deadline);
    const cleanup = () => rmSync(root, { recursive: true, force: true });
    const hardStop = setTimeout(() => {
      try { cleanup(); } finally { phase = 'cleanup.timeout'; fail(); process.exit(1); }
    }, 5000);
    try { await Promise.all([sdk?.stop(), daemon?.stop()]); }
    finally {
      clearTimeout(hardStop);
      for (const signal of signals) process.off(signal, abort);
      cleanup();
    }
  }
}

try {
  const report = await verify();
  if (report.failure) process.exitCode = 1;
  console.log(JSON.stringify(report));
} catch {
  // Do not echo child output, command arguments, environment or SDK exceptions.
  fail();
}
