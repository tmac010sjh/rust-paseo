#!/usr/bin/env node
// RP-9N: own the foreground CLI separately from the SDK/relay so that even a
// wedged SDK cannot prevent the deadline, daemon shutdown or home cleanup.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { chmodSync, copyFileSync, mkdirSync, mkdtempSync, realpathSync, rmSync,
  symlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

let phase = 'arguments', at;
function launch(command, args, options, stdio) {
  const child = spawn(command, args, { ...options, stdio });
  const closed = new Promise(resolve => {
    child.once('error', () => resolve(false));
    child.once('close', code => resolve(code === 0));
  });
  async function stop() {
    if (!child.pid || child.exitCode !== null || child.signalCode !== null) return closed;
    child.kill('SIGTERM');
    const force = setTimeout(() => child.kill('SIGKILL'), 4000);
    try { return await closed; } finally { clearTimeout(force); }
  }
  return { child, closed, stop };
}

function endpoint(port) {
  assert.ok(Number.isInteger(port) && port > 0 && port <= 65535 && port !== 6767);
  return `127.0.0.1:${port}`;
}

async function listening(child, home) {
  let json = '';
  for await (const chunk of child.stdout) {
    json += chunk;
    assert.ok(json.length < 16384);
    if (!json.trimEnd().endsWith('}')) continue;
    const record = JSON.parse(json);
    assert.equal(record.action, 'started');
    assert.equal(record.home, home);
    assert.equal(record.pid, child.pid);
    assert.equal(record.listen, endpoint(Number(record.listen.split(':')[1])));
    return record.listen;
  }
  throw new Error('early exit');
}

async function verify() {
  assert.equal(process.argv.length, 3);
  const binary = realpathSync(process.argv[2]);
  process.umask(0o077);
  const root = mkdtempSync('/tmp/rp-9n-');
  const home = join(root, 'daemon');
  const bin = join(root, 'bin');
  const work = join(root, 'work');
  const options = { cwd: work, env: {
    HOME: root, PASEO_HOME: home, TMPDIR: root, PATH: bin, LANG: 'C.UTF-8',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_TERMINAL_PROMPT: '0',
  } };
  let worker, daemon, summary;
  const interrupted = Promise.withResolvers();
  const abort = () => interrupted.reject(new Error('interrupted'));
  const signals = ['SIGINT', 'SIGTERM', 'SIGHUP'];
  for (const signal of signals) process.on(signal, abort);
  const timer = setTimeout(abort, 45000);
  try {
    phase = 'fixtures';
    for (const dir of [home, bin, work]) mkdirSync(dir);
    const peer = join(bin, 'pi');
    copyFileSync(new URL('../cli_history/peer.py', import.meta.url), peer);
    chmodSync(peer, 0o700);
    symlinkSync('/usr/bin/git', join(bin, 'git'));
    writeFileSync(join(home, 'server-id'), 'loopback-oracle\n');

    phase = 'relay';
    const script = fileURLToPath(new URL('./pages.mjs', import.meta.url));
    worker = launch(process.execPath, [script], options, ['ignore', 'ignore', 'ignore', 'ipc']);
    worker.child.on('message', message => {
      if (message.phase) phase = message.phase;
      if (message.at) at = message.at;
      if (message.summary) summary = message.summary;
    });
    const [{ relayPort }] = await Promise.race([once(worker.child, 'message'), interrupted.promise,
      worker.closed.then(() => { throw new Error('relay exited'); })]);
    writeFileSync(join(home, 'config.json'), JSON.stringify({ daemon: { relay: {
      enabled: true, endpoint: endpoint(relayPort), useTls: false, requireProtectedSecurity: true,
    } } }));

    phase = 'daemon';
    daemon = launch(binary, ['--home', home, '--json', 'daemon', 'start', '--foreground',
      '--listen', '127.0.0.1:0'], options, ['ignore', 'pipe', 'ignore']);
    const listen = await Promise.race([listening(daemon.child, home), interrupted.promise]);
    worker.child.send({ listen });
    assert.ok(await Promise.race([worker.closed, interrupted.promise,
      daemon.closed.then(() => { throw new Error('daemon exited'); })]));
    assert.ok(summary);
    phase = 'shutdown';
    assert.ok(await daemon.stop());
    return summary;
  } finally {
    clearTimeout(timer);
    await Promise.all([worker?.stop(), daemon?.stop()]);
    rmSync(root, { recursive: true, force: true });
    for (const signal of signals) process.off(signal, abort);
  }
}

try {
  console.log(JSON.stringify({ ok: true, ...await verify() }));
} catch {
  // No child streams, SDK exceptions, assertion operands, paths or credentials.
  console.error(JSON.stringify({ ok: false, phase, at }));
  process.exitCode = 1;
}
