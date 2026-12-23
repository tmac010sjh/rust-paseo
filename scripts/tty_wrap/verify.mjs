#!/usr/bin/env node
// RP-9K: the SDK runs under a separate deadline and never owns OS cleanup.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createReadStream, existsSync } from 'node:fs';
import { mkdir, mkdtemp, readFile, realpath, rm, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { assertEndpoint, withinDeadline } from '../../tests/node_compat/harness.mjs';
import { cases } from './cases.mjs';

const cli = '/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo';
const latest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules';
const here = import.meta.dirname;
const stop = new AbortController();
for (const sig of ['SIGINT', 'SIGTERM', 'SIGHUP']) process.on(sig, () => stop.abort());
const signal = AbortSignal.any([stop.signal, AbortSignal.timeout(40000)]);

async function ready(daemon, home) {
  for (let i = 0; i < 400; i++) {
    assert(daemon.pid && daemon.exitCode === null && daemon.signalCode === null);
    let info;
    try {
      info = JSON.parse(await readFile(join(home, 'paseo.pid'), { encoding: 'utf8', signal }));
    } catch (error) {
      if (error.code !== 'ENOENT' && !(error instanceof SyntaxError)) throw error;
    }
    if (info?.listen) {
      assert.equal(info.pid, daemon.pid);
      const cred = await stat(join(home, 'local-credential'));
      assert(cred.isFile() && !(cred.mode & 0o077));
      return assertEndpoint(info.listen);
    }
    await delay(20, null, { signal });
  }
  throw new Error('startup timeout');
}

async function fingerprint(daemon, source) {
  // Only one exec. Cargo may replace the shared path while this image is running.
  const file = `/proc/${daemon.pid}/exe`;
  const image = await stat(file);
  assert(image.dev === source.dev && image.ino === source.ino && image.size === source.size);
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(file, { signal })) hash.update(chunk);
  return hash.digest('hex');
}

async function shutdown(daemon, closed, root) {
  daemon.kill('SIGTERM');
  let code;
  try {
    code = await withinDeadline(closed, 4000);
  } catch {
    daemon.kill('SIGKILL');
    code = await withinDeadline(closed, 2000);
  }
  // The PTYs are session leaders, not members of the SDK's process group.
  for (const name of Object.keys(cases)) {
    const file = join(root, `${name}.json`);
    if (!existsSync(file)) continue;
    const { pid } = JSON.parse(await readFile(file, 'utf8'));
    assert(Number.isSafeInteger(pid) && pid > 1);
    for (let i = 0; i < 50 && existsSync(`/proc/${pid}`); i++) await delay(20);
    assert(!existsSync(`/proc/${pid}`));
  }
  assert.equal(code, 0);
}

async function verify([path, filter, ...extra]) {
  let phase = 'arguments', root, daemon, closed, daemonSha256;
  let report = {};
  try {
    assert(path && await realpath(path) === cli && extra.length === 0);
    const names = Object.keys(cases).filter(name => filter === undefined || filter === `--case=${name}`);
    assert(names.length);
    const source = await stat(cli);
    assert(source.isFile() && source.size);
    phase = 'baseline';
    const modules = await realpath(latest);
    phase = 'sandbox';
    root = await mkdtemp(join(here, '.run-'));
    const home = join(root, 'paseo'), cwd = join(root, 'workspace');
    await mkdir(cwd);
    const env = { HOME: root, PASEO_HOME: home, TMPDIR: root, LANG: 'C.UTF-8', PATH: '/usr/bin:/bin',
      GIT_CEILING_DIRECTORIES: root, GIT_CONFIG_NOSYSTEM: '1', GIT_ALLOW_PROTOCOL: '', GIT_TERMINAL_PROMPT: '0' };
    phase = 'start-daemon';
    signal.throwIfAborted();
    daemon = spawn(cli, ['--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'],
      { cwd, env, stdio: 'ignore' });
    closed = new Promise(resolve => {
      daemon.once('error', () => resolve(null));
      daemon.once('close', resolve);
    });
    const endpoint = await ready(daemon, home);
    phase = 'running-image';
    daemonSha256 = await fingerprint(daemon, source);
    phase = 'sdk';
    const { stdout } = await promisify(execFile)(process.execPath, [
      '--permission', '--allow-net', `--allow-fs-read=${root}`, `--allow-fs-read=${modules}`,
      `--allow-fs-read=${join(here, 'exercise.mjs')}`, `--allow-fs-read=${join(here, 'cases.mjs')}`,
      `--allow-fs-read=${join(here, '../../tests/node_compat/harness.mjs')}`,
      join(here, 'exercise.mjs'), endpoint, ...names,
    ], { env: { ...env, SDK_MODULES: modules }, cwd, timeout: 30000, signal, killSignal: 'SIGKILL', maxBuffer: 65536 });
    report = JSON.parse(stdout);
    if (!report.failure) {
      assert.deepEqual(Object.keys(report.steps), names);
      for (const name of names) assert.equal(report.steps[name], cases[name].length);
      const steps = names.flatMap(name => cases[name]);
      assert.equal(report.live, steps.length);
      assert.equal(report.captures, steps.length);
      assert.equal(report.replays, steps.length + names.length); // includes a blank initial view per PTY
      assert.equal(report.reconnects, steps.filter(step => step.reconnect).length);
      assert.equal(daemon.exitCode, null);
      assert.equal(daemon.signalCode, null);
    }
  } catch (error) {
    report.failure ??= error.killed || signal.aborted ? 'deadline' : phase;
  } finally {
    try {
      if (daemon?.pid) await shutdown(daemon, closed, root);
      report.cleanup = true;
    } catch {
      report.cleanup = false;
    }
    if (root) await rm(root, { recursive: true, force: true }).catch(() => { report.cleanup = false; });
  }
  if (stop.signal.aborted) report.failure = 'interrupted';
  const passed = report.cleanup && !report.failure && report.firstDeviation === null;
  return { ...report, daemonSha256, passed };
}

const result = await verify(process.argv.slice(2));
console.log(JSON.stringify(result));
if (!result.passed) process.exitCode = 1;
