#!/usr/bin/env node
// docs/prd/rp-7r-tty-claim.md. Only this supervisor owns OS processes and the home.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream, existsSync } from 'node:fs';
import { mkdir, mkdtemp, readFile, realpath, rm, stat } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { assertEndpoint, withinDeadline } from '../../tests/node_compat/harness.mjs';

const here = fileURLToPath(new URL('.', import.meta.url));
const latest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules';
const stop = new AbortController();
for (const sig of ['SIGINT', 'SIGTERM', 'SIGHUP']) process.on(sig, () => stop.abort());

async function ready(home, child) {
  for (let i = 0; i < 400; i++) {
    stop.signal.throwIfAborted();
    assert(child.pid && child.exitCode === null && child.signalCode === null);
    let info;
    try {
      info = JSON.parse(await readFile(join(home, 'paseo.pid'), 'utf8'));
    } catch (e) {
      if (e.code !== 'ENOENT' && !(e instanceof SyntaxError)) throw e;
    }
    if (info?.listen) {
      assert.equal(info.pid, child.pid);
      const cred = await stat(join(home, 'local-credential'));
      assert(cred.isFile() && (cred.mode & 0o077) === 0);
      return assertEndpoint(info.listen);
    }
    await delay(20);
  }
  throw new Error('startup timeout');
}

async function shutdown(child, closed, root) {
  child.kill('SIGTERM');
  let exit;
  try {
    exit = await withinDeadline(closed, 5000);
  } catch {
    child.kill('SIGKILL');
    exit = await withinDeadline(closed, 2000);
  }
  const path = join(root, 'peer.pid');
  if (existsSync(path)) {
    const pid = Number(await readFile(path, 'utf8'));
    assert(Number.isSafeInteger(pid) && pid > 1);
    for (let i = 0; i < 100 && existsSync(`/proc/${pid}`); i++) await delay(20);
    assert(!existsSync(`/proc/${pid}`));
  }
  assert.equal(exit, 0);
}

function fileDeadline() {
  return AbortSignal.any([stop.signal, AbortSignal.timeout(10000)]);
}

async function fingerprint(path) {
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(path, { signal: fileDeadline() })) hash.update(chunk);
  return hash.digest('hex');
}

async function runCase(binary, control, expectedSha256) {
  let phase = 'baseline', root, daemon, closed, report, daemonSha256;
  try {
    stop.signal.throwIfAborted();
    const modules = await realpath(latest);
    phase = 'sandbox';
    root = await mkdtemp(join(here, '.case-'));
    const home = join(root, 'paseo');
    const cwd = join(root, 'workspace');
    await mkdir(cwd);
    const env = {
      HOME: root, PASEO_HOME: home, TMPDIR: root, LANG: 'C.UTF-8', PATH: '/usr/bin:/bin',
      GIT_CEILING_DIRECTORIES: root,
    };
    stop.signal.throwIfAborted();
    phase = 'start-daemon';
    daemon = spawn(binary, ['--home', home, 'daemon', 'start', '--foreground',
      '--listen', '127.0.0.1:0', '--json'], { cwd, env, stdio: 'ignore' });
    closed = new Promise(resolve => {
      daemon.once('error', () => resolve(null));
      daemon.once('close', resolve);
    });
    const endpoint = await ready(home, daemon);
    // Other worktrees replace the shared build. Identify the running image, not the path.
    phase = 'fingerprint';
    daemonSha256 = await fingerprint(`/proc/${daemon.pid}/exe`);
    if (expectedSha256) {
      phase = 'daemon-fingerprint-mismatch';
      assert.equal(daemonSha256, expectedSha256);
    }
    phase = 'sdk-runner';
    // A separate, read-only SDK process: hard stop even on a stalled SDK event loop.
    const exercise = join(here, 'exercise.mjs');
    const { stdout } = await promisify(execFile)(process.execPath, [
      '--permission', '--allow-net', `--allow-fs-read=${exercise}`, `--allow-fs-read=${modules}`,
      `--allow-fs-read=${root}`, exercise, endpoint, ...(control ? [control] : []),
    ], { env: { ...env, SDK_MODULES: modules }, cwd, signal: stop.signal,
      timeout: 30000, killSignal: 'SIGKILL', maxBuffer: 128 * 1024 });
    report = JSON.parse(stdout);
    if (report.completed) {
      assert.equal(report.control, control);
      const counts = { main: 15, binary: 13, json: 13, release: 8 };
      assert.equal(report.barriers.length, counts[control ?? 'main']);
    }
    assert.equal(daemon.exitCode, null);
    assert.equal(daemon.signalCode, null);
  } catch (error) {
    report ??= {};
    report.failure ??= stop.signal.aborted ? 'interrupted' : error.killed ? 'deadline' : phase;
  } finally {
    try {
      if (daemon?.pid) await shutdown(daemon, closed, root);
      report.cleanup = true;
    } catch {
      report.cleanup = false;
    } finally {
      if (root) await rm(root, { recursive: true, force: true }).catch(() => { report.cleanup = false; });
    }
  }
  report.passed = report.completed === true && report.firstDeviation === null && report.cleanup && !report.failure;
  return { ...report, daemonSha256 };
}

// Keep one private executable across three otherwise independent daemon lifetimes.
// A shared build may be replaced between (or even during) those runs.
async function runSuite(source, expectedSha256) {
  const result = { expectedSha256, runs: {}, cleanup: true };
  let root, phase = 'snapshot';
  try {
    assert((await stat(source)).isFile());
    root = await mkdtemp(join(here, '.case-'));
    const binary = join(root, 'rust-paseo');
    await pipeline(createReadStream(source), createWriteStream(binary, { flags: 'wx', mode: 0o500 }),
      { signal: fileDeadline() });
    result.snapshotSha256 = await fingerprint(binary);
    phase = 'snapshot-fingerprint-mismatch';
    assert.equal(result.snapshotSha256, expectedSha256);

    phase = 'suite';
    for (const control of [undefined, 'binary', 'json']) {
      stop.signal.throwIfAborted();
      const run = await runCase(binary, control, expectedSha256);
      result.runs[control ?? 'main'] = run;
      result.cleanup &&= run.cleanup;
      // A size deviation is evidence, not grounds to skip the controls.
      if (!run.cleanup || run.failure) break;
    }
  } catch {
    result.failure = phase;
  } finally {
    if (root) await rm(root, { recursive: true, force: true }).catch(() => { result.cleanup = false; });
  }
  if (stop.signal.aborted) result.failure = 'interrupted';
  const runs = Object.values(result.runs);
  result.passed = !result.failure && result.cleanup && runs.length === 3 && runs.every(run => run.passed);
  return result;
}

async function main([path, option, ...extra]) {
  const suite = /^--suite=([a-f0-9]{64})$/.exec(option);
  const control = /^--control=(binary|json|release)$/.exec(option);
  if (!path || extra.length || (option !== undefined && !suite && !control)) {
    return { failure: 'arguments', cleanup: true, passed: false };
  }
  const binary = resolve(path);
  return suite ? runSuite(binary, suite[1]) : runCase(binary, control?.[1]);
}

const report = await main(process.argv.slice(2));
console.log(JSON.stringify(report));
if (!report.passed) process.exitCode = 1;
