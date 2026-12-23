// Private worker of verify.mjs. No host discovery or ambient SDK configuration.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { repository } from './fixture.mjs';
import { observe } from './observe.mjs';

const manifest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client/package.json';
const worker = import.meta.main ?? fileURLToPath(import.meta.url) === process.argv[1];
const report = {
  compatible: false, status: 'infrastructure', comparisons: 0,
  observeFile: { attempts: 0, subscriptions: 0, updates: 0, releases: 0, beforeAck: 0, afterRelease: null },
  readFile: { attempts: 0, matched: 0, missing: 0 }, barriers: [],
};
let phase = 'setup';
async function bounded(label, work) {
  phase = label;
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => reject(new DOMException(label, 'TimeoutError')), 7000);
    })]);
  } finally { clearTimeout(timer); }
}

// Never infer unsupported from a silent socket or an arbitrary invalid request.
// The SDK correlates rpc_error by requestId (including its generated observe ID).
async function probe(stats, type, work, requestId) {
  stats.attempts++;
  let result;
  try { result = await work(); }
  catch (error) {
    const unsupported = error.code === 'UNSUPPORTED_REQUEST' ||
      (error.code === 'INVALID_REQUEST' && error.userMessage === 'Invalid session request');
    if (!unsupported || error.name !== 'DaemonRpcError' || error.requestType !== type ||
        !error.requestId || (requestId && error.requestId !== requestId)) throw error;
    assert.equal(stats.attempts, (stats.rejected ?? 0) + 1, 'support-lost');
    stats.rejected = stats.attempts;
    stats.code ??= error.code;
    assert.equal(stats.code, error.code, 'rejection-changed');
    return null;
  }
  assert.ok(!stats.rejected, 'support-changed');
  return result;
}

async function read(client, cwd, disk) {
  const stats = report.readFile;
  const id = `file-read-${stats.attempts + 1}`;
  return probe(stats, 'file_explorer_request', async () => {
    let file;
    try { file = await client.readFile(cwd, disk.path, id, 4096, 6000); }
    catch (error) {
      if (disk.status !== 'missing' || !(
        (error.name === 'DaemonRpcError' && error.code === 'NOT_FOUND' &&
          error.requestType === 'file_explorer_request' && error.requestId === id) ||
        (error.name === 'Error' && /^(ENOENT\b|no such file or directory\b|file not found\b)/i.test(error.message))
      )) throw error;
      stats.missing++;
      return { status: 'missing' };
    }
    assert.equal(disk.status, 'ready', 'read-after-delete');
    assert.equal(file.path, disk.path, 'read-path');
    assert.equal(file.kind, 'text', 'read-kind');
    assert.equal(file.modifiedAt, disk.modifiedAt, 'read-time');
    assert.equal(file.size, disk.size, 'read-size');
    assert.ok(file.bytes instanceof Uint8Array && disk.bytes.equals(file.bytes), 'read-bytes');
    stats.matched++;
    return file;
  }, id);
}

async function exercise(client, repo) {
  const stats = report.observeFile;
  const watcher = observe(client, repo, stats);
  let previous, lastRead;
  async function step(name, mode, change) {
    phase = `${name}.disk`;
    if (previous) {
      watcher.check(previous.target, lastRead);
      assert.deepEqual(repo.inspect(), previous);
    }
    const before = watcher.updates;
    if (mode === 'gap' && before !== undefined) {
      await bounded(`${name}.release`, watcher.release);
    }
    change?.();
    const expected = repo.inspect();
    if (mode === 'subscribe') {
      await bounded(`${name}.observe`, () => probe(stats, 'fs.file.subscribe.request',
        () => watcher.subscribe(expected.target)));
    } else if (mode === 'change' && before !== undefined) {
      await bounded(`${name}.update`, () => watcher.changed(before, expected.target));
    } else if (mode === 'gap' && stats.releases) {
      // Give debounced late traffic a window, then fence it with two real
      // same-connection RPCs. Time passing alone is never a positive barrier.
      await delay(250);
    }
    const file = await bounded(`${name}.read`, () => read(client, repo.cwd, expected.target));
    const control = await bounded(`${name}.control`, () => read(client, repo.cwd, expected.sentinel));
    phase = `${name}.barrier`;
    assert.deepEqual(repo.inspect(), expected);
    watcher.check(expected.target, file);
    previous = expected;
    lastRead = file;
    const active = watcher.updates !== undefined;
    if (active && file && control) report.comparisons++;
    report.barriers.push({ step: name, disk: expected.target.status,
      observe: active ? (mode === 'subscribe' ? 'snapshot' : 'update') :
        (mode === 'gap' ? (stats.releases ? 'released' : 'not-tested') : 'unsupported'),
      read: file ? expected.target.status : 'unsupported', control: control ? 'ready' : 'unsupported' });
  }

  await step('initial', 'subscribe');
  await step('in-place', 'change', () => repo.edit('original 原地保存\n'));
  await step('atomic', 'change', () => repo.replace('replaced 原子替换\n'));
  await step('deleted', 'change', () => repo.remove());
  await step('recreated', 'change', () => repo.recreate('重建\n'));
  await step('unsubscribed', 'gap', () => repo.edit('gap — no observers\n'));
  await step('resubscribed', 'subscribe');
  await step('new-generation', 'change', () => repo.edit('updated after resubscribe\n'));
  await step('final-release', 'gap', () => repo.edit('final write\n'));
  phase = 'coverage';
  assert.equal(stats.attempts, 2);
  assert.equal(stats.subscriptions, stats.releases);
  assert.equal(report.readFile.attempts, 18);
  if (!stats.rejected) assert.ok(stats.subscriptions === 2 && stats.updates >= 5);
  if (!report.readFile.rejected) assert.ok(report.readFile.matched === 17 && report.readFile.missing === 1);
  if (stats.rejected || report.readFile.rejected) return 'unsupported';
  assert.equal(report.comparisons, 7);
  return 'compatible';
}

async function run(listen) {
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-8u-file-[a-zA-Z0-9]{6}$/);
  const home = process.env.PASEO_HOME;
  assert.equal(home, join(root, worker ? 'daemon' : '.paseo'));
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(listen)?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const { name, version } = JSON.parse(readFileSync(manifest, 'utf8'));
  assert.equal(name, '@getpaseo/client');
  assert.equal(version, '0.21.0');
  report.sdk = version;
  const sdk = createRequire(manifest).resolve('@getpaseo/client/node');
  const { createHostClient } = await import(pathToFileURL(sdk));
  const credential = readFileSync(join(home, 'local-credential'), 'utf8').trim();
  assert.match(credential, /^[A-Za-z0-9_-]{43}$/);
  const repo = repository(root);
  const client = createHostClient(listen, {
    clientId: 'rp-8u-sdk-file', clientType: 'cli', localCredential: () => credential,
    connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  try {
    await bounded('connect', () => client.connect());
    assert.equal(client.getLastServerInfoMessage().features.ownedSubscriptions, true);
    return await exercise(client, repo);
  } finally {
    const saved = phase;
    await bounded('close', () => client.close());
    phase = saved;
  }
}

export async function compare(listen) {
  try {
    report.status = await run(listen);
    report.compatible = report.status === 'compatible';
  } catch (error) {
    report.phase = phase;
    if (error.name === 'TimeoutError' || /timed out|timeout/i.test(error.message)) report.status = 'timeout';
    else if (!['setup', 'connect', 'close'].includes(phase)) report.status = 'mismatch';
    if (error.code === 'ERR_ASSERTION' && /^[a-z-]{1,36}$/.test(error.message)) report.reason = error.message;
  }
  return report;
}

if (worker) process.send(await compare(process.argv[2]));
