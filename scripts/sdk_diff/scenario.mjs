// Called by verify.mjs in the private home, never via host discovery.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { setTimeout as pause } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { isDeepStrictEqual as same } from 'node:util';
import { repository } from './git.mjs';

const manifest = '/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/client/package.json';
let phase = 'sdk-load';
async function step(label, work) {
  phase = label;
  let timer;
  try {
    return await Promise.race([work(), new Promise((_, reject) => {
      timer = setTimeout(() => { phase += '.timeout'; reject(new Error()); }, 6000);
    })]);
  } finally { clearTimeout(timer); }
}

// Render SDK hunks back into unified lines; do not use the server's parser.
function files(payload, cwd) {
  assert.equal(payload.cwd, cwd);
  assert.equal(payload.error, null);
  assert.notEqual(payload.diffTooLarge, true);
  const prefixes = { add: '+', remove: '-', context: ' ', header: '' };
  return payload.files.map(({ path, status, isNew, isDeleted, additions, deletions, hunks }) => {
    assert.equal(status, 'ok');
    const lines = hunks.flatMap(hunk => hunk.lines.map(({ type, content }) => {
      assert.ok(Object.hasOwn(prefixes, type));
      return prefixes[type] + content;
    }));
    return { path, isNew, isDeleted, additions, deletions, lines };
  });
}

async function exercise(client, repo) {
  const { cwd } = repo;
  const ids = new Set();
  const stats = { subscriptions: 0, releases: 0, updates: 0, lateBeforeAck: 0,
    intermediateUpdates: 0, staleGapReads: 0, barriers: [] };
  let active, failure, previous;
  // SDK callbacks can swallow exceptions. Latch violations through the next
  // barrier, including messages the SDK no longer routes to a released handle.
  const record = fn => value => {
    try { fn(value); } catch (error) { failure ??= error; }
  };
  function healthy() {
    if (failure) throw failure;
    assert.ok(client.isConnected);
  }
  client.on('checkout_diff_update', record(({ payload }) => {
    assert.equal(payload.subscriptionId, active.id);
    assert.ok(!active.ack);
    if (active.releasing) stats.lateBeforeAck++;
    else active.frames++;
  }));
  client.on('subscription.release.response', record(({ payload }) => {
    assert.ok(active.releasing && !active.ack);
    assert.equal(payload.subscriptionId, active.id);
    active.ack = true;
  }));

  async function release() {
    healthy();
    assert.deepEqual(active.latest, previous);
    active.releasing = true;
    await active.handle.release();
    healthy();
    assert.ok(active.ack);
    assert.equal(active.handle.subscriptionId, null);
    active = null;
    stats.releases++;
  }

  async function read(compare) {
    const value = await client.getCheckoutDiff(cwd, compare);
    healthy();
    return files(value, cwd);
  }

  async function barrier(expected) {
    // A matching event in the history is insufficient: compare the *last*
    // delivered view again after the correlated response on the same socket.
    assert.deepEqual(await read(active.compare), expected);
    assert.deepEqual(repo.files(active.compare), expected);
    assert.deepEqual(active.latest, expected);
    assert.equal(active.frames, active.updates.length);
    stats.intermediateUpdates += active.updates.filter(view => !same(view, expected)).length;
    active.frames = 0;
    active.updates = [];
    previous = expected;
    stats.barriers.push(phase);
  }

  function subscribe(label, compare) {
    return step(label, async () => {
      if (active) await release();
      const expected = repo.files(compare);
      assert.notDeepEqual(expected, previous);
      const handle = client.observeCheckoutDiff(cwd, compare);
      const owner = { handle, compare, updates: [], frames: 0 };
      active = owner;
      handle.subscribe({
        snapshot: record(value => {
          assert.equal(active, owner);
          assert.equal(owner.initial, undefined);
          owner.id = value.subscriptionId;
          owner.initial = value;
          owner.latest = files(value, cwd);
        }),
        update: record(({ type, payload }) => {
          assert.ok(owner === active && !owner.releasing);
          assert.equal(type, 'checkout_diff_update');
          assert.equal(payload.subscriptionId, owner.id);
          owner.latest = files(payload, cwd);
          owner.updates.push(owner.latest);
          stats.updates++;
        }),
        error: () => { failure ??= new Error('observer'); },
      });
      const first = await handle.ready;
      healthy();
      assert.deepEqual(owner.initial, first);
      assert.ok(owner.id && !ids.has(owner.id));
      assert.equal(handle.subscriptionId, owner.id);
      ids.add(owner.id);
      assert.deepEqual(files(first, cwd), expected);
      stats.subscriptions++;
      await barrier(expected);
    });
  }

  function mutate(label, change, changed = true) {
    return step(label, async () => {
      healthy();
      assert.deepEqual(active.latest, previous);
      const before = active.updates.length;
      change();
      const expected = repo.files(active.compare);
      assert.equal(!same(previous, expected), changed);
      // Stage alone keeps the same HEAD-to-worktree patch; no duplicate is due.
      while (changed && (active.updates.length === before || !same(active.latest, expected))) {
        healthy();
        await pause(20);
      }
      await barrier(expected);
    });
  }

  const work = { mode: 'uncommitted' };
  const all = { mode: 'all', baseRef: 'early' };
  await subscribe('clean', work);
  await mutate('edit', () => repo.edit('staged value'));
  await mutate('stage', repo.stage, false);
  await mutate('rename', repo.rename);
  await mutate('overlay', () => repo.edit('unstaged value'));
  await subscribe('base-early', { mode: 'base', baseRef: 'early' });
  await subscribe('base-recent', { mode: 'base', baseRef: 'recent' });
  await mutate('commit-index', repo.commit);
  await subscribe('all-recent', { mode: 'all', baseRef: 'recent' });
  await mutate('all-edit', () => repo.edit('after commit'));
  await subscribe('all-early', all);
  await step('unsubscribed', async () => {
    await release();
    repo.edit('during gap');
    const expected = repo.files(all);
    assert.notDeepEqual(expected, previous);
    // External edits can briefly hit the previous Git cache entry. Wait for
    // the new view before asking for a fresh subscription to the same query.
    let view = await read(all);
    while (same(view, previous)) {
      stats.staleGapReads++;
      await pause(50);
      view = await read(all);
    }
    assert.deepEqual(view, expected);
    assert.deepEqual(repo.files(all), expected);
    stats.barriers.push(phase);
  });
  await subscribe('resubscribe', all);
  await mutate('resubscribed-edit', () => repo.edit('new lifetime'));
  await subscribe('back-to-worktree', work);
  await step('release', release);
  return stats;
}

async function run() {
  const root = process.cwd();
  assert.match(root, /^\/tmp\/rp-8a-diff-[a-zA-Z0-9]{6}$/);
  assert.equal(process.env.PASEO_HOME, join(root, 'daemon'));
  const port = Number(/^127\.0\.0\.1:([1-9]\d{0,4})$/.exec(process.argv[2])?.[1]);
  assert.ok(port > 0 && port <= 65535 && port !== 6767);
  const { name, version } = JSON.parse(readFileSync(manifest, 'utf8'));
  assert.equal(name, '@getpaseo/client');
  assert.equal(version, '0.21.0');
  const sdk = createRequire(manifest).resolve('@getpaseo/client/node');
  const { createHostClient } = await import(pathToFileURL(sdk));
  const credential = readFileSync(join(root, 'daemon/local-credential'), 'utf8').trim();
  assert.match(credential, /^[A-Za-z0-9_-]{43}$/);
  const client = createHostClient(process.argv[2], {
    clientId: 'rp-8a-sdk-diff', clientType: 'cli', localCredential: () => credential,
    connectTimeoutMs: 4000, reconnect: { enabled: false }, livenessHeartbeat: false,
    logger: { debug() {}, info() {}, warn() {}, error() {} },
  });
  try {
    const repo = await step('git-init', () => repository(root));
    await step('connect', () => client.connect());
    assert.equal(client.getLastServerInfoMessage().features.ownedSubscriptions, true);
    const stats = await exercise(client, repo);
    return { passed: true, sdk: version, ...stats };
  } finally { await client.close(); }
}

try {
  console.log(JSON.stringify(await run()));
} catch (error) {
  const line = error?.stack?.match(/(scenario|git)\.mjs:(\d+):/);
  if (line) phase += `.${line[1]}.${line[2]}`;
  console.log(JSON.stringify({ passed: false, phase }));
  process.exitCode = 1;
}
