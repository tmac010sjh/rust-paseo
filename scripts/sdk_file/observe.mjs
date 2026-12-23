// FileVersion has metadata, not the bytes returned by readFile.
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';

function matches(version, disk) {
  return version.status === disk.status && (disk.status === 'missing' ||
    (version.size === disk.size && version.modifiedAt === disk.modifiedAt));
}

export function observe(client, repo, stats) {
  const ids = new Set();
  let active, failure;
  // SDK dispatch catches listener exceptions. Latch the first one, including
  // messages the SDK may no longer route to a released handle.
  const record = fn => message => {
    try { fn(message); } catch (error) { failure ??= error; }
  };
  function healthy() {
    if (failure) throw failure;
    assert.ok(client.isConnected, 'disconnected');
  }
  function validate(version) {
    assert.equal(version.cwd, repo.cwd, 'snapshot-cwd');
    assert.equal(version.path, repo.target, 'snapshot-path');
    assert.ok(['ready', 'missing'].includes(version.status), 'snapshot-status');
    if (version.kind !== undefined) assert.equal(version.kind, 'text', 'snapshot-kind');
  }
  client.on('fs.file.subscribe.response', record(({ payload }) => {
    assert.ok(active && !active.response, 'unexpected-snapshot');
    active.response = payload;
  }));
  client.on('fs.file.update', record(({ payload }) => {
    if (ids.has(payload.subscriptionId) && (active?.id !== payload.subscriptionId || active.ack)) {
      stats.afterRelease++;
      assert.fail('old-subscription-frame');
    }
    assert.ok(active && payload.subscriptionId === active.id, 'wrong-generation');
    validate(payload.version);
    if (active.releasing) stats.beforeAck++;
    else active.frames++;
  }));
  client.on('subscription.release.response', record(({ payload }) => {
    assert.ok(active?.releasing && !active.ack, 'unexpected-release');
    assert.equal(payload.subscriptionId, active.id, 'release-id');
    active.ack = true;
    stats.afterRelease ??= 0; // null if no release was ever observable.
  }));

  async function subscribe(expected) {
    healthy();
    assert.ok(!active);
    const handle = client.observeFile({ cwd: repo.cwd, path: repo.target });
    const owner = { handle, frames: 0, updates: 0 };
    active = owner;
    handle.subscribe({
      snapshot: record(value => {
        assert.ok(active === owner && !owner.id, 'duplicate-snapshot');
        assert.deepEqual(value, owner.response, 'snapshot-route');
        assert.ok(value.subscriptionId && !ids.has(value.subscriptionId), 'reused-id');
        owner.id = value.subscriptionId;
        owner.latest = value.initial;
        validate(value.initial);
        assert.ok(matches(value.initial, expected), 'initial-version');
      }),
      update: record(({ type, payload }) => {
        assert.ok(owner === active && !owner.releasing, 'old-subscription-callback');
        assert.equal(type, 'fs.file.update', 'update-type');
        assert.equal(payload.subscriptionId, owner.id, 'update-id');
        validate(payload.version);
        owner.latest = payload.version;
        owner.updates++;
        stats.updates++;
      }),
      error: error => { if (owner.id || owner !== active) failure ??= error; },
    });
    let first;
    try { first = await handle.ready; }
    catch (error) {
      healthy();
      assert.ok(!owner.response && !owner.id && handle.subscriptionId === null, 'partial-bootstrap');
      await handle.release();
      active = null;
      throw error;
    }
    healthy();
    assert.deepEqual(first, owner.response, 'ready-snapshot');
    assert.ok(owner.id && owner.id === handle.subscriptionId, 'handle-id');
    ids.add(owner.id);
    stats.subscriptions++;
  }

  // Each mutation has to advance *this* handle after the write. Distinguish
  // no event at all from delivery of a wrong version that never converged.
  async function changed(previousCount, expected) {
    const deadline = performance.now() + 6000;
    while (active.updates === previousCount || !matches(active.latest, expected)) {
      healthy();
      if (performance.now() >= deadline) {
        if (active.updates > previousCount) assert.fail('wrong-version');
        throw new DOMException('update', 'TimeoutError');
      }
      await delay(15);
    }
  }
  function check(disk, file) {
    healthy();
    if (!active) return;
    assert.equal(active.handle.subscriptionId, active.id, 'lost-handle');
    assert.equal(active.frames, active.updates, 'delivery-count');
    assert.ok(matches(active.latest, disk), 'latest-version');
    if (file?.revision !== undefined && active.latest.revision !== undefined) {
      assert.equal(active.latest.revision, file.revision, 'revision');
    }
  }
  async function release() {
    healthy();
    active.releasing = true;
    await active.handle.release();
    healthy();
    assert.ok(active.ack && active.handle.subscriptionId === null, 'release-ack');
    stats.releases++;
    active = null;
  }
  return { subscribe, changed, check, release, get updates() { return active?.updates; } };
}
