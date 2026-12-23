// Compare real values; only static field names leave the SDK process on mismatch.
import { isDeepStrictEqual } from 'node:util';

export class Difference extends Error {}
export function equal(actual, expected, field) {
  if (!isDeepStrictEqual(actual, expected)) throw new Difference(field);
}
export function identity(value, field) {
  if (typeof value !== 'string' || !value.trim()) throw new Difference(field);
  return value;
}
export const byName = (a, b) => a.name.localeCompare(b.name);

export function catalog(page, expected, cursor) {
  equal([...page.labels].sort(byName), expected.catalog, 'labels');
  const { mode, generation, headSeq, removals } = page.sync;
  equal(mode, 'snapshot', 'sync.mode');
  identity(generation, 'sync.generation');
  equal(Number.isSafeInteger(headSeq) && headSeq >= 0, true, 'sync.headSeq');
  equal(removals, [], 'sync.removals');
  if (cursor) equal({ generation, headSeq }, cursor, 'sync.cursor');
  return { generation, headSeq };
}

export function workspace(row, slot) {
  equal(row?.id, slot.id, `${slot.key}.id`);
  equal(row.workspaceDirectory, slot.path, `${slot.key}.workspaceDirectory`);
  equal(row.projectId, slot.projectId, `${slot.key}.projectId`);
  return [...(row.labels ?? [])].sort();
}

export function directory(page, slots, expected) {
  equal(page.pageInfo.hasMore, false, 'page.hasMore');
  equal(page.pageInfo.nextCursor, null, 'page.nextCursor');
  equal(page.pageInfo.totalCount ?? page.entries.length, slots.length, 'page.totalCount');
  equal(page.entries.length, slots.length, 'entries.length');
  for (const slot of slots) {
    const row = page.entries.find(entry => entry.id === slot.id);
    equal(workspace(row, slot), expected[slot.key], `${slot.key}.labels`);
  }
}

// A catalog edit and a workspace assignment travel on different subscriptions.
// Queue callbacks before awaiting ready or sending a write: either update can beat the RPC.
export class Observations {
  constructor(reader, slots, stats) {
    this.reader = reader;
    this.slots = slots;
    this.stats = stats;
    this.handles = new Map();
    this.released = new Set();
    this.queue = [];
    this.wake = Promise.withResolvers();
    // The SDK drops events for retired owners. Check the public raw message hook
    // as well as the callbacks so a server-side leak isn't mistaken for silence.
    this.detach = reader.subscribeRawMessages(({ type, payload }) => {
      if (type === 'subscription.release.response') {
        if (payload.subscriptionId !== this.releasing || !payload.requestId || this.released.has(payload.subscriptionId)) {
          this.fail(new Difference('release.ack'));
        }
        this.released.add(payload.subscriptionId);
      } else if (type === 'workspace.label.update' || type === 'workspace_update') {
        if (this.released.has(payload.subscriptionId)) {
          this.stats.staleUpdates++;
          this.fail(new Difference('release.staleUpdate'));
        } else if (this.handles.size === 2 && !this.handles.has(payload.subscriptionId)) {
          this.fail(new Difference('event.unknownSubscriptionId'));
        }
      }
    });
  }

  fail(error) {
    this.fault ??= error;
    this.wake.resolve();
  }
  healthy() {
    if (this.fault) throw this.fault;
    equal(this.reader.getConnectionState().status, 'connected', 'reader.connection');
  }

  async open(method, expected) {
    const handle = this.reader[method]();
    let snapshot;
    handle.subscribe({
      snapshot: page => {
        if (snapshot) this.fail(new Difference('unexpectedResnapshot'));
        snapshot = page;
      },
      update: message => {
        this.queue.push({ handle, method, message });
        this.wake.resolve();
      },
      error: error => this.fail(error),
    });
    const page = await handle.ready;
    this.healthy();
    equal(snapshot, page, 'subscription.snapshot');
    identity(page.requestId, 'subscription.requestId');
    const id = identity(page.subscriptionId, 'subscription.id');
    equal(handle.subscriptionId, id, 'subscription.handle');
    equal(this.handles.has(id) || this.released.has(id), false, 'subscription.reusedId');
    this.handles.set(id, handle);
    if (method === 'observeWorkspaceLabels') this.cursor = catalog(page, expected, this.cursor);
    else directory(page, this.slots, expected);
  }

  async confirm(before, after, change) {
    const pending = new Set(this.slots.map(s => s.key).filter(k => !isDeepStrictEqual(before[k], after[k])));
    // Induction from the two ready snapshots. Only consume callback events;
    // never repair a missing delta using the writer receipt or a later list.
    this.healthy();
    while (change || pending.size || this.queue.length) {
      if (!this.queue.length) {
        this.waitingFor = [...pending].map(key => `workspace_update.${key}`);
        if (change) this.waitingFor.push('workspace.label.update');
        await this.wake.promise;
        this.waitingFor = undefined;
        this.wake = Promise.withResolvers();
        this.healthy();
        continue;
      }
      const { method, handle, message: { type, payload } } = this.queue.shift();
      equal(this.handles.get(payload.subscriptionId) === handle, true, 'event.subscriptionId');
      if (method === 'observeWorkspaceLabels') {
        equal(type, 'workspace.label.update', 'event.type');
        equal(payload.generation, this.cursor.generation, 'event.generation');
        equal(payload.seq, this.cursor.headSeq + 1, 'event.seq');
        const { kind, label, name, previousName } = payload;
        if (!change) throw new Difference('event.unexpected');
        equal(kind, change.kind, 'event.kind');
        equal(label, change.label, 'event.label');
        equal(name, change.name, 'event.name');
        equal(previousName, change.previousName, 'event.previousName');
        this.cursor.headSeq = payload.seq;
        this.stats.catalogUpdates++;
        change = null;
      } else {
        equal(type, 'workspace_update', 'event.type');
        equal(payload.kind, 'upsert', 'workspace.kind');
        const slot = this.slots.find(s => s.id === payload.workspace.id);
        if (!slot) throw new Difference('event.workspace.id');
        const names = workspace(payload.workspace, slot);
        const key = slot.key;
        // A status-only upsert with unchanged labels cannot satisfy the barrier.
        if (pending.has(key) && isDeepStrictEqual(names, before[key])) continue;
        equal(names, after[key], `event.${key}.labels`);
        if (pending.delete(key)) this.stats.assignmentUpdates++;
      }
    }
  }

  async release(expected) {
    for (const [id, handle] of this.handles) {
      this.releasing = id;
      await handle.release();
      this.releasing = undefined;
      this.healthy();
      equal(this.released.has(id), true, 'release.response');
      equal(handle.subscriptionId, null, 'release.handle');
      this.handles.delete(id);
      this.stats.releaseAcks++;
    }
    await this.reader.ping();
    await this.confirm(expected, expected);
  }
}
