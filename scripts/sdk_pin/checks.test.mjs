// Pure contract tests, never used as CLI evidence by verify.mjs.
import assert from 'node:assert/strict';
import test from 'node:test';
import { Difference, pinRequest, pinResponse, receipt, Replica, summarize } from './checks.mjs';

const t1 = '2026-01-01T00:00:00.001Z', t2 = '2026-01-01T00:00:00.002Z';
const ids = { requestId: 'one', workspaceId: 'A' };
const request = { ...ids, pinned: true, unknown: false, started: Date.parse(t1) };
const success = pinnedAt => ({ type: pinResponse, payload: { ...ids, pinnedAt, accepted: true, error: null } });
const result = pinnedAt => ({ value: { pinnedAt } });
const end = Date.parse(t2);

test('pin, refresh, unpin require matching SDK value and timely UTC receipt', () => {
  const unpin = { ...request, pinned: false };
  assert.equal(receipt(request, [success(t1)], result(t1), undefined, end).next, t1);
  assert.equal(receipt(request, [success(t2)], result(t2), t1, end).next, t2);
  assert.equal(receipt(unpin, [success(null)], result(null), t2, end).next, null);
  for (const invalid of [t1, null, 'invalid', '2026-01-01T00:00:01.000Z']) {
    assert.throws(() => receipt(request, [success(invalid)], result(invalid), t1, end), Difference);
  }
  assert.throws(() => receipt(unpin, [success(t2)], result(t2), t1, end), Difference);
  assert.throws(() => receipt(request, [success(t2)], result(t1), t1, end), Difference);
});

test('a success without one correctly correlated raw response fails', () => {
  const frame = success(t1);
  for (const frames of [[], [frame, frame], [{ ...frame, type: 'other' }],
    ...['requestId', 'workspaceId'].map(key => [{ ...frame, payload: { ...frame.payload, [key]: 'other' } }])]) {
    assert.throws(() => receipt(request, frames, result(t1), undefined, end), Difference);
  }
});

test('unknown ID requires a business rejection; neither a throw nor an accepted reply suffices', () => {
  const unknown = { ...request, unknown: true };
  const error = 'Workspace not found';
  const frame = { type: pinResponse, payload: { ...ids, accepted: false, error, pinnedAt: null } };
  const sdk = { error: new Error(error) };
  assert.deepEqual(receipt(unknown, [frame], sdk, t1, end),
    { status: 'business_rejected', code: 'not_found', next: t1 });
  assert.throws(() => receipt(unknown, [], sdk, t1, end), Difference);
  assert.throws(() => receipt(unknown, [frame], result(null), t1, end), Difference);
  assert.throws(() => receipt(unknown, [success(t2)], result(t2), t1, end), Difference);
  frame.payload.pinnedAt = t1;
  assert.throws(() => receipt(unknown, [frame], sdk, t1, end), Difference);
});

test('unsupported is narrow, correlated twice and never leaks the error text', () => {
  const payload = { requestType: pinRequest, requestId: ids.requestId, code: 'UNSUPPORTED_REQUEST', error: 'private' };
  const sdk = { error: { ...payload, name: 'DaemonRpcError' } };
  const frame = { type: 'rpc_error', payload };
  assert.deepEqual(receipt(request, [frame], sdk, t1, end),
    { status: 'unsupported', code: 'UNSUPPORTED_REQUEST', next: t1 });
  for (const key of ['code', 'requestId', 'requestType']) {
    assert.throws(() => receipt(request, [frame], { error: { ...sdk.error, [key]: 'other' } }, t1, end), Difference);
    const wrong = { ...frame, payload: { ...payload, [key]: 'other' } };
    assert.throws(() => receipt(request, [wrong], sdk, t1, end), Difference);
  }
});

test('independent replica checks owner, path, sibling descriptor and explicit null', () => {
  const pair = ['A', 'B'].map(id => ({ name: id, identity: { id, name: 'same', workspaceDirectory: id } }));
  const [a, b] = pair.map(s => ({ ...s.identity, pinnedAt: null }));
  pair[1].baseline = b;
  const page = { subscriptionId: 'sub', requestId: 'snapshot', entries: [b, a],
    pageInfo: { nextCursor: null, prevCursor: null, hasMore: false } };
  const view = new Replica(page, pair, undefined, 'snapshot');
  const event = (workspace, subscriptionId = 'sub') => ({ type: 'workspace_update',
    payload: { kind: 'upsert', subscriptionId, workspace } });
  const pinned = { ...a, pinnedAt: t1 };
  assert.throws(() => view.check(t1), Difference);
  assert.throws(() => view.apply(event(pinned, 'stale'), t1), Difference);
  assert.throws(() => view.apply(event({ ...pinned, workspaceDirectory: 'B' }), t1), Difference);
  assert.throws(() => view.apply(event({ ...b, title: 'changed' }), t1), Difference);
  assert.equal(view.apply(event(b), t1), false);
  assert.equal(view.apply(event(pinned), t1), true);
  view.check(t1);
  assert.throws(() => view.apply(event(pair[0].identity), null), Difference);
  view.apply(event(a), null);
  view.check(null);
});

function evidence() {
  const samples = ['pin', 'repin', 'unknown', 'unpin'].map(action => ({ action, requestId: action,
    response: pinResponse, checked: true, changed: action !== 'unknown', peerUpdate: action !== 'unknown',
    pinnedAt: action === 'pin' ? 'T1' : action === 'repin' ? 'T2' : null,
    ...(action === 'unknown' ? { status: 'business_rejected', code: 'not_found' } : { status: 'accepted' }) }));
  const connections = ['initial', 'reconnect-pin', 'restart-pin', 'reconnect-unpin', 'restart-unpin']
    .map((cycle, i) => ({ cycle, generation: [1, 1, 2, 2, 3][i] }));
  const checkpoints = ['initial', 'pin', 'repin', 'reconnect-pin', 'unknown', 'restart-pin', 'unpin',
    'reconnect-unpin', 'restart-unpin'].map((step, i) => ({ step, pinnedAt: i === 1 ? 'T1' : i > 1 && i < 6 ? 'T2' : null }));
  return { creationUpserts: 2, connections, checkpoints, samples };
}

test('compatibility needs every sample, peer delta and readback, and successful cleanup', () => {
  assert.equal(summarize(evidence()).compatible, true);
  for (const omit of [r => r.samples.pop(), r => r.checkpoints.pop(), r => r.connections.pop(),
    r => { r.samples[1].requestId = 'pin'; }, r => { r.samples[3].peerUpdate = false; },
    r => { r.checkpoints[5].pinnedAt = 'T1'; }, r => { r.creationUpserts = 1; },
    r => { r.failure = { step: 'cleanup', reason: 'failed' }; }]) {
    const report = evidence();
    omit(report);
    assert.equal(summarize(report).verification_complete, false);
    assert.equal(summarize(report).compatible, false);
  }
});

test('complete probes with no successful writes are not compatibility evidence', () => {
  for (const status of ['business_rejected', 'unsupported']) {
    const report = evidence();
    for (const s of report.samples) Object.assign(s, { status, changed: false, peerUpdate: false, pinnedAt: null,
      ...(status === 'unsupported' ? { code: 'UNSUPPORTED_REQUEST', response: 'rpc_error' } : { code: 'not_found' }) });
    for (const c of report.checkpoints) c.pinnedAt = null;
    const summary = summarize(report);
    assert.equal(summary.verification_complete, true);
    assert.equal(summary.verdict, status);
    assert.equal(summary.compatible, false);
    assert.equal(summary.effectiveWrites, 0);
    assert.ok(!Object.values(summary.coverage).some(Boolean));
  }
});
