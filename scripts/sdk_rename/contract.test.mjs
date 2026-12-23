import assert from 'node:assert/strict';
import test from 'node:test';
import { cases, Difference, directory, receipt, register, updates, verdict } from './contract.mjs';

const request = { requestId: 'r', projectId: 'a' };
const ok = { type: 'project.rename.response', payload: {
  ...request, accepted: true, customName: 'Alpha', error: null,
} };
const api = { value: { customName: 'Alpha' } };

test('v0.21 requires both the correlated frame and SDK result, even for a clear', () => {
  for (const c of cases.filter(c => !c.unknown)) {
    const customName = c.want;
    const frame = { ...ok, payload: { ...ok.payload, customName } };
    assert.equal(receipt([frame], request, c, { value: { customName } }), 'accepted');
    assert.throws(() => receipt([frame], request, c, { value: {} }), Difference);
  }
  for (const frames of [[], [ok, ok], [{ ...ok, type: 'other' }],
    ...['requestId', 'projectId', 'customName', 'accepted', 'error'].map(key =>
      [{ ...ok, payload: { ...ok.payload, [key]: 'wrong' } }])]) {
    assert.throws(() => receipt(frames, request, cases[0], api), Difference);
  }
  assert.throws(() => receipt([ok], request, cases[2], api), Difference);
});

test('only a matching unsupported RPC is a capability gap; rejection is not a clear', () => {
  const payload = { requestId: 'r', requestType: 'project.rename.request',
    code: 'UNSUPPORTED_REQUEST', error: 'unavailable' };
  const error = { ...payload, name: 'DaemonRpcError', userMessage: payload.error };
  const frames = [{ type: 'rpc_error', payload }];
  assert.equal(receipt(frames, request, cases[0], { error }), 'unsupported');
  for (const key of ['code', 'requestId', 'requestType', 'userMessage']) {
    assert.throws(() => receipt(frames, request, cases[0], { error: { ...error, [key]: 'other' } }), Difference);
  }
  for (const code of ['NOT_FOUND', 'INVALID_REQUEST', 'CONFLICT']) {
    payload.code = error.code = code;
    assert.equal(receipt(frames, request, cases[2], { error }), 'business_rejected');
  }
  payload.code = error.code = 'INTERNAL_ERROR';
  assert.throws(() => receipt(frames, request, cases[0], { error }), Difference);
  const rejected = [{ type: ok.type, payload: {
    ...request, accepted: false, customName: null, error: 'Project not found',
  } }];
  const result = { error: new Error('Project not found') };
  assert.equal(receipt(rejected, request, cases[2], result), 'expected_not_found');
  assert.equal(receipt(rejected, request, cases[3], result), 'business_rejected');
  assert.throws(() => receipt(rejected, request, cases[3], { value: { customName: null } }), Difference);
});

function row(id, custom = null) {
  return { id: `w-${id}`, projectId: id, projectKind: 'non_git', projectRootPath: `/${id}/same`,
    projectDisplayName: custom ?? 'same', projectCustomName: custom, workspaceDirectory: `/${id}/same`,
    workspaceKind: 'directory', name: 'same', title: null };
}
const slots = [];
for (const id of ['a', 'b']) register(slots, row(id).projectRootPath, row(id));

test('same-name siblings cannot hide missing, swapped, partial or mutated rows', () => {
  const page = { entries: [row('b'), row('a', 'Alpha')], emptyProjects: [],
    pageInfo: { hasMore: false, prevCursor: null, nextCursor: null, totalCount: 2 } };
  directory(slots, 'Alpha', page, true);
  directory(slots, 'Alpha', { projects: page.entries }, false);
  for (const entries of [[row('a', 'Alpha')], [row('a', 'Alpha'), row('a', 'Alpha')],
    [row('b', 'Alpha'), row('a')], [row('b'), row('a')],
    ...Object.keys(row('b')).map(key => [{ ...row('b'), [key]: 'other' }, row('a', 'Alpha')])]) {
    assert.throws(() => directory(slots, 'Alpha', { ...page, entries }, true), Difference);
  }
  page.pageInfo.hasMore = true;
  assert.throws(() => directory(slots, 'Alpha', page, true), Difference);
});

test('peer proof requires both owner IDs and the new target descriptors', () => {
  const ids = { 'project.update': 'p', workspace_update: 'w' };
  const p = { type: 'project.update', payload: { kind: 'upsert', subscriptionId: 'p', project: row('a', 'Alpha') } };
  const w = { type: 'workspace_update', payload: { kind: 'upsert', subscriptionId: 'w', workspace: row('a', 'Alpha') } };
  const confirm = events => updates(slots[0], 'Alpha', events, ids, true);
  assert.equal(confirm([w, p]), true);
  assert.equal(confirm([p, p]), false);
  assert.throws(() => updates(slots[0], 'Alpha', [p], ids, false), Difference);
  for (const patch of [{ subscriptionId: 'old' }, { kind: 'remove' }, { workspace: row('b', 'Alpha') },
    { workspace: row('a') }]) {
    assert.throws(() => confirm([p, { ...w, payload: { ...w.payload, ...patch } }]), Difference);
  }
});

test('no success, no persistence or incomplete sampling cannot yield compatibility', () => {
  const coverage = { namedReconnect: true, namedRestart: true, clearedReconnect: true, clearedRestart: true };
  const actions = cases.map(c => ({ step: c.step, status: c.unknown ? 'expected_not_found' : 'accepted',
    changed: !c.unknown, peerUpdate: !c.unknown, readBack: true }));
  assert.equal(verdict(actions, coverage).compatible, true);
  for (const key of Object.keys(coverage)) {
    assert.equal(verdict(actions, { ...coverage, [key]: false }).compatible, false);
    assert.throws(() => verdict(actions, { ...coverage, [key]: undefined }), Difference);
  }
  for (const status of ['unsupported', 'business_rejected']) {
    const result = verdict(actions.map(a => ({ ...a, status, changed: false, peerUpdate: false })), coverage);
    assert.equal(result.compatible, false);
    assert.equal(result.verdict, status);
  }
  assert.throws(() => verdict(actions.slice(1), coverage), Difference);
  assert.throws(() => verdict([{ ...actions[0], changed: undefined }, ...actions.slice(1)], coverage), Difference);
  assert.throws(() => verdict([{ ...actions[0], status: 'unsupported' }, ...actions.slice(1)], coverage), Difference);
  for (const key of ['peerUpdate', 'readBack']) {
    assert.throws(() => verdict([{ ...actions[0], [key]: false }, ...actions.slice(1)], coverage), Difference);
  }
});
