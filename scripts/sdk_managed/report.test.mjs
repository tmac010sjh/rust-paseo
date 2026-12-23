import test from 'node:test';
import assert from 'node:assert/strict';
import { matrix } from './fixture.mjs';
import { compare, observation, phases, rejection, summarize } from './report.mjs';

const createdAt = '2026-01-01T00:00:00.000Z';
const trees = ['A', 'B'].flatMap(repo => ['main', 'plain', 'rootOnly', 'metadata', 'both'].map(role => ({
  repo, label: `${repo}.${role}`, path: `/${repo}/${role}`, head: `${repo}-${role}`, branchName: role,
})));
const row = ({ path, head, branchName }) => ({ worktreePath: path, head, branchName, createdAt });
const rows = trees.slice(2, 5).map(row);
const spec = { api: 'managed', repo: 'A', query: 'repoRoot', rows };
const record = observation('initial', spec, trees);
const payload = { requestId: record.requestId, worktrees: rows, error: null };
const check = worktrees => compare(record, rows, trees, { ...payload, worktrees });

test('order and ISO precision do not affect membership; all four wire fields matter', () => {
  assert.equal(check([...rows].reverse().map(r => ({ ...r, createdAt: '2026-01-01T00:00:00.000123Z' }))).status, 'match');
  for (const key of ['branchName', 'head', 'createdAt']) {
    const result = check([{ ...rows[0], [key]: null }, ...rows.slice(1)]);
    assert.equal(result.status, 'mismatch');
    assert.deepEqual(result.wrong, [`A.rootOnly.${key}`]);
  }
  assert.equal(check([{ ...rows[0], worktreePath: undefined, path: rows[0].worktreePath }]).status, 'invalid');
  const checkout = trees.slice(0, 5).map(t => ({ ...t, createdAt, containsCwd: t === trees[0] }));
  const control = observation('initial', { ...spec, api: 'checkout', rows: checkout }, trees);
  assert.equal(compare(control, checkout, trees, checkout).status, 'match');
  assert.equal(compare(control, checkout, trees, checkout.map(r => ({ ...r, containsCwd: false }))).status, 'mismatch');
});

test('same branch in other repo, foreign head, ordinary tree, duplicate and missing labels', () => {
  const leak = check([row(trees[7]), rows[1], rows[1]]);
  assert.equal(leak.status, 'cross_repo');
  assert.deepEqual(leak.foreign, ['B.rootOnly']);
  assert.deepEqual(leak.duplicates, ['A.metadata']);
  assert.deepEqual(leak.missing, ['A.both', 'A.rootOnly']);
  assert.equal(check([{ ...rows[0], head: trees[7].head }, ...rows.slice(1)]).status, 'cross_repo');
  assert.equal(check([...rows, { ...rows[0], worktreePath: '/A/rootOnly/.' }]).status, 'duplicate');
  assert.deepEqual(check([...rows, row(trees[1])]).extra, ['A.plain']);
  assert.deepEqual(check([...rows, row(trees[0])]).extra, ['A.main']);
  const hidden = check([{ ...rows[0], worktreePath: '/hidden', head: 'hidden' }]);
  assert.equal(hidden.status, 'mismatch');
  assert.ok(!JSON.stringify(hidden).includes('hidden'));
});

test('only the correct SDK RPC rejection is unsupported; errors are not successful empty lists', () => {
  class Rpc extends Error {}
  const err = Object.assign(new Rpc(), { code: 'UNSUPPORTED_REQUEST', requestId: record.requestId,
    requestType: 'paseo_worktree_list_request' });
  assert.equal(rejection(record, err, Rpc).status, 'unsupported');
  assert.equal(rejection(record, { ...err }, Rpc).status, 'rejected');
  assert.equal(rejection({ ...record, requestId: 'other' }, err, Rpc).status, 'rejected');
  assert.equal(rejection({ ...record, api: 'checkout' }, err, Rpc).status, 'rejected');
  assert.equal(rejection(record, new DOMException('', 'TimeoutError'), Rpc).status, 'timeout');
  assert.equal(compare(record, rows, trees, { ...payload, error: {}, worktrees: [] }).status, 'rejected');
  assert.equal(compare(record, rows, trees, { ...payload, requestId: 'other' }).status, 'invalid');
  assert.equal(check([]).status, 'empty');
});

test('checkout successes cannot cover zero, incomplete, failed or mixed managed evidence', () => {
  const results = phases.flatMap(phase => matrix.map(spec => {
    const repoTrees = trees.filter(t => t.repo === spec.repo);
    const managed = spec.api === 'managed';
    const rows = managed ? repoTrees.slice(2).map(row) : repoTrees.map(t => ({ ...t, createdAt, containsCwd: spec.query === `${t.branchName}-subdir` }));
    const rec = observation(phase, { ...spec, rows }, trees);
    const value = managed ? { worktrees: rows, requestId: rec.requestId, error: null } : rows;
    return { ...rec, ...compare(rec, rows, trees, value) };
  }));
  assert.equal(summarize(results).compatible, true);
  assert.equal(summarize(results, { step: 'cleanup' }).compatible, false);
  assert.equal(summarize([]).verification_complete, false);
  assert.equal(summarize(results.slice(1)).verification_complete, false);
  assert.equal(summarize([...results.slice(1), results[0]]).verification_complete, false);
  results.at(-1).status = 'cross_repo';
  assert.equal(summarize(results).compatible, false);
  for (const status of ['unsupported', 'empty', 'timeout', 'rejected', 'invalid']) {
    const report = summarize(results.map(r => r.api === 'managed' ? { ...r, status } : r));
    assert.equal(report.compatible, false);
    assert.equal(report.validSamples, 0);
    assert.equal(report.checkout.match, 18);
    assert.equal(report.managed[status], 48);
    assert.equal(report.verification_complete, ['unsupported', 'empty'].includes(status));
  }
});
