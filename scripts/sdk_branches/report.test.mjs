// Pure verdict regressions. The real CLI/SDK/Git path is exercised by verify.mjs.
import assert from 'node:assert/strict';
import test from 'node:test';
import { original, renamed, trees } from './git.mjs';
import { compare, failure, summarize } from './report.mjs';

const heads = new Map([['main', 1], ['linked', 2], [renamed, 3]]);
const row = { requestId: 'one', stage: 'rename.immediate', options: {}, expected: [renamed] };
const payload = { requestId: 'one', branches: [renamed], error: null };
const controls = trees.flatMap(tree => [
  { tree, status: 'match', actual: [renamed] },
  { tree, status: 'match', actual: [] },
]);

test('stale, filtered, missing, duplicate and order are independent', () => {
  const diff = compare(row, { ...payload, branches: [original, 'main', original] }, heads, [original]);
  assert.deepEqual(diff.stale, [original]);
  assert.deepEqual(diff.extra, ['main']);
  assert.deepEqual(diff.missing, [renamed]);
  assert.deepEqual(diff.duplicates, [original]);
  assert.equal(diff.pattern, undefined);
  assert.equal(summarize([...controls, diff], true).verdict, 'failed');
  const reordered = compare({ ...row, expected: ['main', 'linked'] },
    { ...payload, branches: ['linked', 'main'] }, heads);
  assert.equal(reordered.orderMismatch, true);
  assert.equal(reordered.status, 'mismatch');
});

test('a previous snapshot is diagnostic only on the immediate read', () => {
  const old = { ...payload, branches: [original] };
  const early = compare(row, old, heads, [original]);
  const settled = compare({ ...row, stage: 'rename.settled' }, old, heads);
  assert.equal(early.status, 'mismatch');
  assert.equal(early.pattern, 'previous-snapshot');
  const report = summarize([...controls, early], true);
  assert.equal(report.verdict, 'partial');
  assert.equal(report.compatible, false);
  assert.equal(report.totals.stale, 1);
  assert.equal(summarize([...controls, early, settled], true).verdict, 'failed');
});

test('short names are not exact refs, even when all underlying Git heads exist', () => {
  const exact = { ...row, stage: 'filter', options: { query: 'sync/', refMode: 'exact' },
    expected: [`refs/heads/${renamed}`] };
  const diff = compare(exact, payload, heads);
  assert.deepEqual(diff.stale, []);
  assert.deepEqual(diff.missing, exact.expected);
  assert.deepEqual(diff.extra, [renamed]);
  assert.equal(diff.pattern, 'literal-ref-order');
  assert.equal(summarize([...controls, diff], true).compatible, false);
  assert.equal(compare(exact, { ...payload, branches: exact.expected }, heads).status, 'match');
});

test('optional metadata, if present, must reflect the actual local ref', () => {
  assert.equal(compare(row, payload, heads).status, 'match');
  const detail = { name: renamed, committerDate: 3, hasLocal: true, hasRemote: false };
  const check = branchDetails => compare(row, { ...payload, branchDetails }, heads).status;
  assert.equal(check([detail]), 'match');
  for (const change of [{ name: original }, { committerDate: 1 }, { hasRemote: true }]) {
    assert.equal(check([{ ...detail, ...change }]), 'mismatch');
  }
  assert.equal(check([]), 'mismatch');
});

test('no requests, no positive hit, missing tree or incomplete run cannot pass', () => {
  for (const subset of [[], controls.filter(r => !r.actual.length), controls.filter(r => r.tree === 'main')]) {
    assert.equal(summarize(subset, true).verdict, 'failed');
  }
  assert.equal(summarize(controls, false).verdict, 'failed');
  assert.equal(summarize(controls, true).compatible, true);
});

test('errors and timeouts are not empty results, even with positive controls', () => {
  const bad = [failure({ code: 'UNSUPPORTED_REQUEST' }), failure(new DOMException('Deadline', 'TimeoutError')),
    compare(row, { ...payload, branches: [], error: 'not for logging' }, heads),
    compare(row, { ...payload, requestId: 'two' }, heads)];
  assert.ok(bad.every(r => r.actual === null));
  assert.equal(summarize(bad, true).compatible, false);
  const report = summarize([...controls, ...bad], true);
  assert.equal(report.verdict, 'failed');
  assert.equal(report.totals.rejected, 2);
  assert.equal(report.totals.timeouts, 1);
  assert.equal(report.totals.invalid, 1);
  assert.ok(!JSON.stringify(report).includes('not for logging'));
});
