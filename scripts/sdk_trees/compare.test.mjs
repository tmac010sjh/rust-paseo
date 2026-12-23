import assert from 'node:assert/strict';
import test from 'node:test';
import { classify, summarize } from './compare.mjs';

const expected = [
  { path: '/main', head: 'a'.repeat(40), branchName: 'main', containsCwd: false },
  { path: '/新 路径', head: 'b'.repeat(40), branchName: 'feature/x', containsCwd: true },
  { path: '/detached', head: 'a'.repeat(40), branchName: null, containsCwd: false },
];
const [main, link, detached] = expected.map(row => ({ ...row, createdAt: '2026-12-20T01:02:03.456789Z' }));
const check = (rows, prior) => classify({ rows }, expected, prior);
const match = check([main, detached, link]);

test('only the primary position is ordered; equal heads at distinct paths are allowed', () => {
  assert.equal(match.status, 'matched');
  assert.deepEqual(check([link, main, detached]).issues, ['main-first']);
  assert.deepEqual(check([main, link, link, detached]).issues, ['duplicate']);
  assert.deepEqual(check([main, detached]).issues, ['missing-path']);
});

test('every field matters including detached null and the unique cwd', () => {
  for (const [key, value] of Object.entries({ head: 'a', branchName: 'HEAD', containsCwd: true, createdAt: 'today' })) {
    assert.deepEqual(check([main, link, { ...detached, [key]: value }]).issues, [key]);
  }
  assert.deepEqual(check([main, detached, { ...link, containsCwd: false }]).issues, ['containsCwd']);
});

test('old path, filtered old list, and same-path old branch and head are stale, not matches', () => {
  const old = { ...link, path: '/原 路径', containsCwd: false };
  const movedFrom = [main, old, detached];
  assert.equal(check(movedFrom, movedFrom).status, 'stale');
  assert.equal(check([main, detached], movedFrom).status, 'stale');
  const reused = [main, { ...link, head: 'c'.repeat(40), branchName: 'old' }, detached];
  const first = check(reused, reused);
  assert.deepEqual(first, { status: 'stale', issues: ['branchName', 'head'] });
  assert.equal(check(reused, movedFrom).status, 'mismatch');
  const totals = summarize([{ first, delayed: match }]);
  assert.equal(totals.staleConverged, 1);
  assert.equal(totals.matched, 1);
  assert.equal(totals.compatible, false);
});

test('no vacuous compatibility, even when a later read succeeds', () => {
  assert.throws(() => summarize([]));
  assert.throws(() => classify({ rows: [] }, []));
  const first = classify({ rejection: 'UNSUPPORTED_REQUEST' }, expected);
  const totals = summarize([{ first, delayed: check([]) }, { first: check([]), delayed: match }]);
  assert.equal(totals.first.rejected, 1);
  assert.equal(totals.first.empty, 1);
  assert.equal(totals.delayed.empty, 1);
  assert.equal(totals.matched, 1);
  assert.equal(totals.compatible, false);
  assert.equal(summarize([{ first: match, delayed: match }]).compatible, true);
});
