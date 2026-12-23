import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { changes, differences, diskView, loadOracle, offlineView } from './tree.mjs';

test('real v0.21 offline explorer follows all fixture mutations', { timeout: 10000 }, async t => {
  const root = mkdtempSync('/tmp/rp-9j-tree-');
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const list = await loadOracle();
  const seen = new Map();
  for (const check of changes(join(root, 'tree'))) {
    const expected = diskView(join(root, 'tree'), check);
    const directory = await offlineView(list, join(root, 'tree'), check.path);
    assert.deepEqual(directory, expected, check.step);
    assert.deepEqual(differences(expected, directory), {}, check.step);
    seen.set(check.step, directory);
  }
  assert.equal(seen.size, 18);
  assert.equal(seen.get('root').entries[0].name, 'z-newest.txt');
  assert.equal(seen.get('rename-old'), null);
  assert.equal(seen.get('delete-old'), null);
  assert.deepEqual(seen.get('recreate-empty').entries, []);
  assert.deepEqual(seen.get('recreate-refresh').entries.map(e => e.name), ['重 建.txt']);
  assert.deepEqual(seen.get('right-child'), seen.get('recreate-sibling'));
});

test('missing names, sort, stale paths, metadata and duplicate rows are distinct', () => {
  const first = { name: '.dot', path: '.dot', kind: 'file', size: 0, modifiedAt: '2026-01-01T00:00:00.000Z' };
  const second = { ...first, name: 'empty', path: 'empty', kind: 'directory' };
  const listing = (...entries) => ({ path: '.', entries });
  const expected = listing(first, second);
  assert.deepEqual(differences(expected, listing(second)), { filtered: ['.dot'] });
  assert.deepEqual(differences(expected, listing(second, first)), { order: true });
  assert.deepEqual(differences(expected, listing(first, second, second)), { duplicates: true });
  assert.deepEqual(differences(expected, listing(first, second, { name: 'unexpected' })), { extra: 1 });
  assert.deepEqual(differences(expected, listing({ ...first, path: 'wrong/.dot', size: 1 }, second)),
    { path_mismatch: ['.dot'], size_mismatch: ['.dot'] });
  assert.deepEqual(differences(null, listing()), { stale_path: true });
  assert.deepEqual(differences(listing(), null), { invalid_listing: true });
});
