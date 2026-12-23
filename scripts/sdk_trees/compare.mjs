import assert from 'node:assert/strict';

// Ordering beyond the main tree is immaterial. Never deduplicate a bad response
// into a match; paths, not branches or commit IDs, are the identities.
function differences(rows, expected) {
  const issues = new Set();
  if (rows[0]?.path !== expected[0].path) issues.add('main-first');
  const seen = new Set();
  for (const row of rows) {
    if (seen.has(row.path)) issues.add('duplicate');
    seen.add(row.path);
    const wanted = expected.find(item => item.path === row.path);
    if (!wanted) issues.add('unexpected-path');
    else for (const field of ['branchName', 'head', 'containsCwd']) {
      if (row[field] !== wanted[field]) issues.add(field);
    }
    if (typeof row.createdAt !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/.test(row.createdAt)
        || !Number.isFinite(Date.parse(row.createdAt))) issues.add('createdAt');
  }
  if (expected.some(row => !seen.has(row.path))) issues.add('missing-path');
  return [...issues];
}

export function classify({ rows, rejection }, expected, previous = []) {
  assert.ok(expected.length > 0);
  assert.equal(expected.filter(row => row.containsCwd).length, 1);
  if (rejection) return { status: 'rejected', rejection };
  assert.ok(Array.isArray(rows));
  if (!rows.length) return { status: 'empty' };
  const issues = differences(rows, expected);
  if (!issues.length) return { status: 'matched' };

  // A cached listing can also be filtered by a live stat of a vanished path.
  // Don't infer staleness from convergence alone: require an old snapshot.
  const top = expected.find(row => row.containsCwd).path;
  const old = previous.map(row => ({ ...row, containsCwd: row.path === top }));
  const surviving = old.filter(row => expected.some(item => item.path === row.path));
  const stale = [old, surviving].some(prior => prior.length && !differences(rows, prior).length);
  return { status: stale ? 'stale' : 'mismatch', issues };
}

export function summarize(pairs) {
  const counts = { matched: 0, stale: 0, mismatch: 0, empty: 0, rejected: 0 };
  const first = { ...counts }, delayed = { ...counts };
  let staleConverged = 0;
  assert.ok(pairs.length > 0);
  for (const pair of pairs) {
    first[pair.first.status]++;
    delayed[pair.delayed.status]++;
    if (pair.first.status === 'stale' && pair.delayed.status === 'matched') staleConverged++;
  }
  const matched = first.matched + delayed.matched;
  return { requests: pairs.length * 2, matched, first, delayed, staleConverged,
    compatible: matched === pairs.length * 2 };
}
