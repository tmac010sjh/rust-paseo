import { isDeepStrictEqual as equal } from 'node:util';
import { original, renamed, trees } from './git.mjs';

const short = name => name.replace(/^refs\/heads\//, '');

// Failure to receive a usable list is not a successful empty lookup.
export function failure(error) {
  if (error?.name === 'TimeoutError' || /timed? out|timeout/i.test(error?.message)) {
    return { status: 'timeout', actual: null };
  }
  const code = /^[A-Z_]{1,40}$/.test(error?.code) ? error.code : 'SDK_ERROR';
  return { status: 'rejected', code, actual: null };
}

export function compare(row, payload, heads, previous) {
  if (payload?.requestId !== row.requestId) return { status: 'invalid', code: 'REQUEST_ID', actual: null };
  if (payload.error !== null) return { status: 'rejected', code: 'PAYLOAD_ERROR', actual: null };
  const { branches: actual, branchDetails } = payload;
  if (!Array.isArray(actual) || !actual.every(name => typeof name === 'string')) {
    return { status: 'invalid', code: 'BRANCHES', actual: null };
  }
  const { expected, options } = row;
  const distinct = [...new Set(actual)];
  const stale = distinct.filter(name => !heads.has(short(name)));
  const extra = distinct.filter(name => !expected.includes(name) && heads.has(short(name)));
  const missing = expected.filter(name => !distinct.includes(name));
  const duplicates = actual.filter((name, i) => actual.indexOf(name) !== i);
  const orderMismatch = !equal(expected.filter(name => distinct.includes(name)),
    distinct.filter(name => expected.includes(name)));
  const details = branchDetails === undefined ? 'absent' :
    Array.isArray(branchDetails) && branchDetails.length === actual.length && branchDetails.every((b, i) =>
      b?.name === actual[i] && b.committerDate === heads.get(short(b.name)) &&
      (b.hasLocal ?? true) && !(b.hasRemote ?? false) && b.localAhead === undefined && b.localBehind === undefined)
      ? 'match' : 'mismatch';
  const status = equal(actual, expected) && details !== 'mismatch' ? 'match' : 'mismatch';
  // Only echo controlled fixture names, never arbitrary server data.
  const safe = name => heads.has(short(name)) || [original, renamed, 'feature/app-tag'].includes(short(name))
    ? name : '<unknown>';
  const diff = { status, actual: actual.map(safe), stale: stale.map(safe), missing, extra: extra.map(safe),
    duplicates: duplicates.map(safe), orderMismatch, details };
  if (status === 'match' || duplicates.length || details === 'mismatch') return diff;

  // Diagnose specific differences without treating either as a successful comparison.
  if (previous && equal(actual, previous)) diff.pattern = 'previous-snapshot';
  if (row.stage === 'filter') {
    const literal = [...heads.keys()].filter(name => name.toLowerCase().includes(options.query?.toLowerCase() ?? ''))
      .slice(0, options.limit ?? 20);
    if (equal(actual, literal)) diff.pattern = 'literal-ref-order';
  }
  return diff;
}

export function summarize(results, complete) {
  const count = predicate => results.filter(predicate).length;
  const matches = count(r => r.status === 'match');
  const nonempty = count(r => r.status === 'match' && r.actual.length > 0);
  const totals = { requests: results.length, matches, nonempty, mismatches: count(r => r.status === 'mismatch'),
    rejected: count(r => r.status === 'rejected'), timeouts: count(r => r.status === 'timeout'),
    invalid: count(r => r.status === 'invalid'), order: count(r => r.orderMismatch) };
  for (const key of ['stale', 'missing', 'extra', 'duplicates']) {
    totals[key] = results.reduce((n, r) => n + (r[key]?.length ?? 0), 0);
  }
  // Both trees must see real hits and real empty responses; diagnostics cannot replace these controls.
  const coverage = trees.every(tree => [true, false].every(hit => results.some(r =>
    r.tree === tree && r.status === 'match' && (r.actual.length > 0) === hit)));
  const compatible = complete && coverage && matches === results.length;
  const partial = complete && coverage && results.every(r => r.status === 'match' ||
    (r.status === 'mismatch' && ['previous-snapshot', 'literal-ref-order'].includes(r.pattern)));
  return { verification_complete: complete, compatible, verdict: compatible ? 'compatible' : partial ? 'partial' : 'failed',
    totals, results };
}
