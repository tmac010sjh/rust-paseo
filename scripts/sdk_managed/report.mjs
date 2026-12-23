import { resolve } from 'node:path';
import { matrix } from './fixture.mjs';

export const phases = ['initial', 'reconnect', 'restart'];
const requestTypes = { checkout: 'checkout.worktrees.list.request', managed: 'paseo_worktree_list_request' };
const plan = phases.flatMap(phase => matrix.map(spec => ({ phase, ...spec })));

export function observation(phase, check, trees) {
  const { api, query, repo, rows } = check;
  const requestId = `rp10d-${phase}-${api}-${repo}-${query}`;
  const expected = rows.map(row => trees.find(t => t.path === pathOf(api, row)).label).sort();
  return { phase, api, repo, query, requestId, expected };
}

export function timedOut(error) {
  return error?.name === 'TimeoutError' || ['DAEMON_REQUEST_TIMEOUT', 'ETIMEDOUT'].includes(error?.code) ||
    /timed? out|timeout/i.test(error?.message);
}

export function rejection(record, error, DaemonRpcError) {
  const { api, requestId } = record;
  if (error instanceof DaemonRpcError && error.requestId === requestId &&
      error.requestType === requestTypes[api] && error.code === 'UNSUPPORTED_REQUEST') {
    return { status: 'unsupported', requestType: error.requestType, code: error.code, actual: null };
  }
  return { status: timedOut(error) ? 'timeout' : 'rejected', actual: null };
}

const pathOf = (api, row) => api === 'managed' ? row?.worktreePath : row?.path;

// Compare full identities before reducing output to fixture labels. A correct local
// path with another repository's HEAD is also a leak, even on the same branch.
export function compare(record, rows, trees, payload) {
  const { api, requestId, repo, expected } = record;
  if (api === 'managed') {
    if (payload?.requestId !== requestId) return { status: 'invalid', field: 'requestId', actual: null };
    if (payload.error !== null) return { status: 'rejected', field: 'error', actual: null };
  }
  const list = api === 'managed' ? payload.worktrees : payload;
  if (!Array.isArray(list)) return { status: 'invalid', field: 'worktrees', actual: null };
  if (!list.length) return { status: 'empty', actual: [], missing: expected };
  const actual = [], duplicates = [], foreign = [], wrong = [], seen = new Set();
  for (const row of list) {
    const path = pathOf(api, row);
    if (typeof path !== 'string' || !path.startsWith('/')) {
      return { status: 'invalid', field: api === 'managed' ? 'worktreePath' : 'path', actual: null };
    }
    const identity = resolve(path);
    const tree = trees.find(t => t.path === identity);
    const label = tree?.label ?? '<unknown>';
    actual.push(label);
    if (seen.has(identity)) duplicates.push(label);
    seen.add(identity);
    if (tree && tree.repo !== repo) foreign.push(label);
    const head = trees.find(t => t.head === row.head);
    if (head && head.repo !== repo && head !== tree) foreign.push(`${head.label}.head`);
    const target = rows.find(r => pathOf(api, r) === identity);
    if (!target) continue;
    if (path !== identity) wrong.push(`${label}.path`);
    for (const key of ['branchName', 'head', ...(api === 'checkout' ? ['containsCwd'] : [])]) {
      if (target[key] !== row[key]) wrong.push(`${label}.${key}`);
    }
    if (typeof row.createdAt !== 'string' || Date.parse(target.createdAt) !== Date.parse(row.createdAt)) {
      wrong.push(`${label}.createdAt`);
    }
  }
  actual.sort();
  const missing = expected.filter(label => !actual.includes(label));
  const extra = actual.filter(label => !expected.includes(label));
  const status = foreign.length ? 'cross_repo' : duplicates.length ? 'duplicate' :
    extra.length || missing.length || wrong.length ? 'mismatch' : 'match';
  return status === 'match' ? { status, actual } : { status, actual, foreign, duplicates, missing, extra, wrong };
}

export function summarize(results, failure) {
  const counts = () => ({ match: 0, unsupported: 0, empty: 0, cross_repo: 0, duplicate: 0,
    mismatch: 0, invalid: 0, rejected: 0, timeout: 0 });
  const totals = { managed: counts(), checkout: counts() };
  for (const row of results) totals[row.api][row.status]++;
  const complete = results.length === plan.length && new Set(results.map(r => r.requestId)).size === plan.length &&
    plan.every((spec, i) => Object.entries(spec).every(([k, v]) => results[i][k] === v) &&
      ['match', 'unsupported', 'empty', 'cross_repo', 'duplicate', 'mismatch'].includes(results[i].status));
  if (!complete) failure ??= { step: 'matrix', reason: 'incomplete' };
  const validSamples = totals.managed.match;
  const compatible = !failure && validSamples > 0 && results.every(r => r.status === 'match');
  const verdict = failure ? 'failed' : compatible ? 'compatible' :
    totals.managed.unsupported === plan.filter(s => s.api === 'managed').length ? 'unsupported' : 'incompatible';
  return { verification_complete: !failure, compatible, verdict, validSamples, ...totals,
    firstDifference: results.find(r => r.status !== 'match') ?? failure ?? null, failure, results };
}
