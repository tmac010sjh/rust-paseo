import { isDeepStrictEqual as equal } from 'node:util';
import { cases } from './git.mjs';
import { refusal } from './oracle.mjs';

export const idFor = spec => `rp10g-switch-${spec.name}`;
export function timedOut(error) {
  return error?.name === 'TimeoutError' || error?.code === 'ETIMEDOUT' || /timed? out|timeout/i.test(error?.message);
}

export function receipt(spec, cwd, payload, error, DaemonRpcError) {
  const requestId = idFor(spec);
  if (error) {
    const correlated = error instanceof DaemonRpcError && error.requestId === requestId &&
      error.requestType === 'checkout_switch_branch_request';
    if (correlated && error.code === 'UNSUPPORTED_REQUEST') {
      return { correlated, reply: 'unsupported', code: error.code };
    }
    return { correlated, reply: timedOut(error) ? 'timeout' : 'rpc_error' };
  }
  const correlated = payload?.requestId === requestId && payload.cwd === cwd && payload.branch === spec.branch;
  if (!correlated) return { correlated, reply: 'wrong_receipt' };
  if (payload.success === true && payload.error === null && payload.source === 'local') {
    return { correlated, reply: 'success', source: payload.source };
  }
  if (payload.success === false && payload.source === undefined) {
    return { correlated, reply: 'business_rejection', reason: refusal(payload.error, spec.branch) };
  }
  return { correlated, reply: 'invalid_payload' };
}

// A changed branch alone isn't proof that edits were lost. Check the original
// private bytes and the independently staged blob of each dirty fixture path.
function lost(before, actual) {
  return before.status.some(entry => {
    const path = entry.slice(3);
    if (!equal(before.files[path].bytes, actual.files[path]?.bytes)) return true;
    if (entry[0] !== 'M') return false;
    const staged = before.index.find(line => line.endsWith(`\t${path}`));
    return !actual.index.includes(staged);
  });
}

export function divergence(before, expected, actual) {
  const fields = [];
  for (const key of ['refs', 'worktrees']) if (expected[key] !== actual[key]) fields.push(key);
  for (const tree of ['target', 'side']) {
    for (const key of Object.keys(expected[tree])) {
      if (!equal(expected[tree][key], actual[tree][key])) fields.push(`${tree}.${key}`);
    }
  }
  if (!fields.length) return null;
  const status = lost(before.target, actual.target) || lost(before.side, actual.side) ? 'data_loss' :
    equal(before, actual) ? 'missing_switch' : 'unexpected_write';
  return { status, fields };
}

export function compare(spec, control, response, actual) {
  const { before, expected, git, v021 } = control;
  const row = { name: spec.name, requestId: idFor(spec), from: before.target.branch, branch: spec.branch,
    git, v021, ...response };
  // Even for clean positive cases no change is allowed on an RPC error.
  const allowed = response.reply === 'success' ? expected : before;
  const fault = divergence(before, allowed, actual);
  if (fault) return { ...row, ...fault };
  let status = 'mismatch';
  if (response.reply === 'success' && !spec.reject) status = v021;
  if (response.reply === 'business_rejection' && spec.reject === response.reason) status = 'business_rejection';
  if (['unsupported', 'timeout', 'rpc_error'].includes(response.reply)) status = response.reply;
  return { ...row, status, state: equal(actual, before) ? 'unchanged' : 'switched' };
}

export function valid(spec, row) {
  if (!row?.correlated || row.name !== spec.name || row.requestId !== idFor(spec)) return false;
  if (row.status === 'unsupported') return row.state === 'unchanged' && row.code === 'UNSUPPORTED_REQUEST';
  if (spec.reject) return row.status === 'business_rejection' && row.reason === spec.reject && row.state === 'unchanged';
  return spec.name === 'same' ? row.status === 'same' && row.state === 'unchanged' :
    row.status === 'switched' && row.state === 'switched';
}

export function summarize(results, failure) {
  const counts = { switched: 0, same: 0, business_rejection: 0, unsupported: 0, data_loss: 0, unexpected_write: 0 };
  for (const { status } of results) counts[status] = (counts[status] ?? 0) + 1;
  const complete = results.length === cases.length && cases.every((spec, i) =>
    valid(spec, results[i]) && results[i].rechecked === true);
  if (!complete) failure ??= { step: 'matrix', reason: 'incomplete' };
  const compatible = !failure && counts.switched > 0 && counts.unsupported === 0;
  const verdict = failure ? 'failed' : compatible ? 'compatible' :
    counts.unsupported === cases.length ? 'unsupported' : 'partial';
  return { verification_complete: !failure, compatible, verdict, counts, failure, results };
}
