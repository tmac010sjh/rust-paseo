import assert from 'node:assert/strict';
import { cases } from './git.mjs';

export const requestType = 'checkout_merge_from_base_request';

// This path is only for a real DaemonRpcError, never a response payload or
// an exception whose text happens to contain an unsupported-looking string.
export function rpcOutcome(error, requestId) {
  assert.equal(error.requestType, requestType);
  assert.equal(error.requestId, requestId);
  const code = /^[A-Z_]{1,48}$/.test(error.code) ? error.code : 'OTHER';
  return { outcome: code === 'UNSUPPORTED_REQUEST' ? 'unsupported' : 'rpc_rejected', code };
}

export function rejectionReason({ code, message }) {
  assert.ok(message.trim());
  if (code === 'MERGE_CONFLICT') return 'abort';
  if (code === 'UNKNOWN') {
    if (/uncommitted changes/i.test(message)) return 'gate';
    if (/overwritten by merge/i.test(message)) return 'overwrite-refused';
  }
  return 'unexpected';
}

export function checkoutOutcome(payload, cwd, requestId) {
  assert.equal(payload.cwd, cwd);
  assert.equal(payload.requestId, requestId);
  assert.equal(typeof payload.success, 'boolean');
  if (payload.success) {
    assert.equal(payload.error, null);
    return { outcome: 'success' };
  }
  return { outcome: 'rejected', code: payload.error.code, reason: rejectionReason(payload.error) };
}

// Evidence from the native and official server controls, readbacks or
// unsupported RPCs must never add to the number of valid SDK samples.
export function summarize(rows, failure) {
  const count = outcome => rows.filter(row => row.outcome === outcome).length;
  const unsupported = count('unsupported');
  const sdkSuccesses = count('success');
  const rejections = count('rejected');
  let validSamples = 0, checkedUnsupported = 0;
  for (const [i, plan] of cases.entries()) {
    const row = rows[i];
    if (row?.name !== plan.name || row.reference !== (plan.code ?? 'success') || !row.initial || !row.reconnected) continue;
    if (row.git !== (row.outcome === 'success' ? 'native-match' : 'both-unchanged')) continue;
    if (row.outcome === 'unsupported' && row.code === 'UNSUPPORTED_REQUEST') checkedUnsupported++;
    else if (plan.code ? row.outcome === 'rejected' && row.code === plan.code && row.reason === plan.effect
      : row.outcome === 'success' && row.code === undefined) validSamples++;
  }
  const complete = !failure && cases.length > 0 && rows.length === cases.length
    && validSamples + checkedUnsupported === cases.length;
  const compatible = complete && sdkSuccesses > 0 && validSamples === cases.length;
  const verdict = failure?.timeout ? 'timeout' : !complete ? 'error' : compatible ? 'compatible' :
    unsupported === rows.length ? 'unsupported' : 'partial';
  return { verificationComplete: complete, compatible, verdict, validSamples, sdkSuccesses, rejections,
    rpcRejections: count('rpc_rejected'), unsupported, failure };
}
