import assert from 'node:assert/strict';
import test from 'node:test';
import { cases } from './git.mjs';
import { checkoutOutcome, requestType, rpcOutcome, summarize } from './report.mjs';

const requestId = 'request', cwd = 'topic';
const unsupported = rpcOutcome({ requestType, requestId, code: 'UNSUPPORTED_REQUEST' }, requestId);
const rows = () => cases.map(({ name, code, effect }) => ({
  name, reference: code ?? 'success', initial: true, reconnected: true,
  ...code ? { outcome: 'rejected', code, reason: effect, git: 'both-unchanged' }
    : { outcome: 'success', git: 'native-match' },
}));

test('only a complete matrix with real state checks can qualify', () => {
  const full = rows();
  const result = summarize(full);
  assert.equal(result.compatible, true);
  assert.equal(result.sdkSuccesses, 5);
  assert.equal(result.rejections, 4);
  for (const incomplete of [[], full.slice(1), [...full, full[0]], full.with(1, full[0])]) {
    assert.equal(summarize(incomplete).verificationComplete, false);
  }
  for (const key of ['git', 'initial', 'reference', 'reconnected']) {
    assert.equal(summarize(full.with(0, { ...full[0], [key]: undefined })).compatible, false);
  }
  assert.equal(summarize(full, { timeout: true }).verdict, 'timeout');
});

test('unsupported, partial and other RPC errors are distinct and never compatible', () => {
  const none = rows().map(row => ({ ...row, ...unsupported, git: 'both-unchanged' }));
  const result = summarize(none);
  assert.equal(result.verdict, 'unsupported');
  assert.equal(result.compatible, false);
  assert.equal(result.validSamples, 0);
  const partial = summarize(none.with(2, rows()[2]));
  assert.equal(partial.verdict, 'partial');
  assert.equal(partial.compatible, false);
  assert.equal(partial.validSamples, 1);
  const error = rpcOutcome({ requestId, requestType, code: 'INVALID_REQUEST' }, requestId);
  const rejected = summarize(none.with(0, { ...none[0], ...error }));
  assert.equal(rejected.rpcRejections, 1);
  assert.equal(rejected.verificationComplete, false);
  assert.throws(() => rpcOutcome({ ...unsupported, requestId }, requestId));
  assert.throws(() => rpcOutcome({ ...unsupported, requestType, requestId }, 'wrong'));
});

test('require correlated, coherent success/error and the right business rejection', () => {
  const result = { cwd, requestId, success: true, error: null };
  assert.equal(checkoutOutcome(result, cwd, requestId).outcome, 'success');
  assert.throws(() => checkoutOutcome(result, 'wrong', requestId));
  assert.throws(() => checkoutOutcome(result, cwd, 'wrong'));
  const error = { code: 'UNKNOWN', message: 'Working directory has uncommitted changes.' };
  assert.throws(() => checkoutOutcome({ ...result, error }, cwd, requestId));
  const gate = checkoutOutcome({ ...result, success: false, error }, cwd, requestId);
  assert.equal(gate.reason, 'gate');
  const matrix = rows().map(row => row.name === 'dirty-overlap' ? { ...row, ...gate } : row);
  assert.equal(summarize(matrix).verificationComplete, false);
  error.message = 'UNSUPPORTED_REQUEST';
  assert.equal(checkoutOutcome({ ...result, success: false, error }, cwd, requestId).reason, 'unexpected');
});
