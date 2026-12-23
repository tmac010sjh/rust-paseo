import assert from 'node:assert/strict';
import test from 'node:test';
import { cases } from './git.mjs';
import { compare, idFor, receipt, summarize, valid } from './report.mjs';

class DaemonRpcError extends Error {
  constructor(requestId, requestType, code) { super(code); Object.assign(this, { requestId, requestType, code }); }
}
const spec = cases[0];
const cwd = '/private/fixture';
const success = { cwd, branch: spec.branch, requestId: idFor(spec), success: true, source: 'local', error: null };
const rejectSpec = cases.find(item => item.name === 'missing');
const rejectPayload = { cwd, branch: rejectSpec.branch, requestId: idFor(rejectSpec), success: false,
  error: { code: 'UNKNOWN', message: `Branch not found: ${rejectSpec.branch}` } };

test('switch accepts only a request-correlated success payload', () => {
  assert.equal(receipt(spec, cwd, success, null, DaemonRpcError).reply, 'success');
  assert.equal(receipt(spec, cwd, { ...success, requestId: 'wrong' }, null, DaemonRpcError).reply, 'wrong_receipt');
  assert.equal(receipt(spec, cwd, { ...success, source: 'remote' }, null, DaemonRpcError).reply, 'invalid_payload');
});

test('business rejects and unsupported RPC are not SDK switch successes', () => {
  const business = receipt(rejectSpec, cwd, rejectPayload, null, DaemonRpcError);
  assert.equal(business.reply, 'business_rejection');
  assert.equal(business.reason, 'missing');
  const unsupported = receipt(spec, cwd, null,
    new DaemonRpcError(idFor(spec), 'checkout_switch_branch_request', 'UNSUPPORTED_REQUEST'), DaemonRpcError);
  assert.equal(unsupported.reply, 'unsupported');
  assert.equal(receipt(spec, cwd, null,
    new DaemonRpcError('unrelated', 'checkout_switch_branch_request', 'UNSUPPORTED_REQUEST'), DaemonRpcError).reply, 'rpc_error');
  assert.equal(receipt(spec, cwd, null,
    new DaemonRpcError(idFor(spec), 'another_request', 'UNSUPPORTED_REQUEST'), DaemonRpcError).reply, 'rpc_error');
});

test('only a full rechecked matrix with a real switch can be compatible', () => {
  const makeRow = item => ({ name: item.name, requestId: idFor(item), correlated: true,
    status: item.reject ? 'business_rejection' : item.name === 'same' ? 'same' : 'switched',
    reason: item.reject, state: item.reject || item.name === 'same' ? 'unchanged' : 'switched', rechecked: true });
  const complete = cases.map(makeRow);
  assert.equal(cases.every((item, i) => valid(item, complete[i])), true);
  assert.equal(summarize(complete, null).compatible, true);
  complete[0].rechecked = false;
  assert.equal(summarize(complete, null).verification_complete, false);
  const noSwitch = cases.map(item => ({ ...makeRow(item), status: 'unsupported', state: 'unchanged', code: 'UNSUPPORTED_REQUEST' }));
  const result = summarize(noSwitch, null);
  assert.equal(result.verdict, 'unsupported');
  assert.equal(result.compatible, false);
});

// State equality is tested in git.mjs against all Git state and file bytes.
