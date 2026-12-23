// Only static field names and result categories cross the reporting boundary.
import { isDeepStrictEqual } from 'node:util';

export class Difference extends Error {}
export function equal(actual, expected, field) {
  if (!isDeepStrictEqual(actual, expected)) throw new Difference(field);
}
export function nonempty(value, field) {
  equal(typeof value === 'string' && value.trim().length > 0, true, field);
  return value;
}

export const pinRequest = 'workspace.pin.set.request';
export const pinResponse = 'workspace.pin.set.response';

// The public SDK discards the workspace and request IDs, and throws on accepted:false.
// Require one independently observed receipt as well as the SDK outcome.
export function checkFrame(request, frame) {
  const { type, payload } = frame;
  equal(payload?.requestId, request.requestId, 'receipt.requestId');
  if (type === 'rpc_error') {
    equal(payload.requestType, pinRequest, 'rpc.requestType');
    equal(payload.code, 'UNSUPPORTED_REQUEST', 'rpc.code');
    nonempty(payload.error, 'rpc.error');
  } else {
    equal(type, pinResponse, 'receipt.type');
    equal(payload.workspaceId, request.workspaceId, 'receipt.workspaceId');
  }
}

export function receipt(request, frames, sdk, before, finished) {
  equal(frames.length, 1, 'receipt.count');
  const [frame] = frames;
  checkFrame(request, frame);
  const { type, payload } = frame;
  const { value, error } = sdk;
  if (type === 'rpc_error') {
    equal(error?.name, 'DaemonRpcError', 'sdk.rpc');
    for (const key of ['requestId', 'requestType', 'code']) equal(error[key], payload[key], `sdk.${key}`);
    return { status: 'unsupported', code: 'UNSUPPORTED_REQUEST', next: before };
  }
  const { accepted, pinnedAt } = payload;
  if (accepted === false) {
    equal(pinnedAt, null, 'rejection.pinnedAt');
    nonempty(payload.error, 'rejection.error');
    equal(error?.name, 'Error', 'sdk.rejection');
    equal(error.message, payload.error, 'sdk.error');
    const notFound = payload.error === 'Workspace not found';
    if (request.unknown) equal(notFound, true, 'unknown.error');
    return { status: 'business_rejected', code: notFound ? 'not_found' : 'other', next: before };
  }
  equal(accepted, true, 'receipt.accepted');
  equal(request.unknown, false, 'unknown.accepted');
  equal(payload.error, null, 'receipt.error');
  equal(error, undefined, 'sdk.accepted');
  equal(value, { pinnedAt }, 'sdk.pinnedAt');
  if (request.pinned) {
    nonempty(pinnedAt, 'receipt.pinnedAt');
    const ms = Date.parse(pinnedAt);
    equal(Number.isFinite(ms) && new Date(ms).toISOString() === pinnedAt, true, 'receipt.iso');
    equal(ms >= request.started && ms <= finished, true, 'receipt.fresh');
    if (before != null) equal(ms > Date.parse(before), true, 'receipt.repin');
  } else {
    equal(pinnedAt, null, 'receipt.unpin');
  }
  return { status: 'accepted', next: pinnedAt };
}

// undefined is only the unpinned legacy baseline. After cancellation require explicit null.
export function checkRow(row, slot, pin) {
  for (const [key, expected] of Object.entries(slot.identity)) {
    equal(row?.[key], expected, `${slot.name}.${key}`);
  }
  equal(pin === undefined ? row.pinnedAt ?? null : row.pinnedAt, pin ?? null, `${slot.name}.pinnedAt`);
  if (slot.baseline) equal(row, slot.baseline, 'B.descriptor');
}

export function checkRows(rows, pair, pin) {
  equal(rows.length, pair.length, 'directory.count');
  for (const slot of pair) {
    checkRow(rows.find(r => r.id === slot.identity.id), slot, slot === pair[0] ? pin : undefined);
  }
}

export function checkPage(page, pair, pin, requestId) {
  equal(page.requestId, requestId, 'directory.requestId');
  const { pageInfo, entries } = page;
  equal(pageInfo.hasMore, false, 'directory.hasMore');
  equal(pageInfo.nextCursor, null, 'directory.nextCursor');
  equal(pageInfo.prevCursor, null, 'directory.prevCursor');
  equal(pageInfo.totalCount ?? entries.length, pair.length, 'directory.totalCount');
  equal(page.emptyProjects ?? [], [], 'directory.emptyProjects');
  checkRows(entries, pair, pin);
}

// A fresh subscription is the only initializer. Never repair the view using list reads.
export class Replica {
  constructor(page, pair, pin, requestId, creating = false) {
    checkPage(page, creating ? [] : pair, pin, requestId);
    this.id = nonempty(page.subscriptionId, 'subscription.id');
    this.pair = pair;
    this.rows = new Map(page.entries.map(row => [row.id, row]));
  }
  apply({ type, payload }, pin) {
    equal(type, 'workspace_update', 'event.type');
    equal(payload.subscriptionId, this.id, 'event.subscriptionId');
    equal(payload.kind, 'upsert', 'event.kind');
    const slot = this.pair.find(s => s.identity.id === payload.workspace.id);
    if (!slot) throw new Difference('event.workspaceId');
    const target = slot === this.pair[0];
    checkRow(payload.workspace, slot, target ? pin : undefined);
    this.rows.set(payload.workspace.id, payload.workspace);
    return target;
  }
  check(pin) { checkRows([...this.rows.values()], this.pair, pin); }
}

const actions = ['pin', 'repin', 'unknown', 'unpin'];
const cycles = ['initial', 'reconnect-pin', 'restart-pin', 'reconnect-unpin', 'restart-unpin'];

// Recheck the exported evidence independently of the worker's control flow.
function complete(sample) {
  const { status, response, action, code, changed, peerUpdate, pinnedAt } = sample;
  if (!sample.requestId || !sample.checked || changed !== peerUpdate) return false;
  if (status === 'unsupported') {
    return response === 'rpc_error' && code === 'UNSUPPORTED_REQUEST' && changed === false;
  }
  if (response !== pinResponse) return false;
  if (status === 'business_rejected') {
    return pinnedAt === null && changed === false && (code === 'not_found' || (action !== 'unknown' && code === 'other'));
  }
  if (status !== 'accepted' || action === 'unknown') return false;
  if (action === 'unpin') return pinnedAt === null && typeof changed === 'boolean';
  return changed === true && pinnedAt === (action === 'pin' ? 'T1' : 'T2');
}

function consistentReadbacks(samples, checkpoints) {
  let pin = null;
  for (const { step, pinnedAt } of checkpoints) {
    const sample = samples.find(s => s.action === step);
    if (sample?.status === 'accepted') {
      if (sample.changed !== (sample.pinnedAt !== pin)) return false;
      pin = sample.pinnedAt;
    }
    if (pinnedAt !== pin) return false;
  }
  return true;
}

export function summarize(report, failure = report?.failure) {
  const { samples = [], connections = [], checkpoints = [] } = report ?? {};
  const count = status => samples.filter(s => s.status === status).length;
  const unsupported = count('unsupported');
  const effectiveWrites = samples.filter(s => s.status === 'accepted' && s.changed && s.peerUpdate && s.checked).length;
  const expected = ['initial', 'pin', 'repin', 'reconnect-pin', 'unknown', 'restart-pin', 'unpin',
    'reconnect-unpin', 'restart-unpin'];
  if (!failure && (report?.creationUpserts !== 2 ||
      !isDeepStrictEqual(samples.map(s => s.action), actions) ||
      !isDeepStrictEqual(connections.map(c => c.generation), [1, 1, 2, 2, 3]) ||
      !isDeepStrictEqual(connections.map(c => c.cycle), cycles) ||
      !isDeepStrictEqual(checkpoints.map(c => c.step), expected) ||
      new Set(samples.map(s => s.requestId)).size !== actions.length ||
      !samples.every(complete) || !consistentReadbacks(samples, checkpoints))) {
    failure = { step: 'coverage', reason: 'missing_or_invalid_sample' };
  }
  const pinned = new Map(checkpoints.map(c => [c.step, c.pinnedAt]));
  const cleared = samples.some(s => s.action === 'unpin' && s.changed && s.checked);
  const coverage = {
    pinnedReconnect: Boolean(pinned.get('reconnect-pin')),
    pinnedRestart: Boolean(pinned.get('restart-pin')),
    unpinnedReconnect: cleared && pinned.get('reconnect-unpin') === null,
    unpinnedRestart: cleared && pinned.get('restart-unpin') === null,
  };
  const compatible = !failure && effectiveWrites === 3 && Object.values(coverage).every(Boolean) &&
    samples[2].status === 'business_rejected' && samples[2].code === 'not_found';
  const verdict = failure ? 'failed' : compatible ? 'compatible' : unsupported === actions.length
    ? 'unsupported' : samples.some(s => s.action !== 'unknown' && s.status === 'business_rejected')
      ? 'business_rejected' : 'partial';
  return { verification_complete: !failure, compatible, verdict, failure, effectiveWrites, coverage,
    accepted: count('accepted'), business_rejected: count('business_rejected'), unsupported };
}
